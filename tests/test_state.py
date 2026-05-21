"""Unit tests for the SharedState class and validate_key helper."""

import time
import pytest
from shack_blackboard.state import SharedState, validate_key, MAX_KEY_LEN


def make_state() -> SharedState:
    return SharedState()


# --- Blackboard ---

def test_write_then_read():
    s = make_state()
    s.write("agent.status", "ready")
    assert s.read("agent.status") == "ready"


def test_read_missing_key_returns_null():
    s = make_state()
    assert s.read("no_such_key") is None


def test_list_keys():
    s = make_state()
    assert s.list_keys() == []
    s.write("b", 1)
    s.write("a", 2)
    assert s.list_keys() == ["a", "b"]


def test_write_overwrites():
    s = make_state()
    s.write("x", 1)
    s.write("x", 2)
    assert s.read("x") == 2


# --- Pub/sub ---

def test_publish_then_poll_all():
    s = make_state()
    s.publish("events", {"type": "start"})
    s.publish("events", {"type": "stop"})
    msgs, next_cursor = s.poll_topic("events", 0)
    assert len(msgs) == 2
    assert next_cursor == 2
    assert msgs[0] == {"type": "start"}
    assert msgs[1] == {"type": "stop"}


def test_poll_with_cursor_returns_only_new_messages():
    s = make_state()
    s.publish("t", "a")
    s.publish("t", "b")
    s.publish("t", "c")

    _msgs, next = s.poll_topic("t", 0)
    assert next == 3

    s.publish("t", "d")
    new_msgs, new_next = s.poll_topic("t", next)
    assert len(new_msgs) == 1
    assert new_msgs[0] == "d"
    assert new_next == 4


def test_poll_cursor_at_end_returns_empty():
    s = make_state()
    s.publish("t", 1)
    _, cursor = s.poll_topic("t", 0)
    msgs, next = s.poll_topic("t", cursor)
    assert msgs == []
    assert next == cursor


def test_poll_unknown_topic():
    s = make_state()
    msgs, next = s.poll_topic("nonexistent", 0)
    assert msgs == []
    assert next == 0


def test_list_topics():
    s = make_state()
    assert s.list_topics() == []
    s.publish("beta", 1)
    s.publish("alpha", 2)
    assert s.list_topics() == ["alpha", "beta"]


# --- Locks ---

def test_acquire_lock_exclusive():
    s = make_state()
    assert s.acquire_lock("res", "agent-1", None) is True
    assert s.acquire_lock("res", "agent-2", None) is False
    # Same owner can re-acquire (idempotent renewal)
    assert s.acquire_lock("res", "agent-1", None) is True


def test_release_lock():
    s = make_state()
    s.acquire_lock("r", "owner", None)
    assert s.release_lock("r", "owner") is True
    # Double release fails
    assert s.release_lock("r", "owner") is False
    # Another agent can now acquire
    assert s.acquire_lock("r", "other", None) is True


def test_release_lock_wrong_owner_fails():
    s = make_state()
    s.acquire_lock("r", "agent-1", None)
    assert s.release_lock("r", "agent-2") is False


def test_expired_lock_can_be_acquired():
    s = make_state()
    s.acquire_lock("r", "agent-1", 1)  # 1 ms TTL
    time.sleep(0.01)
    assert s.acquire_lock("r", "agent-2", None) is True


# --- Key validation ---

def test_validate_key_empty():
    with pytest.raises(ValueError):
        validate_key("")


def test_validate_key_too_long():
    with pytest.raises(ValueError):
        validate_key("x" * 513)


def test_validate_key_valid():
    validate_key("my.key/123")  # should not raise


def test_validate_key_exactly_max_length_is_valid():
    validate_key("k" * MAX_KEY_LEN)


def test_validate_key_one_over_max_length_is_invalid():
    with pytest.raises(ValueError):
        validate_key("k" * (MAX_KEY_LEN + 1))


# --- Additional blackboard tests ---

def test_write_complex_value():
    s = make_state()
    val = {"nested": [1, 2, {"deep": True}]}
    s.write("complex", val)
    assert s.read("complex") == val


def test_write_null_value():
    s = make_state()
    s.write("k", None)
    # Explicitly written None must be stored and readable.
    assert s.read("k") is None
    # The key must appear in list_keys because it was explicitly written.
    assert "k" in s.list_keys()


def test_write_false_value():
    # Ensure falsy values are not confused with absent keys.
    s = make_state()
    s.write("flag", False)
    assert s.read("flag") is False


def test_write_zero_value():
    s = make_state()
    s.write("n", 0)
    assert s.read("n") == 0


def test_list_keys_multiple_sorted():
    s = make_state()
    for ch in ["c", "a", "e", "b", "d"]:
        s.write(ch, 1)
    assert s.list_keys() == ["a", "b", "c", "d", "e"]


# --- Additional pub/sub tests ---

def test_publish_different_value_types():
    s = make_state()
    s.publish("t", 42)
    s.publish("t", "hello")
    s.publish("t", True)
    s.publish("t", None)
    msgs, next_cursor = s.poll_topic("t", 0)
    assert next_cursor == 4
    assert msgs == [42, "hello", True, None]


def test_poll_cursor_beyond_end_returns_empty():
    s = make_state()
    s.publish("t", 1)
    # Cursor far beyond the log end must not raise and must return empty.
    msgs, next_cursor = s.poll_topic("t", 999)
    assert msgs == []
    assert next_cursor == 1  # log length, not the requested cursor


def test_multiple_independent_topics():
    s = make_state()
    s.publish("a", 1)
    s.publish("b", 2)
    s.publish("a", 3)
    a_msgs, _ = s.poll_topic("a", 0)
    b_msgs, _ = s.poll_topic("b", 0)
    assert a_msgs == [1, 3]
    assert b_msgs == [2]


def test_poll_topic_incremental_reads():
    s = make_state()
    for i in range(5):
        s.publish("t", i)
    cursor = 0
    collected = []
    for _ in range(5):
        batch, cursor = s.poll_topic("t", cursor)
        collected.extend(batch)
        if cursor >= 5:
            break
    remaining, _ = s.poll_topic("t", cursor)
    assert remaining == []
    assert collected == list(range(5))


# --- Additional lock tests ---

def test_lock_on_separate_resources_independent():
    s = make_state()
    assert s.acquire_lock("r1", "owner-a", None) is True
    assert s.acquire_lock("r2", "owner-b", None) is True
    assert s.acquire_lock("r1", "owner-b", None) is False
    assert s.acquire_lock("r2", "owner-a", None) is False


def test_release_nonexistent_lock_returns_false():
    s = make_state()
    assert s.release_lock("ghost", "anyone") is False


def test_lock_ttl_renewal_extends_expiry():
    s = make_state()
    # Acquire with 5 ms TTL, then immediately renew with a long TTL.
    s.acquire_lock("r", "owner", 5)
    s.acquire_lock("r", "owner", 1000)
    # After 10 ms the original TTL would have expired, but the renewed one hasn't.
    time.sleep(0.01)
    assert s.acquire_lock("r", "other", None) is False


def test_lock_after_release_can_be_re_acquired_by_original_owner():
    s = make_state()
    s.acquire_lock("r", "alice", None)
    s.release_lock("r", "alice")
    assert s.acquire_lock("r", "alice", None) is True
