"""Unit tests for shared state logic, mirroring the Rust test suite."""

import time
import pytest
from shack_blackboard.state import SharedState, validate_key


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
