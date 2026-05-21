"""Tests for the dispatch_tool entry point covering all tools, error paths, and edge cases."""

import json
import threading
import pytest
from shack_blackboard.state import SharedState
from shack_blackboard.tools import dispatch_tool


def make_env():
    state = SharedState()
    lock = threading.Lock()
    return state, lock


def call(name, args, state=None, lock=None):
    if state is None:
        state, lock = make_env()
    return dispatch_tool(name, args, state, lock)


# --- write_blackboard / read_blackboard ---

def test_write_and_read():
    state, lock = make_env()
    call("write_blackboard", {"key": "k", "value": 42}, state, lock)
    result = call("read_blackboard", {"key": "k"}, state, lock)
    text = result["content"][0]["text"]
    assert json.loads(text) == 42


def test_read_missing_returns_null():
    result = call("read_blackboard", {"key": "absent"})
    text = result["content"][0]["text"]
    assert json.loads(text) is None


def test_list_keys_sorted():
    state, lock = make_env()
    call("write_blackboard", {"key": "z", "value": 1}, state, lock)
    call("write_blackboard", {"key": "a", "value": 2}, state, lock)
    result = call("list_keys", {}, state, lock)
    keys = json.loads(result["content"][0]["text"])
    assert keys == ["a", "z"]


# --- publish / poll_topic ---

def test_publish_and_poll():
    state, lock = make_env()
    call("publish", {"topic": "t", "message": "hello"}, state, lock)
    result = call("poll_topic", {"topic": "t", "cursor": 0}, state, lock)
    data = json.loads(result["content"][0]["text"])
    assert data["messages"] == ["hello"]
    assert data["next_cursor"] == 1


def test_poll_with_cursor():
    state, lock = make_env()
    call("publish", {"topic": "t", "message": "a"}, state, lock)
    call("publish", {"topic": "t", "message": "b"}, state, lock)
    r1 = call("poll_topic", {"topic": "t", "cursor": 0}, state, lock)
    d1 = json.loads(r1["content"][0]["text"])
    cursor = d1["next_cursor"]
    call("publish", {"topic": "t", "message": "c"}, state, lock)
    r2 = call("poll_topic", {"topic": "t", "cursor": cursor}, state, lock)
    d2 = json.loads(r2["content"][0]["text"])
    assert d2["messages"] == ["c"]


def test_list_topics():
    state, lock = make_env()
    call("publish", {"topic": "beta", "message": 1}, state, lock)
    call("publish", {"topic": "alpha", "message": 2}, state, lock)
    result = call("list_topics", {}, state, lock)
    topics = json.loads(result["content"][0]["text"])
    assert topics == ["alpha", "beta"]


# --- acquire_lock / release_lock ---

def test_acquire_and_release():
    state, lock = make_env()
    r = call("acquire_lock", {"resource": "r", "owner": "a"}, state, lock)
    assert r["acquired"] is True
    r2 = call("acquire_lock", {"resource": "r", "owner": "b"}, state, lock)
    assert r2["acquired"] is False
    rel = call("release_lock", {"resource": "r", "owner": "a"}, state, lock)
    assert rel["released"] is True
    r3 = call("acquire_lock", {"resource": "r", "owner": "b"}, state, lock)
    assert r3["acquired"] is True


def test_release_wrong_owner():
    state, lock = make_env()
    call("acquire_lock", {"resource": "r", "owner": "a"}, state, lock)
    rel = call("release_lock", {"resource": "r", "owner": "b"}, state, lock)
    assert rel["released"] is False


# --- Error handling ---

def test_unknown_tool_raises():
    with pytest.raises(ValueError, match="Unknown tool"):
        call("no_such_tool", {})


def test_missing_key_param_raises():
    with pytest.raises(ValueError):
        call("write_blackboard", {"value": 1})


def test_empty_key_raises():
    with pytest.raises(ValueError):
        call("write_blackboard", {"key": "", "value": 1})


# --- Additional write/read error paths ---

def test_write_missing_value_param_raises():
    with pytest.raises(ValueError, match="value"):
        call("write_blackboard", {"key": "k"})


def test_write_key_too_long_raises():
    with pytest.raises(ValueError):
        call("write_blackboard", {"key": "x" * 513, "value": 1})


def test_read_non_string_key_raises():
    with pytest.raises(ValueError):
        call("read_blackboard", {"key": 42})


def test_write_falsy_value_stored():
    state, lock = make_env()
    call("write_blackboard", {"key": "flag", "value": False}, state, lock)
    result = call("read_blackboard", {"key": "flag"}, state, lock)
    assert json.loads(result["content"][0]["text"]) is False


def test_write_null_value_stored():
    state, lock = make_env()
    call("write_blackboard", {"key": "n", "value": None}, state, lock)
    result = call("read_blackboard", {"key": "n"}, state, lock)
    assert json.loads(result["content"][0]["text"]) is None


def test_list_keys_empty():
    result = call("list_keys", {})
    assert json.loads(result["content"][0]["text"]) == []


# --- Additional publish/poll error paths ---

def test_publish_missing_message_raises():
    with pytest.raises(ValueError, match="message"):
        call("publish", {"topic": "t"})


def test_publish_empty_topic_raises():
    with pytest.raises(ValueError):
        call("publish", {"topic": "", "message": "x"})


def test_poll_topic_missing_cursor_raises():
    with pytest.raises(ValueError, match="cursor"):
        call("poll_topic", {"topic": "t"})


def test_poll_topic_negative_cursor_raises():
    with pytest.raises(ValueError, match="cursor"):
        call("poll_topic", {"topic": "t", "cursor": -1})


def test_poll_topic_float_cursor_raises():
    with pytest.raises(ValueError, match="cursor"):
        call("poll_topic", {"topic": "t", "cursor": 1.5})


def test_poll_unknown_topic_returns_empty():
    result = call("poll_topic", {"topic": "no-such-topic", "cursor": 0})
    data = json.loads(result["content"][0]["text"])
    assert data["messages"] == []
    assert data["next_cursor"] == 0


def test_list_topics_empty():
    result = call("list_topics", {})
    assert json.loads(result["content"][0]["text"]) == []


# --- Additional lock error paths ---

def test_acquire_lock_missing_owner_raises():
    with pytest.raises(ValueError):
        call("acquire_lock", {"resource": "r"})


def test_acquire_lock_empty_resource_raises():
    with pytest.raises(ValueError):
        call("acquire_lock", {"resource": "", "owner": "o"})


def test_acquire_lock_ttl_ms_non_int_raises():
    with pytest.raises(ValueError, match="ttl_ms"):
        call("acquire_lock", {"resource": "r", "owner": "o", "ttl_ms": "fast"})


def test_release_lock_missing_resource_raises():
    with pytest.raises(ValueError):
        call("release_lock", {"owner": "o"})


def test_release_nonexistent_lock_returns_false():
    result = call("release_lock", {"resource": "ghost", "owner": "anyone"})
    assert result["released"] is False


# --- Result structure ---

def test_write_result_content_structure():
    result = call("write_blackboard", {"key": "k", "value": 1})
    assert isinstance(result["content"], list)
    assert result["content"][0]["type"] == "text"
    assert "k" in result["content"][0]["text"]


def test_acquire_result_has_acquired_field():
    result = call("acquire_lock", {"resource": "r", "owner": "a"})
    assert "acquired" in result


def test_release_result_has_released_field():
    state, lock = make_env()
    call("acquire_lock", {"resource": "r", "owner": "a"}, state, lock)
    result = call("release_lock", {"resource": "r", "owner": "a"}, state, lock)
    assert "released" in result
