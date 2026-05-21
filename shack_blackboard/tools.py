"""
MCP tool schema definitions and dispatch logic.

``TOOLS_SCHEMA`` lists every tool this server exposes, in the format the
``tools/list`` method returns.  ``dispatch_tool`` is the single entry point
that executes a named tool against the shared state.
"""

from __future__ import annotations

import json
import threading
from typing import Any

from .state import SharedState, validate_key


TOOLS_SCHEMA = [
    {
        "name": "write_blackboard",
        "description": "Write a value under a key in the shared blackboard. Overwrites any existing value.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string", "description": "Unique key for the entry"},
                "value": {"description": "Arbitrary JSON value to store"},
            },
            "required": ["key", "value"],
        },
    },
    {
        "name": "read_blackboard",
        "description": "Read the value stored under a key. Returns null if the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "list_keys",
        "description": "List all keys currently stored in the blackboard.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "publish",
        "description": "Append a message to a topic's log. Creates the topic if it does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "topic": {"type": "string"},
                "message": {"description": "Arbitrary JSON message to publish"},
            },
            "required": ["topic", "message"],
        },
    },
    {
        "name": "poll_topic",
        "description": (
            "Retrieve messages from a topic starting at a given cursor offset. "
            "Returns new messages and the updated cursor."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "topic": {"type": "string"},
                "cursor": {
                    "type": "integer",
                    "description": (
                        "Index of the first message to return. Pass 0 for all messages. "
                        "Use the returned next_cursor on subsequent calls."
                    ),
                    "minimum": 0,
                },
            },
            "required": ["topic", "cursor"],
        },
    },
    {
        "name": "list_topics",
        "description": "List all topic names that have received at least one published message.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "acquire_lock",
        "description": "Acquire an exclusive lock on a named resource. Returns acquired=true on success.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "resource": {"type": "string"},
                "owner": {
                    "type": "string",
                    "description": "Caller-chosen identifier for the lock holder",
                },
                "ttl_ms": {
                    "type": "integer",
                    "description": "Optional lock lifetime in milliseconds. Omit for an indefinite lock.",
                    "minimum": 1,
                },
            },
            "required": ["resource", "owner"],
        },
    },
    {
        "name": "release_lock",
        "description": "Release an exclusive lock. Only the original owner may release it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "resource": {"type": "string"},
                "owner": {"type": "string"},
            },
            "required": ["resource", "owner"],
        },
    },
]


def _required_str(args: Any, field: str) -> str:
    """Extract a required string field from *args*.

    Args:
        args: The tool ``arguments`` value, expected to be a ``dict``.
        field: The field name to extract.

    Returns:
        The field value as a ``str``.

    Raises:
        ValueError: If ``args`` is not a dict, the field is absent, or its
            value is not a string.
    """
    if not isinstance(args, dict):
        raise ValueError(f"Missing or invalid parameter: {field} (must be a string)")
    val = args.get(field)
    if not isinstance(val, str):
        raise ValueError(f"Missing or invalid parameter: {field} (must be a string)")
    return val


def dispatch_tool(name: str, args: Any, state: SharedState, lock: threading.Lock) -> dict:
    """Execute a named tool and return the MCP result object.

    Acquires *lock* for the full duration of the call so that concurrent
    requests from the async server loop cannot interleave mutations.

    Args:
        name: The tool name, e.g. ``"write_blackboard"``.
        args: The ``arguments`` dict from the ``tools/call`` params.
        state: The shared in-memory state.
        lock: The server-wide mutex.

    Returns:
        A ``{"content": [...]}`` dict suitable for a ``tools/call`` response.

    Raises:
        ValueError: For invalid or missing arguments, or an unknown tool name.
    """
    with lock:
        return _dispatch(name, args, state)


def _dispatch(name: str, args: Any, state: SharedState) -> dict:
    if name == "write_blackboard":
        key = _required_str(args, "key")
        if not isinstance(args, dict) or "value" not in args:
            raise ValueError("Missing required parameter: value")
        value = args["value"]
        validate_key(key)
        state.write(key, value)
        return {"content": [{"type": "text", "text": f"Written key: {key}"}]}

    if name == "read_blackboard":
        key = _required_str(args, "key")
        value = state.read(key)
        return {"content": [{"type": "text", "text": json.dumps(value)}]}

    if name == "list_keys":
        keys = state.list_keys()
        return {"content": [{"type": "text", "text": json.dumps(keys)}]}

    if name == "publish":
        topic = _required_str(args, "topic")
        if not isinstance(args, dict) or "message" not in args:
            raise ValueError("Missing required parameter: message")
        message = args["message"]
        validate_key(topic)
        state.publish(topic, message)
        return {"content": [{"type": "text", "text": f"Published to topic: {topic}"}]}

    if name == "poll_topic":
        topic = _required_str(args, "topic")
        if not isinstance(args, dict):
            raise ValueError("Missing or invalid parameter: cursor (must be non-negative integer)")
        cursor_raw = args.get("cursor")
        if not isinstance(cursor_raw, int) or cursor_raw < 0:
            raise ValueError("Missing or invalid parameter: cursor (must be non-negative integer)")
        messages, next_cursor = state.poll_topic(topic, cursor_raw)
        result = {"topic": topic, "messages": messages, "next_cursor": next_cursor}
        return {"content": [{"type": "text", "text": json.dumps(result)}]}

    if name == "list_topics":
        topics = state.list_topics()
        return {"content": [{"type": "text", "text": json.dumps(topics)}]}

    if name == "acquire_lock":
        resource = _required_str(args, "resource")
        owner = _required_str(args, "owner")
        validate_key(resource)
        validate_key(owner)
        ttl_ms = args.get("ttl_ms") if isinstance(args, dict) else None
        if ttl_ms is not None and not isinstance(ttl_ms, int):
            raise ValueError("ttl_ms must be an integer")
        acquired = state.acquire_lock(resource, owner, ttl_ms)
        if acquired:
            msg = f"Lock acquired on {resource} by {owner}"
        else:
            msg = f"Lock on {resource} is held by another owner"
        return {"content": [{"type": "text", "text": msg}], "acquired": acquired}

    if name == "release_lock":
        resource = _required_str(args, "resource")
        owner = _required_str(args, "owner")
        released = state.release_lock(resource, owner)
        if released:
            msg = f"Lock on {resource} released by {owner}"
        else:
            msg = f"No lock on {resource} held by {owner}"
        return {"content": [{"type": "text", "text": msg}], "released": released}

    raise ValueError(f"Unknown tool: {name}")
