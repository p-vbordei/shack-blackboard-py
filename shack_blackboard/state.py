"""
Shared in-memory state: blackboard, pub/sub topics, and named locks.
All methods are synchronous; thread-safety is the caller's responsibility.
"""

from __future__ import annotations

import time
from typing import Any, Optional


MAX_KEY_LEN = 512


def validate_key(key: str) -> None:
    """Reject empty or oversized names to prevent degenerate inputs."""
    if not key:
        raise ValueError("Key/topic must not be empty")
    if len(key) > MAX_KEY_LEN:
        raise ValueError("Key/topic must not exceed 512 characters")


class TopicLog:
    """Append-only log for a single topic; consumers poll by cursor index."""

    def __init__(self) -> None:
        self._messages: list[Any] = []

    def push(self, message: Any) -> None:
        self._messages.append(message)

    def poll(self, from_cursor: int) -> tuple[list[Any], int]:
        """Return messages from from_cursor onward and the new cursor position."""
        return self._messages[from_cursor:], len(self._messages)


class LockInfo:
    def __init__(self, owner: str, expires_at: Optional[float]) -> None:
        self.owner = owner
        # expires_at is a monotonic timestamp (time.monotonic()) or None for indefinite
        self.expires_at = expires_at


class SharedState:
    """Central store shared across all concurrent tool calls."""

    def __init__(self) -> None:
        self._blackboard: dict[str, Any] = {}
        self._topics: dict[str, TopicLog] = {}
        self._locks: dict[str, LockInfo] = {}

    # --- Blackboard ---

    def write(self, key: str, value: Any) -> None:
        self._blackboard[key] = value

    def read(self, key: str) -> Any:
        return self._blackboard.get(key)  # None when absent mirrors Rust's Value::Null

    def list_keys(self) -> list[str]:
        return sorted(self._blackboard.keys())

    # --- Pub/sub ---

    def publish(self, topic: str, message: Any) -> None:
        if topic not in self._topics:
            self._topics[topic] = TopicLog()
        self._topics[topic].push(message)

    def poll_topic(self, topic: str, from_cursor: int) -> tuple[list[Any], int]:
        if topic not in self._topics:
            return [], 0
        return self._topics[topic].poll(from_cursor)

    def list_topics(self) -> list[str]:
        return sorted(self._topics.keys())

    # --- Locks ---

    def acquire_lock(self, resource: str, owner: str, ttl_ms: Optional[int]) -> bool:
        now = time.monotonic()
        existing = self._locks.get(resource)
        if existing is not None:
            expired = existing.expires_at is not None and now >= existing.expires_at
            if not expired and existing.owner != owner:
                return False
        expires_at = now + ttl_ms / 1000.0 if ttl_ms is not None else None
        self._locks[resource] = LockInfo(owner, expires_at)
        return True

    def release_lock(self, resource: str, owner: str) -> bool:
        existing = self._locks.get(resource)
        if existing is not None and existing.owner == owner:
            del self._locks[resource]
            return True
        return False
