"""
Shared in-memory state: blackboard, pub/sub topics, and named locks.

All methods are synchronous; thread-safety is the caller's responsibility
(``tools.dispatch_tool`` holds a threading.Lock for the duration of each call).
"""

from __future__ import annotations

import time
from typing import Any, Optional


MAX_KEY_LEN = 512


def validate_key(key: str) -> None:
    """Reject empty or oversized names to prevent degenerate inputs.

    Args:
        key: The key or topic name to validate.

    Raises:
        ValueError: If ``key`` is empty or exceeds ``MAX_KEY_LEN`` characters.
    """
    if not key:
        raise ValueError("Key/topic must not be empty")
    if len(key) > MAX_KEY_LEN:
        raise ValueError("Key/topic must not exceed 512 characters")


class TopicLog:
    """Append-only message log for a single pub/sub topic.

    Consumers track their read position with a cursor (an integer index into
    the internal list).  Polling with a cursor equal to the log length returns
    an empty list, letting callers distinguish "nothing new" from "topic does
    not exist".
    """

    def __init__(self) -> None:
        self._messages: list[Any] = []

    def push(self, message: Any) -> None:
        """Append *message* to the end of the log."""
        self._messages.append(message)

    def poll(self, from_cursor: int) -> tuple[list[Any], int]:
        """Return messages from *from_cursor* onward and the new cursor position.

        Args:
            from_cursor: Index of the first message to return.  Pass 0 to
                read the full log.

        Returns:
            A ``(messages, next_cursor)`` tuple.  *next_cursor* always equals
            the current log length so callers can store it verbatim for the
            next call.
        """
        return self._messages[from_cursor:], len(self._messages)


class LockInfo:
    """Internal record of who holds a resource lock and when it expires."""

    def __init__(self, owner: str, expires_at: Optional[float]) -> None:
        self.owner = owner
        #: Monotonic deadline from ``time.monotonic()``, or ``None`` for an
        #: indefinite lock.
        self.expires_at = expires_at


class SharedState:
    """Central in-memory store shared across all concurrent tool calls.

    Holds three independent namespaces:

    * **blackboard** – arbitrary JSON values keyed by name.
    * **topics** – append-only ``TopicLog`` instances, one per topic name.
    * **locks** – exclusive ``LockInfo`` entries, one per resource name.
    """

    def __init__(self) -> None:
        self._blackboard: dict[str, Any] = {}
        self._topics: dict[str, TopicLog] = {}
        self._locks: dict[str, LockInfo] = {}

    # --- Blackboard ---

    def write(self, key: str, value: Any) -> None:
        """Insert or overwrite *key* with *value* in the blackboard."""
        self._blackboard[key] = value

    def read(self, key: str) -> Any:
        """Return the value stored under *key*, or ``None`` if the key is absent.

        ``None`` mirrors the JSON ``null`` that the Rust implementation returns
        so all three language implementations behave identically.
        """
        return self._blackboard.get(key)

    def list_keys(self) -> list[str]:
        """Return all blackboard keys in sorted order."""
        return sorted(self._blackboard.keys())

    # --- Pub/sub ---

    def publish(self, topic: str, message: Any) -> None:
        """Append *message* to *topic*, creating the topic log if needed."""
        if topic not in self._topics:
            self._topics[topic] = TopicLog()
        self._topics[topic].push(message)

    def poll_topic(self, topic: str, from_cursor: int) -> tuple[list[Any], int]:
        """Poll *topic* for messages starting at *from_cursor*.

        Returns ``([], 0)`` for topics that have never been published to, so
        the caller can use the same cursor-update logic regardless of whether
        the topic exists yet.
        """
        if topic not in self._topics:
            return [], 0
        return self._topics[topic].poll(from_cursor)

    def list_topics(self) -> list[str]:
        """Return all topic names in sorted order."""
        return sorted(self._topics.keys())

    # --- Locks ---

    def acquire_lock(self, resource: str, owner: str, ttl_ms: Optional[int]) -> bool:
        """Attempt to acquire an exclusive lock on *resource* for *owner*.

        The same owner may always re-acquire (idempotent renewal, optionally
        extending the TTL).  A different owner is blocked while a non-expired
        lock is held.

        Args:
            resource: Name of the resource to lock.
            owner: Caller-chosen identifier; used to verify release ownership.
            ttl_ms: Optional lock lifetime in milliseconds.  ``None`` means
                the lock is held indefinitely until explicitly released.

        Returns:
            ``True`` if the lock was acquired, ``False`` if it is currently
            held by a different (non-expired) owner.
        """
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
        """Release the lock on *resource* if it is currently held by *owner*.

        Returns:
            ``True`` if the lock was released, ``False`` if the resource is not
            locked or the caller is not the current owner.
        """
        existing = self._locks.get(resource)
        if existing is not None and existing.owner == owner:
            del self._locks[resource]
            return True
        return False
