"""
Locks that are safe to use across `fork`.

A child of `fork` has only the thread that forked. A lock that another thread held at that moment
stays locked in the child for ever, and what it protects (such as an SQLite connection in use)
may be in the middle of a change. So `fork` waits here until no thread holds one of these locks.
"""

from __future__ import annotations

import os
import threading
import weakref

__all__ = ["new_lock"]

_registry = threading.Lock()
_locks: weakref.WeakSet[threading.Lock] = weakref.WeakSet()
_held: list[threading.Lock] = []


def new_lock() -> threading.Lock:
    """
    A lock that no other thread holds while the process forks.

    Hold it only briefly, since `fork` waits for it, and never while acquiring another lock made
    here, since `fork` acquires all of them in no particular order.
    """
    lock = threading.Lock()
    with _registry:
        _locks.add(lock)
    return lock


def _before_fork() -> None:
    _registry.acquire()
    for lock in list(_locks):
        lock.acquire()
        _held.append(lock)


def _after_fork() -> None:
    while _held:
        _held.pop().release()
    _registry.release()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_before_fork, after_in_parent=_after_fork, after_in_child=_after_fork
    )
