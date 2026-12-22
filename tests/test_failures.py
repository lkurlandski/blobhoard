"""
Random operations with random failures: whatever fails, and whether or not the program goes on,
the store must verify and hold one of the states the writer went through.
"""

from __future__ import annotations

import contextlib
import errno
import os
import random
from pathlib import Path

import pytest

import blobhoard
from blobhoard import Store
from blobhoard import Writer
from blobhoard import _shard
from blobhoard import _snapshot

type State = dict[str, tuple[bytes, int]]


class _Failures:
    """
    Makes the n-th of the following writes, syncs, links and named steps fail, once.

    Attributes:
        left: Operations to let through before the failure; None for no failure.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.left: int | None = None
        write_all, fsync, link = _shard.write_all, os.fsync, os.link

        def failing_write(fd: int, data: _shard.Data, offset: int) -> None:
            self._count()
            write_all(fd, data, offset)

        def failing_fsync(fd: int) -> None:
            self._count()
            fsync(fd)

        def failing_link(source: Path, target: Path) -> None:
            self._count()
            link(source, target)
            self._count()  # the link exists, but the call is reported as failed

        monkeypatch.setattr(_shard, "write_all", failing_write)
        monkeypatch.setattr(os, "fsync", failing_fsync)
        monkeypatch.setattr(os, "link", failing_link)
        monkeypatch.setattr(_snapshot, "fault_hook", lambda _: self._count())

    def _count(self) -> None:
        if self.left is None:
            return
        self.left -= 1
        if self.left < 0:
            self.left = None
            raise OSError(errno.ENOSPC, "No space left on device")


def _published(path: str) -> State:
    store = blobhoard.open(path)
    state: State = {}
    for record in store.records():
        label = record.meta["label"]
        assert isinstance(label, int)
        state[record.key] = (store.get(record.key), label)
    return state


def _object(rng: random.Random) -> tuple[str, bytes, int]:
    content = bytes([rng.randrange(20)]) * rng.choice([1, 700, 2100])
    return f"k{rng.randrange(12)}", content, rng.randrange(5)


def _step(w: Writer, rng: random.Random, state: State, seen: list[State]) -> State:
    """
    One random operation. Every state it may leave goes to `seen` before it starts.

    Returns:
        The state after it.
    """
    new: State
    match rng.choice(["put"] * 6 + ["put_many"] * 2 + ["delete"] * 3 + ["commit", "maintain"]):
        case "put":
            key, content, label = _object(rng)
            new = {**state, key: (content, label)}
            seen.append(new)
            w.put(content, key=key, meta={"label": label})
            return new
        case "put_many":
            objects = [_object(rng) for _ in range(5)]
            new = dict(state)
            for key, content, label in objects:
                new[key] = (content, label)
                seen.append(dict(new))
            w.put_many([(k, c, {"label": m}) for k, c, m in objects], threads=rng.choice([1, 3]))
            return new
        case "delete" if state:
            key = rng.choice(sorted(state))
            new = {k: v for k, v in state.items() if k != key}
            seen.append(new)
            w.delete(key)
            return new
        case "commit":
            w.commit()
        case "maintain":
            match rng.randrange(4):
                case 0:
                    w.optimize(min_dead_fraction=rng.choice([0.01, 0.3]))
                case 1:
                    w.optimize(reshuffle=True)
                case 2:
                    w.gc(keep_snapshots=1, keep_for_seconds=0)
                case _:
                    w.repair()
        case _:
            pass
    return state


def _write(store: Store, rng: random.Random, seen: list[State]) -> None:
    """
    A writer's life: some operations, and after a failure either the end or `abort`.
    """
    with store.writer(
        on_conflict="replace",
        shard_size=rng.choice([2000, 20_000]),
        expected_bytes=rng.choice([1, 50_000]),
        commit_every=rng.choice([None, None, 5000]),
        seed=rng.randrange(100),
    ) as w:
        state = seen[0]
        for _ in range(rng.randint(1, 12)):
            try:
                state = _step(w, rng, state, seen)
            except (OSError, ValueError):
                if rng.random() < 0.5:
                    raise
                w.abort()
                state = _published(store.path)


@pytest.mark.parametrize("seed", range(40))
def test_random_failures_never_lose_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, seed: int
):
    rng = random.Random(seed)
    store = blobhoard.create(tmp_path / "s", schema={"label": int})
    failures = _Failures(monkeypatch)
    published: State = {}
    for _ in range(6):
        seen = [published]
        failures.left = rng.choice([None, rng.randint(0, 10), rng.randint(0, 80)])
        with contextlib.suppress(OSError, ValueError):
            _write(store, rng, seen)
        failures.left = None
        store.refresh()
        assert store.verify("full").problems == []
        published = _published(store.path)
        assert published in seen
        assert not Path(store.path, "LOCK").exists()
