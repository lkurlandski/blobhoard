"""
Tests for several threads and processes using one store at once: every way of reading while a
writer commits, rewrites shards and deletes old files, and `fork` while other threads read.
"""

from __future__ import annotations

import gc
import io
import os
import random
import signal
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

import blobhoard
from blobhoard import Digest
from blobhoard import SnapshotExpiredError
from blobhoard import Store
from blobhoard import _fork
from blobhoard import _shard
from blobhoard import store as store_module
from blobhoard.stream import _item_at

KEYS = 60


def _content(key: int, version: int) -> bytes:
    return (b"key %03d version %03d|" % (key, version)) * (1 + key * 7 % 50)


def _check(data: bytes, key: int) -> None:
    """
    `data` is some version of the content of `key`, and whole.
    """
    version = int(data[16:19])
    assert data == _content(key, version)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    store = blobhoard.create(tmp_path / "s", schema={"label": int})
    with store.writer(expected_bytes=1, shard_size=5000) as w:
        for i in range(KEYS):
            w.put(_content(i, 0), key=f"k{i}", meta={"label": i}, compress=i % 3 == 0)
    store.refresh()
    return store


def _read_once(store: Store, rng: random.Random) -> None:
    i = rng.randrange(KEYS)
    key = f"k{i}"
    match rng.randrange(7):
        case 0:
            _check(store.get(key), i)
        case 1:
            assert store.read(key, 4, 3) == b"%03d" % i
        case 2:
            with store.open(key) as f:
                _check(f.read(), i)
        case 3:
            if not store.stat(key).compressed:
                _check(bytes(store.view(key)), i)
        case 4:
            digest = Digest.of(_content(i, 0))
            assert store.keys(digest) in ([key], [])
        case 5:
            (record,) = store.select("label = ?", (i,)).split({"all": 1.0})["all"]
            assert isinstance(record, Digest)
        case _:
            seen = [(int(item.meta["label"] or 0), item.read()) for item in store.stream()]
            assert sorted(label for label, _ in seen) == list(range(KEYS))
            for label, data in seen:
                _check(data, label)


def test_threads_read_while_a_writer_commits_and_collects_garbage(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    # A small cache closes shards all the time while other threads read them.
    monkeypatch.setattr(store_module, "_SHARDS", _shard.ShardFiles(capacity=2))
    done = threading.Event()

    def read(seed: int) -> int:
        rng = random.Random(seed)
        reads = 0
        while not done.is_set() or reads < 20:
            try:
                _read_once(store, rng)
            except SnapshotExpiredError:
                store.refresh()
            reads += 1
        return reads

    with ThreadPoolExecutor(6) as pool:
        readers = [pool.submit(read, seed) for seed in range(6)]
        try:
            for version in range(1, 9):
                with store.writer(on_conflict="replace", expected_bytes=1, shard_size=5000) as w:
                    for i in range(version % 3, KEYS, 3):
                        w.put(_content(i, version), key=f"k{i}", meta={"label": i})
                    w.optimize(reshuffle=version % 2 == 0)
                    w.gc(keep_snapshots=1, keep_for_seconds=0)
        finally:
            done.set()
        assert all(r.result() >= 20 for r in readers)
    store.refresh()
    assert store.verify("full").problems == []


################################################################################
# Fork
################################################################################

needs_fork = pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")


def _exit_status_of_child(work: Callable[[], bool]) -> int | None:
    """
    Run `work` in a forked child: 0 if it returned True, None if it did not finish in time.
    """
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            status = 0 if work() else 1
        finally:
            os._exit(status)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return os.waitstatus_to_exitcode(status)
        time.sleep(0.001)
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    return None


@needs_fork
@pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning")
def test_fork_while_other_threads_read_by_key(store: Store):
    # A lock held by a thread that the child does not have would block the child for ever.
    done = threading.Event()

    def read() -> None:
        while not done.is_set():
            store.get("k1")

    with ThreadPoolExecutor(2) as pool:
        readers = [pool.submit(read) for _ in range(2)]
        try:
            statuses = [
                _exit_status_of_child(lambda: store.get("k2") == _content(2, 0)) for _ in range(20)
            ]
        finally:
            done.set()
        for r in readers:
            r.result()
    assert statuses == [0] * 20


@needs_fork
@pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning")
def test_fork_waits_for_a_lock_and_releases_it_on_both_sides():
    lock = _fork.new_lock()
    held, release = threading.Event(), threading.Event()

    def hold() -> None:
        with lock:
            held.set()
            release.wait(0.2)

    thread = threading.Thread(target=hold)
    thread.start()
    held.wait()
    assert _exit_status_of_child(lambda: lock.acquire(timeout=1)) == 0
    thread.join()
    assert lock.acquire(timeout=1)
    lock.release()


@needs_fork
@pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning")
def test_garbage_collection_during_a_fork_does_not_block(store: Store):
    # Other modules' fork handlers run while the locks are held, and can set off a collection
    # that finds an abandoned store.
    def collect_while_locked() -> bool:
        gc.disable()
        abandoned = [blobhoard.open(store.path)]
        assert abandoned[0].get("k1") == _content(1, 0)
        abandoned.append(abandoned)  # a cycle, so only the garbage collector frees it
        del abandoned
        _fork._before_fork()
        freed = gc.collect()
        _fork._after_fork()
        return freed > 0

    assert _exit_status_of_child(collect_while_locked) == 0


################################################################################
# Shards leaving the cache while they are read
################################################################################


def _read_to_file(store: Store, key: str) -> bytes:
    out = io.BytesIO()
    store.copy_to(key, out)
    return out.getvalue()


def _read_into(store: Store, key: str) -> bytes:
    buffer = bytearray(store.stat(key).size)
    assert store.readinto(key, buffer) == len(buffer)
    return bytes(buffer)


def _read_item(store: Store, key: str) -> bytes:
    (position,) = [i for i, d in enumerate(store.all()) if store.keys(d) == [key]]
    return _item_at(store, store.all(), position).read()


@pytest.mark.parametrize("compress", [False, True])
@pytest.mark.parametrize(
    "read",
    [
        lambda store, key: store.get(key),
        lambda store, key: store.read(key, 0, 1 << 20),
        lambda store, key: store.open(key).read(),
        _read_into,
        _read_to_file,
        _read_item,
    ],
    ids=["get", "read", "open", "readinto", "copy_to", "item"],
)
def test_a_shard_stays_open_while_it_is_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    read: Callable[[Store, str], bytes],
    compress: bool,
):
    # Other threads can push the shard out of the cache between any two steps of a read. If that
    # closed it, its descriptor number could already belong to another shard.
    store = blobhoard.create(tmp_path / "s")
    with store.writer(expected_bytes=1, shard_size=1, frame_size=4096, compress=compress) as w:
        for i in range(4):
            w.put(b"%d" % i * 10_000, key=f"k{i}")
    store.refresh()
    cache = _shard.ShardFiles(capacity=1)
    monkeypatch.setattr(store_module, "_SHARDS", cache)
    others = [store._view.file(s.path) for s in store._view.indexes[0].shards[1:]]
    pread, preadv = os.pread, os.preadv

    def evict() -> None:
        for path in others:
            cache.open(path)

    def evict_and_pread(fd: int, size: int, offset: int) -> bytes:
        evict()
        return pread(fd, size, offset)

    def evict_and_preadv(fd: int, buffers: list[memoryview], offset: int) -> int:
        evict()
        return preadv(fd, buffers, offset)

    monkeypatch.setattr(os, "pread", evict_and_pread)
    monkeypatch.setattr(os, "preadv", evict_and_preadv)
    assert read(store, "k0") == b"0" * 10_000
