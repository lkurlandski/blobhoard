"""
Tests for streams: coverage and determinism of every shuffle mode, partitioning between ranks
and workers, balancing, resume, separate processes, reads of compressed, large and sparse
objects, and memory that does not grow with object size.
"""

from __future__ import annotations

import collections
import json
import multiprocessing
import os
import subprocess
import sys
import textwrap
import tracemalloc
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import numpy as np
import pytest
from hypothesis import given
from hypothesis import strategies as st

import blobhoard
from blobhoard import Digest
from blobhoard import Selection
from blobhoard import Store
from blobhoard import Stream
from blobhoard import stream as stream_module
from blobhoard.stream import _round_robin_quota
from synthetic import MiB
from synthetic import SyntheticObject

N = 400
type Shuffle = Literal["chunks", "exact", "none"]
type Uneven = Literal["truncate", "repeat", "allow"]
MODES: list[Shuffle] = ["chunks", "exact", "none"]


def _payload(i: int) -> bytes:
    return (b"item %05d|" % i) * (5 + (i * 37) % 300)


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Store:
    root = tmp_path_factory.mktemp("stream") / "s"
    s = blobhoard.create(root, schema={"label": int, "name": str})
    # Small chunks give many units; two batches give two index files.
    for batch in range(2):
        with s.writer(seed=batch, chunk_size=16 << 10, expected_bytes=0) as w:
            for i in range(batch * N // 2, (batch + 1) * N // 2):
                w.put(
                    _payload(i),
                    key=f"k{i:04d}",
                    meta={"label": i % 3, "name": f"n{i}"},
                    compress=i % 5 == 0,
                )
    s.refresh()
    return s


def _digests(items) -> list[Digest]:
    return [item.digest for item in items]


def _expected(store: Store) -> dict[Digest, bytes]:
    return {Digest.of(_payload(i)): _payload(i) for i in range(N)}


################################################################################
# Coverage and determinism
################################################################################


@pytest.mark.parametrize("shuffle", MODES)
def test_an_epoch_yields_every_object_once_with_its_content(store: Store, shuffle: Shuffle):
    items = list(store.stream(shuffle=shuffle))
    expected = _expected(store)
    assert len(items) == N
    assert {item.digest: item.read() for item in items} == expected
    assert all(item.size == len(expected[item.digest]) for item in items)


@pytest.mark.parametrize("shuffle", MODES)
def test_order_is_a_function_of_the_arguments(store: Store, shuffle: Shuffle):
    first = _digests(store.stream(shuffle=shuffle, seed=1, epoch=2))
    again = _digests(store.stream(shuffle=shuffle, seed=1, epoch=2))
    assert first == again
    if shuffle != "none":
        assert first != _digests(store.stream(shuffle=shuffle, seed=1, epoch=3))
        assert first != _digests(store.stream(shuffle=shuffle, seed=2, epoch=2))


def test_chunk_shuffle_mixes_physical_order(store: Store):
    physical = _digests(store.stream(shuffle="none"))
    position = {d: i for i, d in enumerate(physical)}
    order = [position[d] for d in _digests(store.stream(window=4))]
    # Spearman-like check: consecutive items are far apart physically on average.
    jumps = np.abs(np.diff(order))
    assert jumps.mean() > N / 10
    assert order != sorted(order)


def test_stream_of_a_selection_and_of_its_saved_copy_agree(store: Store, tmp_path: Path):
    sel = store.select("label = 1")
    sel.save(tmp_path / "s.sel", columns=["label", "name"])
    loaded = Selection.load(store, tmp_path / "s.sel")
    for shuffle in MODES:
        a = _digests(store.stream(sel, shuffle=shuffle, seed=4))
        b = _digests(store.stream(loaded, shuffle=shuffle, seed=4))
        assert a == b
        assert set(a) == set(sel)
    # The lazy "all" selection and a materialized copy of it stream the same order.
    store.all().save(tmp_path / "all.sel")
    copy = Selection.load(store, tmp_path / "all.sel")
    assert _digests(store.stream(copy, seed=9)) == _digests(store.stream(seed=9))


def test_items_carry_columns_keys_and_metadata(store: Store, tmp_path: Path):
    sel = store.select("label = 2")
    sel.save(tmp_path / "s.sel", columns=["name"])
    loaded = Selection.load(store, tmp_path / "s.sel")
    for item in store.stream(loaded):
        key = item.key
        assert item.columns == {"name": "n" + key[1:].lstrip("0").rjust(1, "0")}
        assert item.meta["label"] == 2
        with item.open() as f:
            assert f.read() == item.read()
    assert all(item.columns == {} for item in store.stream(sel))


################################################################################
# Partitioning and balancing
################################################################################


@pytest.mark.parametrize("shuffle", MODES)
@pytest.mark.parametrize(("world_size", "num_workers"), [(1, 3), (3, 1), (2, 2), (5, 3)])
def test_slots_are_disjoint_and_cover_the_selection(
    store: Store, shuffle: Shuffle, world_size: int, num_workers: int
):
    seen: collections.Counter[Digest] = collections.Counter()
    for rank in range(world_size):
        for worker in range(num_workers):
            s = store.stream(
                shuffle=shuffle,
                rank=rank,
                world_size=world_size,
                worker=worker,
                num_workers=num_workers,
                uneven="allow",
            )
            items = _digests(s)
            assert len(items) == len(s)
            seen.update(items)
    assert len(seen) == N
    assert set(seen.values()) == {1}


@pytest.mark.parametrize("shuffle", MODES)
def test_truncate_and_repeat_balance_ranks(store: Store, shuffle: Shuffle):
    world_size, num_workers = 3, 2
    sel = store.select("label = 0")  # 134 objects: does not divide evenly
    counts = {}
    modes: list[Uneven] = ["allow", "truncate", "repeat"]
    for uneven in modes:
        per_rank = []
        union: set[Digest] = set()
        for rank in range(world_size):
            s = store.stream(
                sel,
                shuffle=shuffle,
                rank=rank,
                world_size=world_size,
                num_workers=num_workers,
                uneven=uneven,
            )
            items = _digests(s)
            assert len(items) == len(s)
            per_rank.append(len(items))
            union |= set(items)
        counts[uneven] = per_rank
        if uneven in ("allow", "repeat"):
            assert union == set(sel)
    assert sum(counts["allow"]) == len(sel)
    assert len(set(counts["truncate"])) == 1
    assert counts["truncate"][0] == min(counts["allow"])
    assert counts["repeat"] == [max(counts["allow"])] * world_size


def test_whole_rank_interleaves_its_workers(store: Store):
    workers = [_digests(store.stream(worker=w, num_workers=3, uneven="allow")) for w in range(3)]
    expected = []
    queues = [collections.deque(w) for w in workers]
    while any(queues):
        for q in queues:
            if q:
                expected.append(q.popleft())
    assert _digests(store.stream(num_workers=3, uneven="allow")) == expected


def test_rank_and_world_size_default_to_the_environment(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("RANK", "1")
    monkeypatch.setenv("WORLD_SIZE", "2")
    assert _digests(store.stream()) == _digests(store.stream(rank=1, world_size=2))


@given(st.lists(st.integers(0, 20), min_size=1, max_size=6), st.data())
def test_round_robin_quota_matches_a_simulation(lengths: list[int], data: st.DataObject):
    consumed = data.draw(st.integers(0, sum(lengths)))
    remaining = list(lengths)
    taken = [0] * len(lengths)
    order = collections.deque(range(len(lengths)))
    for _ in range(consumed):
        while not remaining[order[0]]:
            order.popleft()
        w = order.popleft()
        remaining[w] -= 1
        taken[w] += 1
        order.append(w)
    assert _round_robin_quota(np.array(lengths), consumed).tolist() == taken


################################################################################
# Resume
################################################################################


@pytest.mark.parametrize("shuffle", MODES)
@pytest.mark.parametrize("uneven", ["truncate", "repeat"])
def test_resume_continues_exactly(store: Store, shuffle: Shuffle, uneven: Uneven):
    sel = store.select("label != 1")

    def make(epoch: int, worker: int | None = None) -> Stream:
        return store.stream(
            sel,
            shuffle=shuffle,
            seed=5,
            epoch=epoch,
            rank=1,
            world_size=3,
            worker=worker,
            num_workers=3,
            uneven=uneven,
        )

    full = _digests(make(1))
    for cut in (0, 1, 7, len(full) // 2, len(full) - 1, len(full)):
        s = make(1)
        it = iter(s)
        head = [next(it).digest for _ in range(cut)]
        state = json.loads(json.dumps(s.state_dict()))  # survives a checkpoint file
        assert state["consumed"] == cut
        resumed = make(0)
        resumed.load_state_dict(state)
        assert head + _digests(resumed) == full
        assert _digests(resumed) == full  # the position applies to one iteration only
        # Each worker of the rank, given the rank's state, skips exactly its share.
        rest: collections.Counter[Digest] = collections.Counter()
        for w in range(3):
            ws = make(0, worker=w)
            ws.load_state_dict(state)
            rest.update(_digests(ws))
        assert rest == collections.Counter(full[cut:])


@pytest.mark.parametrize("shuffle", MODES)
def test_a_worker_can_start_at_a_position_of_its_own_sequence(store: Store, shuffle: Shuffle):
    # Adapters that map their own position to workers (batches, not items) set the start.
    def make(worker: int) -> Stream:
        return store.stream(
            shuffle=shuffle,
            seed=2,
            rank=0,
            world_size=2,
            worker=worker,
            num_workers=3,
            uneven="repeat",
        )

    lengths = make(0)._worker_lengths()
    for w in range(3):
        full = _digests(make(w))
        assert len(full) == lengths[w]
        for start in (0, 1, len(full) // 2, len(full)):
            s = make(w)
            s._start = start
            assert _digests(s) == full[start:]
            assert _digests(s) == full  # the start applies to one iteration only


def test_state_of_another_stream_is_refused(store: Store):
    state = store.stream(seed=1).state_dict()
    for other in (
        store.stream(seed=2),
        store.stream(seed=1, world_size=2),
        store.stream(seed=1, shuffle="exact"),
        store.stream(store.select("label = 0"), seed=1),
    ):
        with pytest.raises(ValueError, match="does not match"):
            other.load_state_dict(state)
    with pytest.raises(ValueError, match="rank's position"):
        store.stream(worker=0, num_workers=2).state_dict()


def test_set_epoch_restarts_with_a_new_order(store: Store):
    s = store.stream(seed=3)
    first = _digests(s)
    s.set_epoch(1)
    assert s.state_dict()["epoch"] == 1
    second = _digests(s)
    assert set(first) == set(second)
    assert first != second


def test_set_epoch_keeps_a_position_just_loaded(store: Store):
    # Training loops call set_epoch at the start of every epoch, also of the one they resume.
    full = _digests(store.stream(seed=3, epoch=2))
    it = iter(s := store.stream(seed=3, epoch=2))
    for _ in range(5):
        next(it)
    resumed = store.stream(seed=3)
    resumed.load_state_dict(s.state_dict())
    resumed.set_epoch(2)
    assert _digests(resumed) == full[5:]
    resumed.set_epoch(2)  # nothing was loaded since: from the start
    assert _digests(resumed) == full
    resumed.load_state_dict(s.state_dict())
    resumed.set_epoch(1)
    assert _digests(resumed) == _digests(store.stream(seed=3, epoch=1))


################################################################################
# Separate processes
################################################################################


def _orders_in_child(path: str, conn) -> None:  # runs in a forked child
    s = blobhoard.open(path)
    conn.send(
        [
            [d.hex() for d in _digests(s.stream(rank=r, world_size=2, worker=w, num_workers=2))]
            for r in range(2)
            for w in range(2)
        ]
    )
    conn.close()


def test_orders_agree_across_processes(store: Store):
    here = [
        [d.hex() for d in _digests(store.stream(rank=r, world_size=2, worker=w, num_workers=2))]
        for r in range(2)
        for w in range(2)
    ]
    # A fresh interpreter.
    script = textwrap.dedent(f"""
        import json, blobhoard
        s = blobhoard.open({store.path!r})
        print(json.dumps([[i.digest.hex() for i in s.stream(rank=r, world_size=2, worker=w,
                                                             num_workers=2)]
                          for r in range(2) for w in range(2)]))
    """)
    out = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    assert json.loads(out.stdout) == here
    # A forked child that inherits an open store.
    ctx = multiprocessing.get_context("fork")
    parent, child = ctx.Pipe()
    p = ctx.Process(target=_orders_in_child, args=(store.path, child))
    p.start()
    assert parent.recv() == here
    p.join()
    assert p.exitcode == 0


################################################################################
# Reading
################################################################################


def test_large_objects_are_read_when_used(store: Store, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(stream_module, "LARGE", 1000)
    expected = _expected(store)
    for shuffle in MODES:
        items = list(store.stream(shuffle=shuffle))
        lazy = [item for item in items if item._data is None]
        assert lazy
        assert all(item.size > 1000 or item._loc.stored_size > 1000 for item in lazy)
        assert {i.digest: i.read() for i in items} == expected


def test_gaps_in_sparse_units_are_skipped(store: Store, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(stream_module, "GAP", 0)
    reads: list[int] = []
    original = stream_module._shard.pread_exact

    def counting(fd: int, offset: int, size: int) -> bytes:
        reads.append(size)
        return original(fd, offset, size)

    monkeypatch.setattr(stream_module._shard, "pread_exact", counting)
    sel = store.select("label = 0").sample(30, seed=1)
    expected = _expected(store)
    items = list(store.stream(sel))
    assert {i.digest: i.read() for i in items} == {d: expected[d] for d in sel}
    assert len(reads) >= len(sel) - 5  # one read per run of adjacent objects
    assert sum(reads) < sum(store.stat(d).stored_size for d in sel) + 30 * 4096


def test_units_of_large_objects_are_read_one_by_one(store: Store, monkeypatch: pytest.MonkeyPatch):
    expected = _expected(store)
    for shuffle in ("chunks", "none"):
        together = list(store.stream(shuffle=shuffle))
        with monkeypatch.context() as patch:
            patch.setattr(stream_module, "ALONE", 1)
            apart = list(store.stream(shuffle=shuffle))
        assert _digests(apart) == _digests(together)
        assert {i.digest: i.read() for i in apart} == expected
        assert all(isinstance(i._data, bytes) for i in apart)
        stored = [i for i in apart if i._loc.stored_size == i.size]
        assert all(i.read() is i._data for i in stored)  # no copy


@pytest.mark.parametrize("alone", [1, stream_module.ALONE])
def test_read_size_limits_each_read_and_changes_nothing_else(
    store: Store, monkeypatch: pytest.MonkeyPatch, alone: int
):
    monkeypatch.setattr(stream_module, "ALONE", alone)
    reads: list[int] = []
    original = stream_module._shard.pread_exact

    def counting(fd: int, offset: int, size: int) -> bytes:
        reads.append(size)
        return original(fd, offset, size)

    expected = _expected(store)
    for shuffle in MODES:
        usual = _digests(store.stream(shuffle=shuffle))
        with monkeypatch.context() as patch:
            patch.setattr(stream_module._shard, "pread_exact", counting)
            items = list(store.stream(shuffle=shuffle, read_size=1000, prefetch_threads=2))
        assert max(reads) == 1000
        assert _digests(items) == usual
        assert {i.digest: i.read() for i in items} == expected


@pytest.mark.parametrize("arguments", [{"read_size": 0}, {"prefetch_threads": 0}])
def test_reading_options_must_be_positive(store: Store, arguments: dict[str, int]):
    with pytest.raises(ValueError, match=f"{next(iter(arguments))} must be at least 1"):
        store.stream(**arguments)  # ty: ignore[invalid-argument-type] - one int option at a time


def test_members_read_one_by_one_are_announced_first(store: Store, monkeypatch: pytest.MonkeyPatch):
    calls: list[tuple[str, int, int]] = []
    read = stream_module._shard.pread_exact

    def announce(fd: int, offsets: list[int], sizes: list[int]) -> None:
        calls.extend(("announce", o, n) for o, n in zip(offsets, sizes, strict=True))

    def counting(fd: int, offset: int, size: int) -> bytes:
        calls.append(("read", offset, size))
        return read(fd, offset, size)

    monkeypatch.setattr(stream_module, "_announce", announce)
    monkeypatch.setattr(stream_module._shard, "pread_exact", counting)
    sel = store.select("label = 0").sample(30, seed=1)  # sparse: the gaps must not be announced
    list(store.stream(sel, prefetch_threads=1))  # one unit at a time
    assert {what for what, _, _ in calls} == {"read"}  # small objects: nothing to announce
    calls.clear()
    monkeypatch.setattr(stream_module, "ALONE", 1)
    list(store.stream(sel, prefetch_threads=1))
    announced = [(o, n) for what, o, n in calls if what == "announce"]
    assert announced == [(o, n) for what, o, n in calls if what == "read"]
    assert len(announced) == len(sel)
    assert calls[0][0] == "announce"


@pytest.mark.skipif(not hasattr(os, "posix_fadvise"), reason="needs posix_fadvise")
def test_one_hint_covers_each_run_of_objects(monkeypatch: pytest.MonkeyPatch):
    hints: list[tuple[int, int]] = []

    def record(fd: int, offset: int, size: int, advice: int) -> None:
        hints.append((offset, size))

    monkeypatch.setattr(os, "posix_fadvise", record)
    gap = stream_module.GAP
    stream_module._announce(0, [], [])
    assert hints == []
    stream_module._announce(0, [100, 300 + gap, 1000 + 2 * gap], [200, 10, 5])
    assert hints == [(100, 210 + gap), (1000 + 2 * gap, 5)]  # a gap of exactly GAP is bridged


def test_streaming_works_without_posix_fadvise(store: Store, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delattr(os, "posix_fadvise", raising=False)
    monkeypatch.setattr(stream_module, "ALONE", 1)
    assert {i.digest: i.read() for i in store.stream()} == _expected(store)


def test_a_selection_of_another_snapshot_is_refused(store: Store, tmp_path: Path):
    other = blobhoard.create(tmp_path / "other")
    with pytest.raises(ValueError, match="another store"):
        other.stream(store.all())
    old = blobhoard.open(store.path, snapshot=2)
    with pytest.raises(ValueError, match="snapshot"):
        store.stream(old.all())
    for bad in (
        {"shuffle": "random"},
        {"uneven": "x"},
        {"rank": 2, "world_size": 2},
        {"worker": 3, "num_workers": 3},
        {"window": 0},
    ):
        with pytest.raises(ValueError, match=r"must|Need"):
            store.stream(**bad)  # ty: ignore[invalid-argument-type] - invalid on purpose


def _peak(fn: Callable[[], object]) -> int:
    tracemalloc.start()
    try:
        fn()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("alone", [1, 1 << 40], ids=["one by one", "together"])
def test_a_finished_window_is_freed_before_the_next(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, alone: int
):
    monkeypatch.setattr(stream_module, "ALONE", alone)
    s = blobhoard.create(tmp_path / "s")
    with s.writer(seed=0, chunk_size=MiB, expected_bytes=0) as w:
        for i in range(96):
            obj = SyntheticObject(index=i, size=MiB // 4, kind="random", content_seed=i)
            w.put(obj.read(0, obj.size), key=f"o{i}")
    s.refresh()

    def consume() -> None:
        for item in s.stream(window=6, prefetch_bytes=MiB):
            item.read()

    # A window of 6 chunks and up to 2 prefetched ones; two windows at once would be 12.
    chunk = stream_module._units(s.all()).length.mean()
    assert _peak(consume) < 10 * chunk


def test_memory_does_not_grow_with_object_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(stream_module, "LARGE", 2 * MiB)
    peaks = []
    for size in (4 * MiB, 16 * MiB):
        s = blobhoard.create(tmp_path / f"s{size}")
        with s.writer(seed=0) as w:
            for i in range(3):
                obj = SyntheticObject(index=i, size=size, kind="random", content_seed=i)
                w.put(obj.read(0, size), key=f"o{i}")
        s.refresh()

        def consume(s: Store = s) -> None:
            for item in s.stream():
                with item.open() as f:
                    while f.read(MiB):
                        pass

        peaks.append(_peak(consume))
    assert peaks[1] < peaks[0] * 1.5 + MiB
    assert peaks[1] < 6 * MiB
