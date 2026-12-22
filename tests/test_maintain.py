"""
Tests for maintenance: merging index and catalog files at commit, optimize (compaction, merging
undersized shards, reshuffling), garbage collection, and crash safety while maintaining.
"""

from __future__ import annotations

import itertools
import math
import os
import subprocess
import sys
import tempfile
import textwrap
import time
import tracemalloc
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st

import blobhoard
from blobhoard import Digest
from blobhoard import FormatError
from blobhoard import LockedError
from blobhoard import SnapshotExpiredError
from blobhoard import Store
from blobhoard import _maintain


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return blobhoard.create(tmp_path / "s", schema={"label": int})


def _content(i: int, size: int = 1000) -> bytes:
    return (b"object %06d " % i) * (size // 14 + 1)


def _manifest(store: Store) -> blobhoard.SnapshotInfo:
    return store.snapshots()[-1]


def _files(store: Store, sub: str) -> set[str]:
    root = Path(store.path)
    return {p.relative_to(root).as_posix() for p in (root / sub).rglob("*") if p.is_file()}


def _check(store: Store, model: dict[str, bytes]) -> None:
    """
    The store holds exactly `model`, verifies at every level, and its counts are exact.
    """
    store.refresh()
    for key, content in model.items():
        assert store.get(key) == content
    assert len(store) == len(model)
    report = store.verify("full")
    assert report.ok, report.problems
    assert report.objects_checked == len(set(model.values()))


################################################################################
# Merge policy
################################################################################


@given(sizes=st.lists(st.integers(1, 1000), min_size=1, max_size=30))
def test_merge_start_restores_the_geometric_invariant(sizes: list[int]):
    files: list[int] = []
    for size in sizes:
        files.append(size)
        start = _maintain.merge_start(files)
        if start < len(files) - 1:
            files = [*files[:start], sum(files[start:])]
        assert all(a >= 2 * b for a, b in itertools.pairwise(files))
    assert len(files) <= math.log2(sum(sizes)) + 1


def test_many_small_commits_keep_few_index_and_catalog_files(store: Store):
    model = {}
    for i in range(40):
        with store.writer(expected_bytes=1) as w:
            w.put(_content(i), key=f"k{i}", meta={"label": i})
        model[f"k{i}"] = _content(i)
    store.refresh()
    manifest = store._view.manifest
    assert len(manifest.indexes) <= math.log2(40) + 1
    assert len(manifest.catalogs) <= math.log2(40) + 1
    # Files merged away while committing are removed at once; older ones wait for gc.
    assert len(_files(store, "index")) < 2 * 40
    _check(store, model)


def test_merging_drops_deleted_objects_from_the_index_and_deletion_list(store: Store):
    with store.writer(expected_bytes=1) as w:
        w.put(_content(0), key="gone")
        w.put(_content(1), key="kept")
    with store.writer() as w:
        w.delete("gone")
    store.refresh()
    assert store._view.manifest.deleted is not None
    # A larger commit makes the policy merge the first index into it.
    with store.writer(expected_bytes=1) as w:
        for i in range(2, 6):
            w.put(_content(i), key=f"k{i}")
    store.refresh()
    view = store._view
    assert len(view.manifest.indexes) == 1
    assert view.manifest.deleted is None
    assert view.find(bytes(Digest.of(_content(0)))) is None
    _check(store, {"kept": _content(1), **{f"k{i}": _content(i) for i in range(2, 6)}})


################################################################################
# Optimize
################################################################################


def test_optimize_leaves_one_index_one_catalog_and_no_deletion_list(store: Store):
    model = {}
    for batch in range(5):
        with store.writer(expected_bytes=1) as w:
            for i in range(batch * 10, batch * 10 + 10):
                w.put(_content(i), key=f"k{i}", meta={"label": i})
                model[f"k{i}"] = _content(i)
            for i in range(batch * 10, batch * 10 + 10, 3):
                w.delete(f"k{i}")
                del model[f"k{i}"]
    with store.writer() as w:
        number = w.optimize()
        assert w.optimize() == number  # already optimized: nothing to do
    store.refresh()
    manifest = store._view.manifest
    assert store.snapshot == number
    assert (len(manifest.indexes), len(manifest.catalogs), manifest.deleted) == (1, 1, None)
    assert store.meta("k1") == {"label": 1}
    _check(store, model)


# Small shards with little padding, so that a few objects fill one.
SMALL_SHARD = 10_000


def _two_shard_store(store: Store) -> list[str]:
    """
    Two shards of 9 objects each, in one commit; returns their paths.
    """
    with store.writer(expected_bytes=1, seed=1, shard_size=SMALL_SHARD, alignment=64) as w:
        for i in range(18):
            w.put(_content(i), key=f"k{i}")
    store.refresh()
    shards = [s.path for s in store._view.indexes[0].shards]
    assert len(shards) == 2
    return shards


def _shard_of(store: Store, key: str) -> str:
    store.refresh()
    digest = bytes(Digest.of(store.get(key)))
    found = store._view.find(digest)
    assert found is not None
    return found[0]


def test_optimize_rewrites_only_shards_with_enough_dead_bytes(store: Store):
    shards = _two_shard_store(store)
    in_first = [f"k{i}" for i in range(18) if _shard_of(store, f"k{i}") == shards[0]]
    with store.writer(shard_size=SMALL_SHARD, alignment=64) as w:
        w.delete(in_first[0])  # under 25% of the first shard
        w.optimize(min_dead_fraction=0.25)
    store.refresh()
    assert {s.path for s in store._view.indexes[0].shards} == set(shards)
    assert store._view.manifest.deleted is None  # left out of the index, bytes still there

    with store.writer(shard_size=SMALL_SHARD, alignment=64) as w:
        for key in in_first[1:4]:
            w.delete(key)
        w.optimize(min_dead_fraction=0.25)
    store.refresh()
    now = {s.path for s in store._view.indexes[0].shards}
    assert shards[1] in now
    assert shards[0] not in now
    model = {f"k{i}": _content(i) for i in range(18) if f"k{i}" not in in_first[:4]}
    _check(store, model)


@pytest.mark.parametrize("alignment", [1, 16, 4096, 32768])
@pytest.mark.parametrize("sizes", [[0], [10], [100, 3990], [4096] * 5, [1, 40_000, 7]])
def test_optimize_leaves_small_shards_without_dead_bytes_alone(
    store: Store, alignment: int, sizes: list[int]
):
    with store.writer(alignment=alignment, expected_bytes=1) as w:
        for i, size in enumerate(sizes):
            w.put(bytes([i]) * size, key=f"k{i}")
        first = w.optimize(min_dead_fraction=0.02)
        assert first == 2
        assert w.optimize(min_dead_fraction=0.02) == first


def test_optimize_combines_undersized_shards(store: Store):
    for i in range(6):
        with store.writer(expected_bytes=1) as w:
            w.put(_content(i), key=f"k{i}")
    store.refresh()
    assert len({_shard_of(store, f"k{i}") for i in range(6)}) == 6
    with store.writer(shard_size=1 << 20) as w:
        w.optimize()
    assert len({_shard_of(store, f"k{i}") for i in range(6)}) == 1
    _check(store, {f"k{i}": _content(i) for i in range(6)})


def test_optimize_copies_compressed_objects_as_stored(store: Store):
    text = b"compressible text " * 50_000
    for i in range(3):
        with store.writer(expected_bytes=1, compress=True, frame_size=64 << 10) as w:
            w.put(text + bytes([i]), key=f"t{i}")
    store.refresh()
    before = store.stat("t0").stored_size
    with store.writer(shard_size=1 << 30) as w:
        w.optimize()
    store.refresh()
    info = store.stat("t0")
    assert info.compressed
    assert info.stored_size == before
    assert store.read("t2", len(text), 10) == bytes([2])
    _check(store, {f"t{i}": text + bytes([i]) for i in range(3)})


def test_reshuffle_puts_all_objects_in_one_random_order(store: Store):
    for batch in range(4):  # batches ingested "class by class"
        with store.writer(expected_bytes=1, seed=batch) as w:
            for i in range(batch * 25, batch * 25 + 25):
                w.put(_content(i, 200), key=f"k{i}", meta={"label": batch})
    with store.writer(shard_size=1 << 30, seed=7) as w:
        w.optimize(reshuffle=True)
    store.refresh()
    index = store._view.indexes[0]
    assert len(index.shards) == 1
    keys = {bytes(Digest.of(_content(i, 200))): i // 25 for i in range(100)}
    labels = [keys[bytes(d)] for d in index.locations["digest"].tolist()]
    assert labels != sorted(labels)
    assert sorted(labels) == sorted(keys.values())
    # The first quarter of the physical order mixes classes.
    assert len(set(labels[:25])) > 1
    _check(store, {f"k{i}": _content(i, 200) for i in range(100)})


def test_optimize_of_a_store_whose_objects_were_all_deleted(store: Store):
    with store.writer() as w:
        w.put(b"x", key="a")
    with store.writer() as w:
        w.delete("a")
        w.optimize()
    store.refresh()
    assert store._view.manifest.indexes == ()
    assert store.verify("full").ok
    assert len(store) == 0


def test_optimize_rejects_an_invalid_threshold(store: Store):
    with store.writer() as w, pytest.raises(ValueError, match="min_dead_fraction"):
        w.optimize(min_dead_fraction=0)


################################################################################
# Garbage collection
################################################################################


def test_gc_removes_old_snapshots_and_files_they_alone_used(store: Store):
    shards = _two_shard_store(store)
    with store.writer() as w:
        w.delete("k0")
        w.optimize(reshuffle=True)
    old = blobhoard.open(store.path, snapshot=2)
    with store.writer() as w:
        report = w.gc(keep_snapshots=1, keep_for_seconds=0)
    store.refresh()
    assert report.snapshots_removed == list(range(1, store.snapshot))
    assert report.bytes_freed > 0
    assert not any((Path(store.path) / p).exists() for p in shards)
    assert [s.number for s in store.snapshots()] == [store.snapshot]
    used = {*store._view.manifest.indexes, *store._view.manifest.catalogs}
    assert _files(store, "index") | _files(store, "catalog") == used
    assert _files(store, "tmp") == set()
    with pytest.raises(SnapshotExpiredError):
        old.get("k1")
    _check(store, {f"k{i}": _content(i) for i in range(1, 18)})


def test_gc_keeps_recent_snapshots(store: Store):
    for i in range(3):
        with store.writer() as w:
            w.put(_content(i), key=f"k{i}")
    with store.writer() as w:
        report = w.gc(keep_snapshots=1)  # all are younger than a day
    assert report.snapshots_removed == []
    assert blobhoard.open(store.path, snapshot=2).get("k0") == _content(0)


def test_gc_keeps_an_old_snapshot_that_was_replaced_only_now(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    # A job that reads the newest snapshot of a store nobody changed for days must survive a
    # writer that commits, optimizes and collects garbage.
    hours_ago = 0.0

    def utc_now() -> str:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - hours_ago * 3600))

    monkeypatch.setattr("blobhoard._snapshot.utc_now", utc_now)
    hours_ago = 240
    with store.writer() as w:
        w.put(_content(1), key="a")  # snapshot 2
    reader = blobhoard.open(store.path)
    hours_ago = 0
    with store.writer(on_conflict="replace") as w:
        w.put(_content(2), key="a")
        w.optimize(reshuffle=True)
        report = w.gc()
    assert report.snapshots_removed == [1]  # replaced 10 days ago
    assert reader.snapshot == 2
    assert reader.get("a") == _content(1)

    tomorrow = time.time() + 25 * 3600
    with store.writer() as w:
        monkeypatch.setattr("time.time", lambda: tomorrow)
        report = w.gc()
    assert report.snapshots_removed == [2]


def test_gc_removes_garbage_of_a_crashed_writer_but_not_pending_work(store: Store):
    root = Path(store.path)
    (root / "shards" / "dead-batch").mkdir()
    (root / "shards" / "dead-batch" / "000000.zip").write_bytes(b"partial")
    (root / "tmp" / "dead-batch.sqlite").write_bytes(b"partial")
    (root / "index" / "dead-batch.idx").write_bytes(b"partial")
    with store.writer() as w:
        w.put(_content(1), key="pending")
        report = w.gc()
        assert report.files_removed == 3
    assert not (root / "shards" / "dead-batch").exists()
    store.refresh()
    assert store.get("pending") == _content(1)


def test_gc_refuses_when_a_retained_snapshot_is_unreadable(store: Store):
    with store.writer() as w:
        w.put(b"x", key="a")
    store.refresh()
    (Path(store.path) / store._view.manifest.indexes[0]).write_bytes(b"garbage")
    with store.writer(on_conflict="replace") as w, pytest.raises(FormatError):
        w.gc()


def test_gc_needs_the_lock(store: Store):
    w = store.writer()
    with pytest.raises(LockedError):
        store.writer()
    w.close()


################################################################################
# A model of random operations, with maintenance in between
################################################################################

_maintenance_ops = st.lists(
    st.tuples(
        st.lists(
            st.tuples(
                st.sampled_from(["put", "delete", "put"]),
                st.sampled_from("abcdefgh"),
                st.integers(0, 6),
            ),
            max_size=8,
        ),
        st.sampled_from(["none", "none", "optimize", "reshuffle", "gc"]),
        st.sampled_from([0.01, 0.1, 1.0]),
    ),
    min_size=1,
    max_size=5,
)


@settings(max_examples=25, deadline=None)
@given(commits=_maintenance_ops)
def test_store_matches_a_dict_model_through_maintenance(
    commits: list[tuple[list[tuple[str, str, int]], str, float]],
):
    with tempfile.TemporaryDirectory() as tmp:
        store = blobhoard.create(Path(tmp, "s"))
        model: dict[str, bytes] = {}
        for ops, maintenance, threshold in commits:
            with store.writer(on_conflict="replace", expected_bytes=1, shard_size=4000) as w:
                for op, key, value in ops:
                    if op == "put":
                        model[key] = _content(value, 300 * (value + 1))
                        w.put(model[key], key=key)
                    elif key in model:
                        w.delete(key)
                        del model[key]
                if maintenance in ("optimize", "reshuffle"):
                    w.optimize(reshuffle=maintenance == "reshuffle", min_dead_fraction=threshold)
                elif maintenance == "gc":
                    w.gc(keep_snapshots=1, keep_for_seconds=0)
            store.refresh()
            stats = _manifest(store)
            _check(store, model)
            assert stats.objects == len(set(model.values()))
            assert stats.stored_bytes == sum(len(v) for v in set(model.values()))
        store.close()


################################################################################
# Crash safety
################################################################################

_CRASH_SCRIPT = textwrap.dedent(
    """
    import os, sys
    import blobhoard
    from blobhoard import _snapshot

    root, step, occurrence, reshuffle = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
    seen = 0

    def hook(name):
        global seen
        if name == step:
            seen += 1
            if seen == occurrence:
                os._exit(17)

    store = blobhoard.open(root)
    _snapshot.fault_hook = hook
    with store.writer(shard_size=1 << 30) as w:
        w.optimize(reshuffle=reshuffle == "1", min_dead_fraction=0.01)
    os._exit(0)
    """
)


@pytest.mark.parametrize(
    ("step", "occurrence", "reshuffle"),
    [
        ("object-copied", 3, False),
        ("object-copied", 3, True),
        ("shards-rewritten", 1, False),
        ("manifest-written", 1, True),
        ("manifest-linked", 1, False),
        ("committed", 1, True),
    ],
)
def test_crash_while_optimizing_leaves_a_consistent_store(
    store: Store, step: str, occurrence: int, reshuffle: bool
):
    model = {}
    for batch in range(3):
        with store.writer(expected_bytes=1) as w:
            for i in range(batch * 5, batch * 5 + 5):
                model[f"k{i}"] = _content(i)
                w.put(model[f"k{i}"], key=f"k{i}")
            w.delete(f"k{batch * 5}")
            del model[f"k{batch * 5}"]
    store.refresh()
    before = store.snapshot
    script = [sys.executable, "-c", _CRASH_SCRIPT, store.path, step, str(occurrence)]
    result = subprocess.run(
        [*script, "1" if reshuffle else "0"], check=False, capture_output=True, text=True
    )
    assert result.returncode == 17, result.stderr

    store.refresh()
    assert store.snapshot in (before, before + 1)
    _check(store, model)
    lock = Path(store.path, "LOCK")
    lock.write_text(lock.read_text().replace('"pid": ', '"pid": 1000000000 + '))
    with store.writer(break_stale_lock=True) as w:
        w.gc(keep_snapshots=1, keep_for_seconds=0)
        w.optimize()
    store.refresh()
    assert _files(store, "tmp") == set()
    assert len(store._view.manifest.indexes) == 1
    shards = {s.path for s in store._view.indexes[0].shards}
    with store.writer() as w:
        w.gc(keep_snapshots=1, keep_for_seconds=0)
    assert _files(store, "shards") == shards
    _check(store, model)


@pytest.mark.parametrize(
    ("keep_snapshots", "keep_for_seconds"), [(0, 0.0), (1, -1.0), (1, float("nan"))]
)
def test_gc_refuses_an_invalid_retention(
    store: Store, keep_snapshots: int, keep_for_seconds: float
):
    with store.writer() as w:
        for i in range(3):
            w.put(b"object %d" % i)
            w.commit()
        with pytest.raises(ValueError, match="keep_snapshots must be"):
            w.gc(keep_snapshots=keep_snapshots, keep_for_seconds=keep_for_seconds)
    assert len(store.snapshots()) == 4


def test_fault_hook_names_are_reached(store: Store, monkeypatch: pytest.MonkeyPatch):
    seen: list[str] = []
    monkeypatch.setattr("blobhoard._snapshot.fault_hook", seen.append)
    with store.writer(expected_bytes=1) as w:
        w.put(b"a", key="a")
        w.put(b"b", key="b")
    with store.writer() as w:
        w.delete("a")
        w.optimize(min_dead_fraction=0.01)
    assert {"object-copied", "shards-rewritten", "indexes-merged"} <= set(seen)


def _optimize_peak(root: Path, size: int, compress: bool) -> int:
    store = blobhoard.create(root)
    big = os.urandom(1 << 20) * (size >> 20)
    for i in range(2):
        with store.writer(expected_bytes=1, compress=compress) as w:
            w.put(big + bytes([i]), key=f"big{i}")
    del big
    with store.writer() as w:
        tracemalloc.start()
        w.optimize(reshuffle=True)
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
    store.refresh()
    assert store.verify("full").ok
    return peak


@pytest.mark.parametrize("compress", [False, True])
def test_optimize_copies_large_objects_in_bounded_memory(tmp_path: Path, compress: bool):
    small = _optimize_peak(tmp_path / "small", 16 << 20, compress)
    large = _optimize_peak(tmp_path / "large", 48 << 20, compress)
    assert large < small + (1 << 20)
    assert large < 24 << 20  # copy blocks of 8 MiB, far below one 48 MiB object
