"""
Scale tests of index and catalog files with synthetic locations (no object data).

The quick tests check that merging and verifying index files use memory that does not grow with
the number of rows. `test_index_at_scale` and `test_catalog_at_scale` measure merge time, lookup
latency and memory at a size set by BLOBHOARD_SCALE_ROWS (default 10^6); they run with
--run-slow, and write to BLOBHOARD_SCALE_DIR if set (an index of 10^9 rows takes 80 GB).
"""

from __future__ import annotations

import os
import platform
import random
import time
import tracemalloc
from collections.abc import Callable
from collections.abc import Iterator
from pathlib import Path
from typing import Literal
from typing import NamedTuple
from typing import cast

import numpy as np
import pytest

from blobhoard import Selection
from blobhoard import SelectionSpec
from blobhoard import Store
from blobhoard import _catalog
from blobhoard import _index
from blobhoard import stream as stream_module
from blobhoard._catalog import Record
from blobhoard._catalog import WorkingCatalog
from blobhoard._random import Permutation
from blobhoard._random import derive_key
from blobhoard._snapshot import Column
from blobhoard._view import View
from blobhoard.stream import Stream
from blobhoard.stream import _Units

OBJECT_SIZE = 100_000
SHARD_ROWS = 20_000  # about 2 GB shards of 100 KB objects


def _peak(fn: Callable[[], object]) -> int:
    tracemalloc.start()
    try:
        fn()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def _synthetic_blocks(
    rows: int, part: int, parts: int, block: int, seed: int
) -> Iterator[tuple[np.ndarray, np.ndarray]]:
    """
    (lookup, location) blocks of part `part` of `parts` interleaved synthetic indexes.

    Digest prefixes are spread evenly over the 64-bit space with the parts interleaved, so a
    merge has to interleave every range; the location column is in digest order (the lookup
    column is then the identity), which keeps generation streaming.
    """
    total = rows * parts
    step = (1 << 64) // max(total, 1)
    for start in range(0, rows, block):
        n = min(block, rows - start)
        j = np.arange(start, start + n, dtype=np.uint64)
        prefix = (j * np.uint64(parts) + np.uint64(part)) * np.uint64(step)
        rest = np.random.default_rng([seed, part, start]).integers(0, 256, (n, 24), dtype=np.uint8)
        raw = np.empty((n, 32), dtype=np.uint8)
        raw[:, :8] = prefix.astype(">u8").view(np.uint8).reshape(n, 8)
        raw[:, 8:] = rest
        loc = np.zeros(n, dtype=_index.LOCATION_DTYPE)
        loc["digest"] = raw.view("V32")[:, 0]
        loc["shard"] = j // np.uint64(SHARD_ROWS)
        loc["data_offset"] = (j % np.uint64(SHARD_ROWS)) * np.uint64(
            OBJECT_SIZE + 4096
        ) + np.uint64(4096)
        loc["stored_size"] = OBJECT_SIZE
        loc["size"] = OBJECT_SIZE
        lookup = np.empty(n, dtype=_index.LOOKUP_DTYPE)
        lookup["prefix"] = prefix
        lookup["row"] = j
        yield lookup, loc


def _write_synthetic(path: Path, rows: int, part: int, parts: int, *, block: int = 1 << 20) -> None:
    shards = []
    for s in range(-(-rows // SHARD_ROWS)):
        count = min(SHARD_ROWS, rows - s * SHARD_ROWS)
        shards.append((f"shards/p{part}/{s:06d}.zip", count * (OBJECT_SIZE + 4096) + 4096, count))
    bits = _index._fanout_bits(rows)
    counts = np.zeros(1 << bits, dtype=np.int64)
    for lookup, _ in _synthetic_blocks(rows, part, parts, block, seed=0):
        _index._count_buckets(counts, lookup["prefix"], bits)
    chunks = []
    for s, (_, _, count) in enumerate(shards):
        # Chunks of 640 rows (64 MiB of 100 KB objects).
        first = np.arange(0, count, 640)
        c = np.zeros(len(first), dtype=_index.CHUNK_DTYPE)
        c["shard"] = s
        c["rows"] = np.minimum(640, count - first)
        c["first_row"] = first + s * SHARD_ROWS
        c["offset"] = first * (OBJECT_SIZE + 4096) + 4096
        c["length"] = (c["rows"].astype(np.int64) - 1) * (OBJECT_SIZE + 4096) + OBJECT_SIZE
        chunks.append(c)
    _index._write_sections(
        path,
        shards=shards,
        n=rows,
        bits=bits,
        bucket_counts=counts,
        lookup_blocks=(lk for lk, _ in _synthetic_blocks(rows, part, parts, block, seed=0)),
        location_blocks=(lc for _, lc in _synthetic_blocks(rows, part, parts, block, seed=0)),
        chunk_blocks=chunks,
    )


################################################################################
# Bounded memory
################################################################################


def _merge_peak(tmp: Path, rows: int, monkeypatch: pytest.MonkeyPatch) -> int:
    monkeypatch.setattr(_index, "MERGE_RANGE_ROWS", 1 << 13)
    monkeypatch.setattr(_index, "VERIFY_BLOCK", 1 << 13)
    tmp.mkdir()
    inputs = []
    for part in range(4):
        _write_synthetic(tmp / f"{part}.idx", rows, part, 4, block=1 << 13)
        index = _index.Index(tmp / f"{part}.idx")
        index.verify()
        inputs.append(_index.MergeInput(index, np.arange(0, rows, 1000)))
    peak = _peak(lambda: _index.merge_indexes(tmp / "m.idx", inputs))
    merged = _index.Index(tmp / "m.idx")
    assert len(merged) == 4 * (rows - len(range(0, rows, 1000)))
    verify_peak = _peak(merged.verify)
    # Verification may hold one byte per row.
    return max(peak, verify_peak - len(merged))


def test_merge_and_verify_memory_does_not_grow_with_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    small = _merge_peak(tmp_path / "small", 20_000, monkeypatch)
    large = _merge_peak(tmp_path / "large", 160_000, monkeypatch)
    # Eight times the rows: only the fanout table and the dropped rows (8 bytes each) grow.
    assert large < small + (1 << 20)


################################################################################
# Measurements at a chosen size
################################################################################


def _scale_rows() -> int:
    return int(float(os.environ.get("BLOBHOARD_SCALE_ROWS", "1e6")))


def _scale_dir(tmp_path: Path) -> Path:
    base = os.environ.get("BLOBHOARD_SCALE_DIR")
    path = Path(base) / f"scale-{os.getpid()}" if base is not None else tmp_path
    path.mkdir(parents=True, exist_ok=True)
    return path


def _report(name: str, values: dict[str, object]) -> None:
    lines = [f"{name} ({platform.python_version()}, {platform.processor() or platform.machine()})"]
    lines += [f"  {k}: {v}" for k, v in values.items()]
    print("\n".join(lines))


@pytest.mark.slow
def test_index_at_scale(tmp_path: Path):
    rows = _scale_rows()
    parts = 8
    root = _scale_dir(tmp_path)
    started = time.perf_counter()
    for part in range(parts):
        _write_synthetic(root / f"{part}.idx", rows // parts, part, parts)
    written = time.perf_counter() - started
    inputs = [_index.Index(root / f"{part}.idx") for part in range(parts)]

    tracemalloc.start()
    started = time.perf_counter()
    _index.merge_indexes(root / "merged.idx", inputs)
    merge_seconds = time.perf_counter() - started
    merge_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    for part in range(parts):
        (root / f"{part}.idx").unlink()

    merged = _index.Index(root / "merged.idx")
    assert len(merged) == rows // parts * parts
    rng = random.Random(1)
    probes = [bytes(merged.locations[rng.randrange(len(merged))]["digest"]) for _ in range(10_000)]
    started = time.perf_counter()
    for digest in probes:
        assert merged.find(digest) is not None
    find_us = (time.perf_counter() - started) / len(probes) * 1e6
    batch = np.frombuffer(b"".join(probes), dtype="V32")
    started = time.perf_counter()
    assert (merged.find_many(batch) >= 0).all()
    find_many_us = (time.perf_counter() - started) / len(probes) * 1e6

    tracemalloc.start()
    started = time.perf_counter()
    merged.verify()
    verify_seconds = time.perf_counter() - started
    verify_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    size = (root / "merged.idx").stat().st_size
    (root / "merged.idx").unlink()
    _report(
        "index",
        {
            "rows": rows,
            "file GB": round(size / 1e9, 2),
            "write 8 inputs s": round(written, 1),
            "merge 8 -> 1 s": round(merge_seconds, 1),
            "merge peak MB": round(merge_peak / 1e6, 1),
            "verify s": round(verify_seconds, 1),
            "verify peak MB": round(verify_peak / 1e6, 1),
            "find warm us": round(find_us, 1),
            "find_many us per digest": round(find_many_us, 2),
        },
    )
    assert merge_peak < 1 << 30


SCHEMA = [Column("label", "INTEGER", indexed=True)]


def _write_catalog(path: Path, work: Path, keys: range, salt: int) -> None:
    working = WorkingCatalog(work, SCHEMA)
    for i in keys:
        digest = (i * 2654435761 + salt).to_bytes(32, "little")
        working.put(Record(f"key/{i:012d}", digest, OBJECT_SIZE, {"label": i % 1000}))
    working.publish(path)


@pytest.mark.slow
def test_catalog_at_scale(tmp_path: Path):
    rows = _scale_rows()
    root = _scale_dir(tmp_path)
    started = time.perf_counter()
    _write_catalog(root / "a.sqlite", root / "wa", range(0, rows, 2), 0)
    _write_catalog(root / "b.sqlite", root / "wb", range(1, rows, 2), 1)
    written = time.perf_counter() - started
    started = time.perf_counter()
    _catalog.merge(
        [root / "a.sqlite", root / "b.sqlite"],
        SCHEMA,
        out=root / "m.sqlite",
        work=root / "wm",
        tombstones=False,
    )
    merge_seconds = time.perf_counter() - started
    catalogs = _catalog.Catalogs(root, ["m.sqlite"], SCHEMA, 1)
    rng = random.Random(1)
    keys = [f"key/{rng.randrange(rows):012d}" for _ in range(10_000)]
    started = time.perf_counter()
    for key in keys:
        assert catalogs.lookup(key) is not None
    lookup_us = (time.perf_counter() - started) / len(keys) * 1e6
    size = (root / "m.sqlite").stat().st_size
    catalogs.close()
    for name in ("a.sqlite", "b.sqlite", "m.sqlite"):
        (root / name).unlink()
    _report(
        "catalog",
        {
            "rows": rows,
            "file GB": round(size / 1e9, 2),
            "write 2 halves s": round(written, 1),
            "merge 2 -> 1 s": round(merge_seconds, 1),
            "lookup warm us": round(lookup_us, 1),
        },
    )


################################################################################
# Stream planning
################################################################################


class _SyntheticStore(NamedTuple):
    """
    What a stream asks of its store before it reads, and what a selection asks of its manifest.

    Attributes:
        store_id: Id of the store.
        snapshot: Number of the snapshot, for the store.
        number: Number of the snapshot, for the manifest.
    """

    store_id: str = ""
    snapshot: int = 0
    number: int = 0


class _SyntheticView:
    """
    The parts of a snapshot view that planning uses, over one synthetic index file.

    Attributes:
        indexes: The one index file.
        row_bases: Global row of each index file's first row, and the total.
        deleted_global_rows: Global rows of deleted objects (none).
        deleted: Digests of deleted objects (none).
        manifest: The id of the store and the number of the snapshot.
    """

    def __init__(self, index: _index.Index) -> None:
        self.indexes = [index]
        self.row_bases = np.array([0, len(index)], dtype=np.int64)
        self.deleted_global_rows = np.zeros(0, dtype=np.int64)
        self.deleted = np.zeros(0, dtype="V32")
        self.manifest = _SyntheticStore()


def _selection(view: _SyntheticView, rows: np.ndarray | None) -> Selection:
    spec = cast(
        "SelectionSpec",
        {
            "store_id": "",
            "snapshot": 0,
            "where": None,
            "params": [],
            "keys_digest": None,
            "steps": [],
        },
    )
    return Selection(cast("Store", object()), cast("View", view), rows, spec)  # store unused


def _plan(selection: Selection, slots: int) -> np.ndarray:
    units = stream_module._units(selection)
    order = Permutation(len(units.count), derive_key("units", 0, 0))(np.arange(len(units.count)))
    slot_of = np.arange(len(order)) % slots
    return np.bincount(slot_of, weights=units.count[order], minlength=slots)


def test_planning_memory_does_not_grow_with_rows(tmp_path: Path):
    peaks = []
    for rows in (64_000, 512_000):
        _write_synthetic(tmp_path / f"{rows}.idx", rows, 0, 1, block=1 << 14)
        view = _SyntheticView(_index.Index(tmp_path / f"{rows}.idx"))
        peaks.append(_peak(lambda view=view: _plan(_selection(view, None), 64)))
    # Only per-chunk arrays (about 80 bytes per 640 rows) grow.
    assert peaks[1] < peaks[0] + (1 << 20)


def _stream(
    selection: Selection,
    *,
    shuffle: Literal["chunks", "exact"] = "chunks",
    seed: int = 0,
    rank: int = 0,
    world_size: int,
    num_workers: int,
) -> Stream:
    return Stream(
        cast("Store", _SyntheticStore()),  # planning reads no objects
        selection,
        shuffle=shuffle,
        seed=seed,
        epoch=0,
        rank=rank,
        world_size=world_size,
        worker=None,
        num_workers=num_workers,
        uneven="truncate",
        window=4,
        prefetch_bytes=0,
        prefetch_threads=1,
        read_size=None,
    )


@pytest.mark.parametrize("shuffle", ["chunks", "exact"])
@pytest.mark.parametrize("every", [1, 10])
def test_memory_of_a_resume_does_not_grow_with_rows(
    tmp_path: Path, shuffle: Literal["chunks", "exact"], every: int
):
    peaks = []
    for rows in (64_000, 512_000):
        _write_synthetic(tmp_path / f"{rows}.idx", rows, 0, 1, block=1 << 14)
        view = _SyntheticView(_index.Index(tmp_path / f"{rows}.idx"))
        selection = _selection(view, None if every == 1 else np.arange(0, rows, every))

        def resume(selection: Selection = selection) -> None:
            state = _stream(selection, shuffle=shuffle, world_size=4, num_workers=4)._state(500)
            for world_size in (2, 3):
                s = _stream(selection, shuffle=shuffle, world_size=world_size, num_workers=2)
                s.load_state_dict(state)
                assert len(s) > 0
                state = s._state(200)

        peaks.append(_peak(resume))
    # Only per-chunk arrays grow, and the unused objects of the 16 windows in progress are the same.
    assert peaks[1] < peaks[0] + (1 << 20)


@pytest.mark.parametrize(("old", "new"), [((16, 4), (8, 4)), ((8, 8), (16, 4)), ((5, 3), (12, 2))])
def test_ranks_stay_balanced_after_a_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, old: tuple[int, int], new: tuple[int, int]
):
    chunk = 640
    monkeypatch.setitem(globals(), "SHARD_ROWS", 30 * chunk)  # no smaller chunk at a shard's end
    _write_synthetic(tmp_path / "s.idx", 30 * 30 * chunk, 0, 1, block=1 << 16)
    selection = _selection(_SyntheticView(_index.Index(tmp_path / "s.idx")), None)
    partly_used = 0
    for seed in range(20):
        before = _stream(selection, seed=seed, world_size=old[0], num_workers=old[1])
        state = before._state(len(before) * (seed + 1) // 25)
        s = _stream(selection, seed=seed, world_size=new[0], num_workers=new[1])
        s.load_state_dict(state)
        plan = s._get_plan()
        assert isinstance(plan.work, _Units)
        partly_used += len(plan.work.members)
        shares = plan.lengths.reshape(new[1], new[0]).sum(axis=0)
        assert shares.max() - shares.min() <= 3 * chunk
    assert partly_used


@pytest.mark.slow
def test_planning_at_scale(tmp_path: Path):
    rows = _scale_rows()
    root = _scale_dir(tmp_path)
    _write_synthetic(root / "plan.idx", rows, 0, 1)
    view = _SyntheticView(_index.Index(root / "plan.idx"))
    results: dict[str, object] = {"rows": rows}
    for name, selected in (("all", None), ("every 10th row", np.arange(0, rows, 10))):
        selection = _selection(view, selected)
        tracemalloc.start()
        started = time.perf_counter()
        lengths = _plan(selection, 256)
        results[f"plan {name} s"] = round(time.perf_counter() - started, 2)
        results[f"plan {name} peak MB"] = round(tracemalloc.get_traced_memory()[1] / 1e6, 1)
        tracemalloc.stop()
        assert int(lengths.sum()) == len(selection)
    # An exact shuffle evaluates the permutation only at a worker's own positions.
    permutation = Permutation(rows, derive_key("exact", 0, 0))
    positions = 7 + 256 * np.arange(min(rows // 256, 1 << 20))
    started = time.perf_counter()
    permutation(positions)
    results["exact: us per position"] = round(
        (time.perf_counter() - started) / max(len(positions), 1) * 1e6, 3
    )
    (root / "plan.idx").unlink()
    _report("planning", results)
