"""
Valid blobhoard stores with any number of objects that take little disk space, to measure how the
time to open a store grows. Index and catalog are complete; the shards are holes in sparse files,
so every object reads as zeros.
"""

from __future__ import annotations

import random
from collections.abc import Iterator
from pathlib import Path

import numpy as np

import blobhoard
from blobhoard import _index
from blobhoard import _snapshot
from blobhoard._catalog import WorkingCatalog
from blobhoard._catalog import checksum

OBJECT_SIZE = 100_000
SLOT = OBJECT_SIZE + 4096
SHARD_ROWS = 20_000  # 2 GB shards
CHUNK_ROWS = 640
BLOCK = 1 << 20


def key(position: int) -> str:
    return f"key/{position:012d}"


def make(path: Path, objects: int) -> None:
    """
    Write a store of `objects` objects. Keys, digests and locations all ascend together, so
    everything is written in one pass without sorting.
    """
    blobhoard.create(path).close()
    (path / "index").mkdir(exist_ok=True)
    (path / "catalog").mkdir(exist_ok=True)
    shards = []
    for first in range(0, objects, SHARD_ROWS):
        rows = min(SHARD_ROWS, objects - first)
        name = f"shards/synthetic/{first // SHARD_ROWS:06d}.zip"
        (path / name).parent.mkdir(parents=True, exist_ok=True)
        size = rows * SLOT + 4096
        with (path / name).open("wb") as f:
            f.truncate(size)
        shards.append((name, size, rows))
    _write_index(path / "index/synthetic.idx", objects, shards)
    _write_catalog(path, objects)
    (number,) = _snapshot.list_snapshots(path)[-1:] or (0,)
    _snapshot.publish(
        path,
        _snapshot.Manifest(
            store_id=_snapshot.read_descriptor(path),
            number=number + 1,
            parent=number or None,
            created=_snapshot.utc_now(),
            indexes=("index/synthetic.idx",),
            catalogs=("catalog/synthetic.sqlite",),
            catalog_sha256=(checksum(path / "catalog/synthetic.sqlite"),),
            stats=_snapshot.Stats(objects, objects, objects * OBJECT_SIZE),
        ),
    )


def read_one(path: Path, objects: int, seed: int) -> None:
    """
    Open the store and read one random object by key.
    """
    with blobhoard.open(path) as store:
        data = store.get(key(random.Random(seed).randrange(objects)))
    if len(data) != OBJECT_SIZE:
        raise RuntimeError(f"Read {len(data)} bytes.")


def _digests(objects: int) -> Iterator[tuple[int, np.ndarray]]:
    """
    (first position, digests) blocks: evenly spaced 64-bit prefixes, then random bytes.
    """
    step = (1 << 64) // objects
    for start in range(0, objects, BLOCK):
        positions = np.arange(start, min(start + BLOCK, objects), dtype=np.uint64)
        raw = np.empty((len(positions), 32), dtype=np.uint8)
        prefixes = (positions * np.uint64(step)).astype(">u8")
        raw[:, :8] = prefixes.view(np.uint8).reshape(-1, 8)
        raw[:, 8:] = np.random.default_rng(start).integers(
            0, 256, (len(positions), 24), dtype=np.uint8
        )
        yield start, raw


def _write_index(path: Path, objects: int, shards: list[tuple[str, int, int]]) -> None:
    def lookups() -> Iterator[np.ndarray]:
        for start, raw in _digests(objects):
            block = np.empty(len(raw), dtype=_index.LOOKUP_DTYPE)
            block["prefix"] = raw[:, :8].copy().view(">u8")[:, 0]
            block["row"] = np.arange(start, start + len(raw))
            yield block

    def locations() -> Iterator[np.ndarray]:
        for start, raw in _digests(objects):
            positions = np.arange(start, start + len(raw))
            block = np.zeros(len(raw), dtype=_index.LOCATION_DTYPE)
            block["digest"] = raw.view("V32")[:, 0]
            block["shard"] = positions // SHARD_ROWS
            block["data_offset"] = positions % SHARD_ROWS * SLOT + 4096
            block["stored_size"] = block["size"] = OBJECT_SIZE
            yield block

    bits = _index._fanout_bits(objects)
    counts = np.zeros(1 << bits, dtype=np.int64)
    for block in lookups():
        _index._count_buckets(counts, block["prefix"], bits)
    chunks = []
    for number, (_, _, rows) in enumerate(shards):
        first = np.arange(0, rows, CHUNK_ROWS)
        chunk = np.zeros(len(first), dtype=_index.CHUNK_DTYPE)
        chunk["shard"] = number
        chunk["rows"] = np.minimum(CHUNK_ROWS, rows - first)
        chunk["first_row"] = first + number * SHARD_ROWS
        chunk["offset"] = first * SLOT + 4096
        chunk["length"] = (chunk["rows"].astype(np.int64) - 1) * SLOT + OBJECT_SIZE
        chunks.append(chunk)
    _index._write_sections(
        path,
        shards=shards,
        n=objects,
        bits=bits,
        bucket_counts=counts,
        lookup_blocks=lookups(),
        location_blocks=locations(),
        chunk_blocks=chunks,
    )


def _write_catalog(path: Path, objects: int) -> None:
    catalog = WorkingCatalog(path / "tmp/synthetic.sqlite", [], indexes=False)
    for start, raw in _digests(objects):
        # NOTE: `WorkingCatalog.put` takes one record at a time, which needs an hour for 10^8.
        catalog._db.executemany(
            "INSERT INTO records (key, digest, size) VALUES (?, ?, ?)",
            ((key(start + i), digest.tobytes(), OBJECT_SIZE) for i, digest in enumerate(raw)),
        )
    catalog.create_indexes()
    catalog.publish(path / "catalog/synthetic.sqlite")
