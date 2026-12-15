"""
The datasets, written once before anything is timed.

A source is one file with the objects' bytes back to back, plus a table of where each object is.
Every system is fed from a memory map of that file, so an ingest measures the system's work and
not the speed of generating or opening the input.
"""

from __future__ import annotations

import dataclasses
import hashlib
import mmap
import multiprocessing
import os
import sys
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))

from synthetic import DatasetSpec
from synthetic import Fixed
from synthetic import MiB
from synthetic import SyntheticObject
from synthetic import generate

#: Full-size datasets; `--scale` multiplies the number of objects.
DATASETS = {
    "lognormal_100k": DatasetSpec(500_000, "lognormal_100k"),
    "large": DatasetSpec(25_000, "large"),
    "heavy_tail": DatasetSpec(40_000, "heavy_tail"),
    # One kind of content each, for compression.
    "text": DatasetSpec(256, Fixed(16 * MiB), {"text": 1}),
    "structured": DatasetSpec(256, Fixed(16 * MiB), {"structured": 1}),
    "random": DatasetSpec(256, Fixed(16 * MiB), {"random": 1}),
}

OBJECT_DTYPE = np.dtype([("offset", "<i8"), ("size", "<i8"), ("sha256", "V32")])
GENERATOR_PROCESSES = 16


def key_of(position: int) -> str:
    """
    The key of the object at `position`: fixed-width, so keys sort in the order of ingestion.
    """
    return f"{position:08d}"


class Source:
    """
    A prepared dataset: `len(source)` objects, each with a key and a read-only view of its bytes.
    """

    def __init__(self, name: str, objects: np.ndarray, payload: Path) -> None:
        self.name = name
        self.objects = objects
        self.payload = payload
        self.total_bytes = int(objects["size"].sum())
        with payload.open("rb") as f:
            self._view = memoryview(mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ))

    def __len__(self) -> int:
        return len(self.objects)

    def data(self, position: int) -> memoryview:
        offset, size, _ = self.objects[position]
        return self._view[offset : offset + size]

    def items(self, start: int = 0, stop: int | None = None) -> Iterator[tuple[str, memoryview]]:
        for position in range(start, len(self) if stop is None else stop):
            yield key_of(position), self.data(position)

    def digests(self) -> list[bytes]:
        return [bytes(d) for d in self.objects["sha256"]]

    def shuffled(self, seed: int) -> Source:
        """
        The same objects in a random order (keys follow the new positions).
        """
        order = np.random.default_rng(seed).permutation(len(self))
        return Source(self.name, self.objects[order], self.payload)

    def warm(self) -> None:
        """
        Read the whole payload, so that an ingest finds its input in memory.
        """
        buffer = bytearray(16 << 20)
        with self.payload.open("rb", buffering=0) as f:
            while f.readinto(buffer):
                pass


def prepare(name: str, root: Path, *, scale: float = 1.0) -> Source:
    """
    Open the dataset `name` under `root`, generating it first if it is not there.

    Args:
        name: A key of `DATASETS`.
        root: The directory that holds the sources.
        scale: Multiplies the number of objects.
    """
    spec = DATASETS[name]
    spec = dataclasses.replace(spec, count=max(1, round(spec.count * scale)))
    return prepare_spec(f"{name}-{spec.count}", spec, root)


def prepare_spec(label: str, spec: DatasetSpec, root: Path) -> Source:
    """
    Open the source `label` under `root`, generating it from `spec` first if it is not there.
    """
    directory = root / label
    table, payload = directory / "objects.npy", directory / "payload.bin"
    if not table.exists():  # written last, so its presence means the payload is complete
        directory.mkdir(parents=True, exist_ok=True)
        objects = list(generate(spec))
        rows = np.zeros(len(objects), dtype=OBJECT_DTYPE)
        rows["size"] = [o.size for o in objects]
        rows["offset"] = np.cumsum(rows["size"]) - rows["size"]
        with payload.open("wb") as f:
            f.truncate(int(rows["size"].sum()))
        jobs = [
            (str(payload), objects[i : i + 64], rows["offset"][i : i + 64].tolist())
            for i in range(0, len(objects), 64)
        ]
        context = multiprocessing.get_context("spawn")
        with ProcessPoolExecutor(GENERATOR_PROCESSES, mp_context=context) as pool:
            digests = [d for part in pool.map(_write_objects, jobs) for d in part]
        rows["sha256"] = np.frombuffer(b"".join(digests), dtype="V32")
        temporary = directory / "objects.tmp.npy"
        np.save(temporary, rows)
        temporary.replace(table)
    return Source(label, np.load(table), payload)


def _write_objects(job: tuple[str, list[SyntheticObject], list[int]]) -> list[bytes]:
    path, objects, offsets = job
    digests = []
    fd = os.open(path, os.O_WRONLY)
    try:
        for obj, start in zip(objects, offsets, strict=True):
            h = hashlib.sha256()
            offset = start
            for chunk in obj.chunks():
                h.update(chunk)
                offset += os.pwrite(fd, chunk, offset)
            digests.append(h.digest())
    finally:
        os.close(fd)
    return digests
