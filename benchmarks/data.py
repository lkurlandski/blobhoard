"""
The datasets, written once before anything is timed.

A source is one file with the objects' bytes back to back, plus a table of where each object is.
Every system is fed from a memory map of that file, so an ingest measures the system's work and
not the speed of generating or opening the input.
"""

from __future__ import annotations

import hashlib
import mmap
import multiprocessing
import os
import sys
from collections.abc import Callable
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from statistics import NormalDist

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))

from synthetic import DatasetSpec
from synthetic import KiB
from synthetic import Kind
from synthetic import MiB
from synthetic import SyntheticObject
from synthetic import generate

#: Median object size of each dataset.
DATASETS = {
    "32k": 32 * KiB,
    "256k": 256 * KiB,
    "2m": 2 * MiB,
    "16m": 16 * MiB,
    "128m": 128 * MiB,
    "mixed": 512 * KiB,
}
#: The datasets of the smallest objects are smaller too, or they would be too many files.
DATASET_BYTES = dict.fromkeys(DATASETS, 256 << 30) | {"32k": 128 << 30}
#: Standard deviation of log(size). With 0.5, 90% of the objects are between 0.44 and 2.3 times the
#: median; with 1.65, between 0.066 and 15 times.
SPREADS = dict.fromkeys(DATASETS, 0.5) | {"mixed": 1.65}

KINDS: tuple[Kind, ...] = ("random", "structured", "text")
KIND_SHARES = (0.5, 0.3, 0.2)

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

    Attributes:
        name: The dataset's name.
        objects: OBJECT_DTYPE records: where in `payload` each object starts, its size and SHA-256.
        payload: The file holding every object's bytes.
        total_bytes: The objects' total size.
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

    def warm(self) -> None:
        """
        Read the whole payload, so that an ingest finds its input in memory.
        """
        buffer = bytearray(16 << 20)
        with self.payload.open("rb", buffering=0) as f:
            while f.readinto(buffer):
                pass


def sizes_of(name: str, scale: float = 1.0) -> np.ndarray:
    """
    The object sizes of dataset `name`, in the order the objects are stored.

    Sizes are log-normal. They are the distribution's values at evenly spaced quantiles, in random
    order, instead of random draws, so a dataset has the intended shape at every scale.
    """
    median, spread = DATASETS[name], SPREADS[name]
    count = max(8, round(DATASET_BYTES[name] * scale / (median * np.exp(spread**2 / 2))))
    grid = np.linspace(-6, 6, 20001)
    levels = [NormalDist().cdf(g) for g in grid]
    z = np.interp((np.arange(count) + 0.5) / count, levels, grid)
    sizes = np.round(median * np.exp(spread * z)).astype(np.int64)
    return np.random.default_rng(0).permutation(sizes)


def prepare(name: str, root: Path, *, scale: float = 1.0) -> Source:
    """
    Open the dataset `name` under `root`, generating it first if it is not there.

    Args:
        name: A key of `DATASETS`.
        root: The directory that holds the sources.
        scale: Multiplies the number of objects.
    """

    def make() -> list[SyntheticObject]:
        sizes = sizes_of(name, scale).tolist()
        rng = np.random.default_rng(1)
        kinds = rng.choice(len(KINDS), len(sizes), p=KIND_SHARES).tolist()
        return [
            SyntheticObject(i, size, KINDS[kind], i)
            for i, (size, kind) in enumerate(zip(sizes, kinds, strict=True))
        ]

    return _prepare(f"{name}-{scale:g}", make, root)


def prepare_spec(label: str, spec: DatasetSpec, root: Path) -> Source:
    """
    Open the source `label` under `root`, generating it from `spec` first if it is not there.
    """
    return _prepare(label, lambda: list(generate(spec)), root)


def _prepare(label: str, make: Callable[[], list[SyntheticObject]], root: Path) -> Source:
    directory = root / label
    table, payload = directory / "objects.npy", directory / "payload.bin"
    if not table.exists():  # written last, so its presence means the payload is complete
        directory.mkdir(parents=True, exist_ok=True)
        objects = make()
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
