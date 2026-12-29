"""
The benchmark: `python benchmarks/run.py --root <directory on the disk to measure>`.

Without further options it measures everything. Datasets differ only in the size of their objects
(data.py). For each one, one system after another stores it, is measured, and is deleted again:

    search   Shuffled streams with different numbers of workers and settings, one run each. The
             fastest are used for `stream` and `subset`. If one of those fails, such as for lack
             of memory, all of them are measured with the next fastest settings instead.
    stream   One shuffled pass through a data loader. Cold.
    subset   The same over random tenths of the objects, one after another.
    random   Whole objects at random with 1 and 8 reader processes, one by one and in batches; for
             some datasets also 64 KiB ranges, and objects that are in memory already.
    calls    System calls of 1,000 random reads, counted by `strace`; not timed.
    ingest   Storing a tenth of a dataset, with 1 and 8 workers. Ends with a flush to disk.
    index    Scanning WebDataset's shards, which random reads need once.
    delete   Deleting the store, and what it consisted of.
    storage  The storage itself: large reads with 32 threads, without any system.
    open     From opening a blobhoard store to its first object, for growing numbers of objects.

Streams record how many bytes had arrived at which time; results.py derives the speed from that.

Every measurement is a fresh process. Between measurements, a reference read shows whether the
storage is as fast as usual. If it was much slower before or after a measurement, that one is made
again, once.

Results are appended to a JSON-lines file: a line that describes the machine, then one per
measurement. Started again with the same --out, a run continues where it stopped.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import gc
import hashlib
import importlib
import itertools
import json
import multiprocessing
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Any
from typing import cast

import numpy as np

import blobhoard
import measure
import synthetic_store
from data import DATASETS
from data import Source
from data import key_of
from data import prepare
from measure import Cost
from measure import Json
from results import BATCHES
from results import RANGE_SIZE
from results import REPETITIONS
from results import Curve
from results import random_kinds
from results import random_work
from results import speeds_of
from results import subset_speed
from systems import MAX_BATCH
from systems import SYSTEMS
from systems import Data
from systems import GiB
from systems import MiB
from systems import Name
from systems import Stored
from systems import System
from systems import index_tar_shards
from systems import many

STREAM_SECONDS = 60.0
"""A stream ends after this time, or when END of the dataset has arrived."""
END = 0.9
"""At the very end, a system that reads ahead only hands out what it already holds."""
CURVE_SECONDS = 0.2
SUBSETS = 10
SUBSET_SECONDS = 10.0
"""Subsets are streamed until this time was measured, without the first moments of each."""

INGEST_REPETITIONS = 3
INGEST_SCALE = 0.1
"""With this, the input and what is written fit into 64 GB of memory together."""
CALLS = 1000
READ_SECONDS = 10.0
READ_COUNT = 100
"""Random reads go on for this long, and until this many were made by all processes together."""
READ_LIMIT = 120.0
WORKERS = (4, 8, 16, 32)
SEARCH_SEED = 1000
"""Added to a repetition's number for the search, so that it sees other orders than the results."""
DETAILED = "2m"
"""The dataset used for ingest and system calls."""
OPEN_OBJECTS = (10**4, 10**6, 10**8)
TIMEOUT = 7200.0

MATCHED: dict[str, Json] = {"shard_bytes": 16 * MiB, "shuffle_bytes": 512 * MiB}
"""WebDataset's settings to mix about as well as blobhoard and MDS do."""
ENTRIES: dict[str, list[list[dict[str, Json]]]] = {
    "blobhoard": [[{}, {"shuffle": "exact"}]],
    "mds": [[{}, {"shuffle": "exact"}]],
    "webdataset": [[{}], [MATCHED]],
}
"""
What is compared of a system, if not only its defaults: lists of settings that share a store. The
search keeps them. All but streams is measured with the defaults only.
"""
BUFFER_LIMIT = 40 * GiB
"""Shuffle buffers of all workers together; more would not fit into 64 GB with everything else."""

DISTURBED = 1.25
"""A measurement is made again if the storage was slower than usual by this factor around it."""
REFERENCES = 10
"""Reference reads after which it is known what is usual."""


@dataclasses.dataclass(frozen=True)
class Case:
    """
    One thing to measure.

    Attributes:
        suite: The suite it belongs to.
        system: The system's name.
        dataset: The dataset's name.
        scale: The fraction of the dataset used.
        settings: Fields of the system that differ from its defaults.
        parameters: The suite's parameters for this case (workers, repetition, ...).
    """

    suite: str
    system: str
    dataset: str
    scale: float
    settings: dict[str, Json]
    parameters: dict[str, Json]

    @property
    def id(self) -> str:
        return json.dumps(dataclasses.asdict(self), sort_keys=True)

    def make_system(self) -> System:
        return SYSTEMS[self.system](**self.settings)

    def store_path(self, root: Path) -> Path:
        """
        Where the system's copy of the dataset is. Settings that only affect reading share one.
        """
        system = self.make_system()
        stored = {name: getattr(system, name) for name in system.stored}
        variant = hashlib.sha256(json.dumps(stored, sort_keys=True).encode()).hexdigest()
        name = f"{self.dataset}-{self.scale:g}-{self.system}-{variant[:8]}"
        return root / "stores" / name


def shard_size(source: Source) -> int:
    """
    2 GiB, or less for scaled-down datasets, which would otherwise be a shard or two.
    """
    return min(2 * GiB, max(MiB, source.total_bytes // 24))


################################################################################
# Suites: each runs in a fresh process and returns the numbers to record
################################################################################


def run_ingest(case: Case, root: Path) -> dict[str, Json]:
    """
    Store the dataset. A timed store is deleted again, unless `keep` is set.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    keep = bool(case.parameters.get("keep", False))
    final = case.store_path(root)
    path = final.with_name(f"{final.name}-unfinished")
    remove_store(path, root)
    if not keep:
        source.warm()
    measure.flush(root)
    workers = cast(int, case.parameters["workers"])
    with Cost() as cost:
        case.make_system().ingest(source, path, workers=workers, shard_size=shard_size(source))
        measure.flush(root)
    result = cost.result | measure.disk_usage(path)
    if keep:
        path.rename(final)  # only now, so that an interrupted run leaves no partial store behind
    else:
        remove_store(path, root)
    return result | {
        "objects": len(source),
        "payload_bytes": source.total_bytes,
        "mib_per_second": source.total_bytes / cost.seconds / MiB,
    }


def _identify(name: Name, data: Data) -> tuple[Name, int]:
    return name, len(data)


def _stream(
    case: Case, stored: Stored, positions: np.ndarray | None, *, total: int, limit: float
) -> tuple[Curve, list[Name]]:
    """
    One stream, until END of `total` bytes have arrived or `limit` seconds have passed: when how
    many bytes had arrived, and the objects in the order of their arrival.
    """
    workers = cast(int, case.parameters["workers"])
    seed = cast(int, case.parameters["repetition"])
    loader = case.make_system().load(
        stored, _identify, seed=seed, workers=workers, positions=positions
    )
    curve: Curve = []
    names: list[Name] = []
    delivered = 0
    start = time.perf_counter()
    batches = iter(loader)
    for batch in batches:
        now = time.perf_counter() - start
        delivered += sum(size for _, size in batch)
        names += [name for name, _ in batch]
        done = now >= limit or delivered >= END * total
        if done or not curve or now >= curve[-1][0] + CURVE_SECONDS:
            curve.append((round(now, 4), delivered))
        if done:
            break
    del batches, loader  # stops the workers
    gc.collect()
    return curve, names


def run_stream(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    stored = Stored(case.store_path(root), len(source), source.total_bytes)
    metadata_dropped = measure.drop_cache(stored.path)
    with Cost() as cost:
        curve, names = _stream(case, stored, None, total=source.total_bytes, limit=STREAM_SECONDS)
    return cost.result | {
        "curves": cast(Any, [curve]),
        "mixing": mixing(names, source),
        "metadata_dropped": metadata_dropped,
    }


def mixing(names: list[Name], source: Source) -> float:
    """
    How well a stream mixes objects that were next to each other in the source: 1 if as well as a
    random order, near 0 if neighbours arrive together.

    The source is cut into 256 stretches of equal size. Counted is from how many of them 32 objects
    in a row come, relative to the same number for a random order.
    """
    ends = np.cumsum(source.objects["size"])
    stretch = (ends - 1) * 256 // source.total_bytes
    if names and isinstance(names[0], bytes):
        position_of = {digest: i for i, digest in enumerate(source.digests())}
        positions = np.array([position_of[cast(bytes, name)] for name in names])
    else:
        positions = np.array(names, dtype=np.int64)

    def distinct(order: np.ndarray) -> float:
        rows = stretch[order[: len(order) // MAX_BATCH * MAX_BATCH]].reshape(-1, MAX_BATCH)
        # Spread over the stream, since a shuffle buffer mixes less while it fills.
        chosen = np.linspace(0, len(rows) - 1, min(len(rows), 5000)).astype(int)
        return float(np.mean([len(set(row.tolist())) for row in rows[chosen]]))

    if len(positions) < MAX_BATCH:
        return 1.0
    ideal = np.random.default_rng(0).permutation(len(source))
    return distinct(positions) / distinct(ideal)


def run_subset(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    stored = Stored(case.store_path(root), len(source), source.total_bytes)
    metadata_dropped = measure.drop_cache(stored.path)
    seed = cast(int, case.parameters["repetition"])
    order = np.random.default_rng(seed).permutation(len(source))
    curves: list[Curve] = []
    left, measured = STREAM_SECONDS, 0.0
    with Cost() as cost:
        for part in np.array_split(order, SUBSETS):
            total = int(source.objects["size"][part].sum())
            curve, _ = _stream(case, stored, np.sort(part), total=total, limit=left)
            curves.append(curve)
            left -= curve[-1][0]
            measured += max(0.0, curve[-1][0] - 2)
            if left <= 0 or measured >= SUBSET_SECONDS:
                break
    return cost.result | {
        "curves": cast(Any, curves),
        "metadata_dropped": metadata_dropped,
    }


def run_random(case: Case, root: Path) -> dict[str, Json]:
    """
    `readers` processes read random objects; each opens the store before the clock starts.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    path = case.store_path(root)
    metadata_dropped = measure.drop_cache(path)
    work = random_work(case.dataset, source.objects["size"], case.parameters)
    readers = len(work)
    context = multiprocessing.get_context("fork")
    barrier = context.Barrier(readers)
    results = [context.SimpleQueue() for _ in work]
    jobs = [
        context.Process(target=_read_randomly, args=(case, path, mine, barrier, result))
        for mine, result in zip(work, results, strict=True)
    ]
    for job in jobs:
        job.start()
    # Asked for one after another, but a reader that died would never answer.
    answers = []
    for job, result in zip(jobs, results, strict=True):
        while result.empty():
            if job.exitcode not in (None, 0):
                raise RuntimeError("A reader process failed.")
            time.sleep(0.01)
        answers.append(result.get())
    for job in jobs:
        job.join()
    return {
        "metadata_dropped": metadata_dropped,
        "latencies_ms": [[round(s * 1000, 4) for s in latencies] for latencies in answers],
    }


def _read_randomly(
    case: Case,
    path: Path,
    work: list[tuple[int, int]],
    barrier: Barrier,
    results: multiprocessing.SimpleQueue[list[float]],
) -> None:
    system = case.make_system()
    what, readers = cast(str, case.parameters["what"]), cast(int, case.parameters["readers"])
    opener = system.opener(path)
    enough = -(-READ_COUNT // readers)
    if what in ("whole", "range"):
        reader = opener()
        if what == "range":
            jobs = [partial(reader.read, key_of(p), o, RANGE_SIZE) for p, o in work]
        else:
            jobs = [partial(reader.get, key_of(p)) for p, _ in work]
    else:
        method = cast(Any, case.parameters["method"])
        read = blobhoard.open(path).get_many if method == "own" else many(opener, method, 8)
        keys = [key_of(p) for p, _ in work]
        batches = [keys[i : i + MAX_BATCH] for i in range(0, len(keys), MAX_BATCH)]

        def read_all(batch: list[str]) -> None:
            for _ in read(batch):
                pass

        jobs = [partial(read_all, batch) for batch in batches]
        enough = -(-enough // MAX_BATCH)
    if case.parameters["cache"] == "warm":
        for job in jobs:
            job()
    barrier.wait()
    latencies = []
    begin = time.perf_counter()
    for job in jobs:
        start = time.perf_counter()
        job()
        end = time.perf_counter()
        latencies.append(end - start)
        spent = end - begin
        if spent > READ_LIMIT or (spent > READ_SECONDS and len(latencies) >= enough):
            break
    results.put(latencies)


def run_index(case: Case, root: Path) -> dict[str, Json]:
    path = case.store_path(root)
    measure.drop_cache(path)
    with Cost() as cost:
        index_tar_shards(path)
    return cost.result


def run_delete(case: Case, root: Path) -> dict[str, Json]:
    path = case.store_path(root)
    found = measure.disk_usage(path)
    start = time.perf_counter()
    remove_store(path, root)
    measure.flush(root)
    return found | {"seconds": time.perf_counter() - start}


def run_storage(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    measure.drop_cache(source.payload)
    size = source.payload.stat().st_size
    deadline = time.perf_counter() + READ_SECONDS
    first = cast(int, case.parameters["repetition"]) * size // REPETITIONS
    seconds, done = read_blocks(source.payload, first, size, threads=32, deadline=deadline)
    return {"seconds": seconds, "mib_per_second": done / seconds / MiB}


def read_blocks(
    path: Path, first: int, count: int, *, threads: int, deadline: float
) -> tuple[float, int]:
    """
    Read `count` bytes from `first` on, or from the start again after the end of the file, in blocks
    of 8 MiB. Returns the seconds and the bytes read before the deadline.
    """
    block = 8 * MiB
    fd = os.open(path, os.O_RDONLY)
    blocks = max(1, os.fstat(fd).st_size // block)

    def read(thread: int) -> int:
        buffer = bytearray(block)
        done = 0
        for i in range(thread, max(1, count // block), threads):
            if time.perf_counter() > deadline:
                break
            done += os.preadv(fd, [buffer], (first // block + i) % blocks * block)
        return done

    try:
        start = time.perf_counter()
        with ThreadPoolExecutor(threads) as pool:
            done = sum(pool.map(read, range(threads)))
        return time.perf_counter() - start, done
    finally:
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        os.close(fd)


def run_calls(case: Case, root: Path) -> dict[str, Json]:
    """
    The work whose system calls `count_calls` counts. Imports and set-up are the same for any
    number of objects, so a run that reads none shows what to subtract.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    order = np.random.default_rng(0).permutation(len(source)).tolist()
    count = cast(int, case.parameters["objects"])
    if count:
        reader = case.make_system().opener(case.store_path(root))()
        for position in order[:count]:
            reader.get(key_of(position))
        reader.close()
    return {"objects": min(count, len(source))}


def run_open(case: Case, root: Path) -> dict[str, Json]:
    objects = cast(int, case.parameters["objects"])
    path = root / "stores" / f"synthetic-{objects}"
    if not path.exists():
        unfinished = path.with_name(f"{path.name}-unfinished")
        remove_store(unfinished, root)
        unfinished.parent.mkdir(exist_ok=True)
        synthetic_store.make(unfinished, objects)
        measure.flush(root)
        unfinished.rename(path)
    metadata_dropped = False
    if case.parameters["cache"] == "cold":
        metadata_dropped = measure.drop_cache(path)
    else:
        synthetic_store.read_one(path, objects, seed=cast(int, case.parameters["repetition"]))
    with Cost() as cost:
        synthetic_store.read_one(path, objects, seed=cast(int, case.parameters["repetition"]))
    return {"seconds": cost.seconds, "metadata_dropped": metadata_dropped}


SUITES = {
    "search": run_stream,
    "stream": run_stream,
    "subset": run_subset,
    "random": run_random,
    "calls": run_calls,
    "ingest": run_ingest,
    "index": run_index,
    "delete": run_delete,
    "storage": run_storage,
    "open": run_open,
}

################################################################################
# Which cases to measure
################################################################################


def variants_of(system: str, workers: int) -> list[tuple[int, dict[str, Json]]]:
    """
    (workers, settings) to try once the best number of workers with default settings is known. More
    threads can make up for fewer workers.
    """
    half = max(1, workers // 2)
    if system == "blobhoard":
        return [
            (workers, {"read_size": 128 << 10}),
            (workers, {"prefetch_threads": 2}),
            (workers, {"prefetch_threads": 8}),
            (workers, {"read_size": 128 << 10, "prefetch_threads": 8}),
            (half, {"prefetch_threads": 8}),
            (half, {"read_size": 128 << 10, "prefetch_threads": 8}),
        ]
    if system == "webdataset":
        # A larger buffer shuffles better, so it is allowed if it is faster.
        return [
            (workers, {"prefetch_factor": 4}),
            (workers, {"shuffle_bytes": GiB}),
            (half, {"shuffle_bytes": GiB}),
        ]
    if system in ("mds", "hdf5"):
        return [(workers, {"prefetch_factor": 4}), (workers, {"prefetch_factor": 8})]
    found: list[tuple[int, dict[str, Json]]] = [
        (workers, {"prefetch_factor": 4}),
        (workers, {"batch": "threads"}),
        (half, {"batch": "threads"}),
        (half, {"batch": "threads", "threads": 16}),
    ]
    if system == "files":
        found += [(workers, {"batch": "hints"}), (half, {"batch": "hints", "prefetch_factor": 4})]
    return found


def random_parameters(system: str, dataset: str) -> list[dict[str, Json]]:
    """
    The kinds of random reads to measure for a system.
    """
    methods = {
        "blobhoard": ["own"],
        "files": ["hints", "threads"],
        "hdf5": ["loop"],
        "webdataset": ["loop"],
    }.get(system, ["threads"])
    found: list[dict[str, Json]] = []
    for what, cache, readers in random_kinds(dataset):
        kind: dict[str, Json] = {"what": what, "cache": cache, "readers": readers}
        if what in BATCHES:  # a system's second method gets objects of its own
            number = BATCHES.index(what)
            if number >= len(methods):
                continue
            kind["method"] = methods[number]
        found.append(kind)
    return found


def search(
    runner: Runner, system: str, dataset: str, scale: float, entry: dict[str, Json]
) -> list[tuple[int, dict[str, Json]]]:
    """
    The numbers of workers and settings tried for streams, the fastest first.
    """
    tried: list[tuple[int, dict[str, Json], Json]] = []

    def attempt(workers: int, settings: dict[str, Json]) -> None:
        if workers * cast(int, (entry | settings).get("shuffle_bytes", 0)) > BUFFER_LIMIT:
            return
        parameters: dict[str, Json] = {"workers": workers, "repetition": SEARCH_SEED}
        result = runner.measure(
            Case("search", system, dataset, scale, entry | settings, parameters)
        )
        if "error" not in result:  # such as too little memory
            tried.append((workers, entry | settings, result["curves"]))

    def ranking() -> list[tuple[int, dict[str, Json]]]:
        if not tried:
            raise RuntimeError(f"No stream of {dataset} in {system} succeeded.")
        speeds = speeds_of([cast(Any, curves) for _, _, curves in tried])
        order = sorted(range(len(tried)), key=speeds.__getitem__, reverse=True)
        return [tried[i][:2] for i in order]

    for workers in WORKERS:
        attempt(workers, {})
    if ranking()[0][0] == WORKERS[-1]:
        attempt(2 * WORKERS[-1], {})
    for workers, settings in variants_of(system, ranking()[0][0]):
        if not entry.keys() & settings.keys():
            attempt(workers, settings)
    return ranking()


################################################################################
# Running cases
################################################################################


def remove_store(path: Path, root: Path) -> None:
    if path.parent != root / "stores":
        raise ValueError(f"{path} is not a store of this benchmark.")
    if path.is_dir():
        shutil.rmtree(path)
    path.unlink(missing_ok=True)


class Reference:
    """
    A read that is always the same, to notice when the storage is slower than usual: 8 GiB with 16
    threads, then 50 pieces of 4 KiB. Its file has 8 such parts, used in turn.
    """

    PARTS = 8

    def __init__(self, root: Path, scale: float) -> None:
        self._part = max(16, round(1024 * min(1.0, scale))) * 8 * MiB
        self._path = root / f"reference-{self._part * self.PARTS}"
        self._turn = 0
        if not self._path.exists():
            unfinished = self._path.with_suffix(".unfinished")
            block = os.urandom(8 * MiB)
            with unfinished.open("wb", buffering=0) as f:
                for i in range(self._part * self.PARTS // len(block)):
                    f.write(i.to_bytes(8, "little") + block[8:])
                os.fsync(f.fileno())
            unfinished.rename(self._path)

    def measure(self) -> tuple[float, float]:
        """
        (MiB/s, median ms of a small read).
        """
        self._turn = (self._turn + 1) % self.PARTS
        measure.drop_cache(self._path, metadata=False)
        start = self._turn * self._part
        seconds, done = read_blocks(
            self._path, start, self._part, threads=16, deadline=time.perf_counter() + READ_LIMIT
        )
        fd = os.open(self._path, os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_RANDOM)
            far = (self._turn + self.PARTS // 2) % self.PARTS * self._part
            latencies = []
            for _ in range(50):
                offset = far + random.randrange(self._part // 65536) * 65536
                begin = time.perf_counter()
                os.pread(fd, 4096, offset)
                latencies.append((time.perf_counter() - begin) * 1000)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)
        return done / seconds / MiB, statistics.median(latencies)


class Runner:
    """
    Measures cases and writes the results file. Knows what an earlier, interrupted run measured.
    """

    def __init__(self, out: Path, root: Path, scale: float, mds_python: str) -> None:
        self._root = root
        self._mds_python = mds_python
        self._reference = Reference(root, scale)
        self._references: list[tuple[float, float]] = []
        self._latest: tuple[float, tuple[float, float]] | None = None
        self._done: dict[str, dict[str, Json]] = {}
        out.parent.mkdir(parents=True, exist_ok=True)
        if out.exists():
            for text in out.read_text().splitlines():
                line = json.loads(text)
                if "environment" in line:
                    continue
                self._references += [(speed, latency) for speed, latency in line["reference"]]
                if "error" not in line["result"]:
                    self._done[line["id"]] = line["result"]
        self._file = out.open("a")
        environment = measure.environment(root)
        packages = cast(dict[str, Json], environment["packages"])
        packages["mosaicml-streaming"] = self._mds_version()
        self._write({"environment": cast(Json, environment)})

    def _mds_version(self) -> str:
        code = "import importlib.metadata as m; print(m.version('mosaicml-streaming'))"
        done = subprocess.run(
            [self._mds_python, "-c", code], capture_output=True, text=True, check=False
        )
        return done.stdout.strip()

    def _write(self, line: dict[str, Json]) -> None:
        self._file.write(json.dumps(line) + "\n")
        self._file.flush()

    def is_done(self, case: Case) -> bool:
        return case.id in self._done

    def measure(self, case: Case) -> dict[str, Json]:
        """
        The result of `case`, measured now unless it is known already.
        """
        if case.id in self._done:
            return self._done[case.id]
        if case.suite not in ("ingest", "open", "storage", "delete"):
            self._ensure_store(case)
        result, disturbed = self._measure_once(case)
        # What was deleted cannot be deleted again, and calls are counted, not timed.
        if disturbed and case.suite not in ("delete", "calls"):
            result, _ = self._measure_once(case)
        if "error" not in result:
            self._done[case.id] = result
        return result

    def _measure_once(self, case: Case) -> tuple[dict[str, Json], bool]:
        now = time.monotonic()
        if self._latest is None or now - self._latest[0] > READ_SECONDS:
            self._latest = now, self._reference.measure()
            self._references.append(self._latest[1])
        before = self._latest[1]
        result = self._run(case)
        after = self._reference.measure()
        self._latest = time.monotonic(), after
        self._references.append(after)
        disturbed = any(map(self._is_slow, (before, after)))
        line = dataclasses.asdict(case) | {"id": case.id, "result": result}
        line["all_settings"] = cast(Json, dataclasses.asdict(cast(Any, case.make_system())))
        line["reference"] = cast(Any, [before, after])
        line["disturbed"] = disturbed
        self._write(line)
        print(_summary(case, result) + (" DISTURBED" if disturbed else ""), flush=True)
        return result, disturbed

    def _is_slow(self, reference: tuple[float, float]) -> bool:
        if len(self._references) < REFERENCES:
            return False
        speed, latency = map(statistics.median, zip(*self._references, strict=True))
        return reference[0] < speed / DISTURBED or reference[1] > latency * DISTURBED

    def _ensure_store(self, case: Case) -> None:
        if case.store_path(self._root).exists():
            return
        workers = 8 if case.make_system().parallel_ingest else 1
        parameters: dict[str, Json] = {"workers": workers, "keep": True}
        made = self._run(dataclasses.replace(case, suite="ingest", parameters=parameters))
        if "error" in made:
            raise RuntimeError(f"Could not store {case.dataset} in {case.system}: {made['error']}")
        print(_summary(dataclasses.replace(case, suite="store", parameters={}), made), flush=True)
        default = dataclasses.replace(case, settings={})
        if case.system == "webdataset" and case.store_path(self._root) == default.store_path(
            self._root
        ):  # only random reads need it
            index = Case("index", case.system, case.dataset, case.scale, {}, {})
            self._done.pop(index.id, None)  # a new store needs it again
            self.measure(index)

    def _run(self, case: Case) -> dict[str, Json]:
        """
        Measure `case` in a fresh process.
        """
        load = os.getloadavg()[0]
        result = self._count_calls(case) if case.suite == "calls" else self._run_process(case, [])
        return {"load_before": load} | result

    def _run_process(self, case: Case, prefix: list[str]) -> dict[str, Json]:
        python = self._mds_python if case.system == "mds" else sys.executable
        command = [*prefix, python, __file__, "--root", str(self._root), "--case", case.id]
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, text=True, start_new_session=True
        )
        try:
            output, _ = process.communicate(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            return {"error": f"not finished after {TIMEOUT:.0f} s"}
        finally:
            # Also what a process that was killed for lack of memory left running.
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()
        if process.returncode != 0:
            return {"error": f"exit code {process.returncode}"}
        return cast(dict[str, Json], json.loads(output.splitlines()[-1]))

    def _count_calls(self, case: Case) -> dict[str, Json]:
        if shutil.which("strace") is None:
            return {"error": "strace is not installed"}
        counts = []
        objects: Json = 0
        for count in (0, case.parameters["objects"]):
            variant = dataclasses.replace(case, parameters={**case.parameters, "objects": count})
            with tempfile.NamedTemporaryFile("r") as table:
                prefix = ["strace", "-f", "-c", "-U", "name,calls", "-o", table.name]
                result = self._run_process(variant, prefix)
                if "error" in result:
                    return result
                objects = result["objects"]
                rows = [line.split() for line in table.read().splitlines()]
            counts.append({r[0]: int(r[1]) for r in rows if len(r) == 2 and r[1].isdigit()})
        before, after = counts
        calls = {k: n - before.get(k, 0) for k, n in after.items() if k != "total"}
        return {"objects": objects, "calls": {k: n for k, n in calls.items() if n > 0}}


def numbered(case: Case, count: int) -> list[Case]:
    return [
        dataclasses.replace(case, parameters=case.parameters | {"repetition": i})
        for i in range(count)
    ]


def measure_dataset(runner: Runner, args: argparse.Namespace, dataset: str, root: Path) -> None:
    """
    All measurements on one dataset. At most two copies of it exist at a time: the source and one
    system's store.
    """
    if "storage" in args.suite:
        for case in numbered(
            Case("storage", "files", dataset, args.scale, {}, {}), args.repetitions
        ):
            runner.measure(case)
    if "ingest" in args.suite and dataset == DETAILED:
        scale = args.scale * INGEST_SCALE
        for system in args.system:
            for workers in (1, 8) if SYSTEMS[system].parallel_ingest else (1,):
                case = Case("ingest", system, dataset, scale, {}, {"workers": workers})
                for repetition in numbered(case, min(args.repetitions, INGEST_REPETITIONS)):
                    runner.measure(repetition)
        shutil.rmtree(root / "sources" / f"{dataset}-{scale:g}", ignore_errors=True)
    for system in args.system:
        for entries in ENTRIES.get(system, [[{}]]):
            measure_store(runner, args, system, dataset, entries)
            delete = Case("delete", system, dataset, args.scale, entries[0], {})
            if delete.store_path(root).exists():
                runner.measure(delete)
    for source in (root / "sources").glob(f"{dataset}-*"):
        shutil.rmtree(source)


def measure_store(
    runner: Runner,
    args: argparse.Namespace,
    system: str,
    dataset: str,
    entries: list[dict[str, Json]],
) -> None:
    """
    All measurements with one store of a system, after the search for the best settings.
    """
    suites = {"stream", "subset"} & set(args.suite)

    def streams(entry: dict[str, Json], setting: tuple[int, dict[str, Json]]) -> list[Case]:
        workers, settings = setting
        cases: list[Case] = []
        for suite in sorted(suites if not entry else suites - {"subset"}):
            case = Case(suite, system, dataset, args.scale, settings, {"workers": workers})
            cases += numbered(case, args.repetitions)
        return cases

    def failed(cases: list[Case]) -> set[str]:
        # In random order, so that a busy period does not hit one kind of measurement only.
        shuffled = random.sample(cases, len(cases))
        return {case.id for case in shuffled if "error" in runner.measure(case)}

    rankings = []
    if "search" in args.suite or suites:
        rankings = [(e, search(runner, system, dataset, args.scale, e)) for e in entries]
    cases = other_cases(args, system, dataset) if {} in entries else []
    for entry, ranking in rankings:
        cases += streams(entry, ranking[0])
    failures = failed(cases)
    for entry, ranking in rankings:
        # One run in the search does not show that settings always work: they may just fit into
        # memory. Results of several settings are not mixed, so all streams are made again.
        for setting, following in itertools.pairwise(ranking):
            if not failures.intersection(case.id for case in streams(entry, setting)):
                break
            print(f"Streams of {dataset} in {system} failed with {setting}.", flush=True)
            failures |= failed(streams(entry, following))


def other_cases(args: argparse.Namespace, system: str, dataset: str) -> list[Case]:
    """
    What to measure with one store of a system besides streams.
    """
    cases: list[Case] = []
    if "random" in args.suite:
        for parameters in random_parameters(system, dataset):
            case = Case("random", system, dataset, args.scale, {}, parameters)
            cases += numbered(case, args.repetitions)
    if "calls" in args.suite and dataset == DETAILED:
        cases.append(Case("calls", system, dataset, args.scale, {}, {"objects": CALLS}))
    return cases


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--root", type=Path, required=True, help="holds the data; must exist")
    parser.add_argument("--suite", nargs="+", choices=SUITES, default=list(SUITES))
    parser.add_argument("--system", nargs="+", choices=SYSTEMS, default=list(SYSTEMS))
    parser.add_argument("--dataset", nargs="+", choices=DATASETS, default=list(DATASETS))
    parser.add_argument("--scale", type=float, default=1.0, help="fraction of the objects")
    parser.add_argument("--repetitions", type=int, default=REPETITIONS, help=f"1 to {REPETITIONS}")
    parser.add_argument(
        "--mds-python", default=sys.executable, help="the Python of the environment with MDS"
    )
    parser.add_argument("--out", type=Path, help="default: <root>/results/<time>.jsonl")
    parser.add_argument("--case", help=argparse.SUPPRESS)
    args = parser.parse_args()
    root = cast(Path, args.root).resolve(strict=True)
    if args.case:
        case = Case(**json.loads(args.case))
        if case.system == "mds":
            importlib.import_module("streaming")  # takes seconds, which no measurement should count
        print(json.dumps(SUITES[case.suite](case, root)))
        return

    out = args.out or root / "results" / time.strftime("%Y%m%d-%H%M%S.jsonl")
    runner = Runner(out, root, args.scale, args.mds_python)
    for dataset in args.dataset:
        measure_dataset(runner, args, dataset, root)
    if "open" in args.suite and "blobhoard" in args.system:
        for count in (max(1000, round(n * args.scale)) for n in OPEN_OBJECTS):
            for cache in ("cold", "warm"):
                for i in range(args.repetitions):
                    parameters: dict[str, Json] = {
                        "objects": count,
                        "cache": cache,
                        "repetition": i,
                    }
                    runner.measure(Case("open", "blobhoard", "synthetic", 1, {}, parameters))
            remove_store(root / "stores" / f"synthetic-{count}", root)


def _summary(case: Case, result: dict[str, Json]) -> str:
    """
    One line for the terminal.
    """
    shown = {k: v for k, v in result.items() if isinstance(v, (int, float, str)) and v is not False}
    if "curves" in result:
        curves = cast(Any, result["curves"])
        speed = subset_speed(curves) if case.suite == "subset" else speeds_of([curves])[0]
        shown = {"MiB/s": speed} | shown
    if "latencies_ms" in result:
        latencies = [x for reader in cast(Any, result["latencies_ms"]) for x in reader]
        shown = {"reads": len(latencies), "median_ms": statistics.median(latencies)} | shown
    numbers = " ".join(f"{k}={_short(v)}" for k, v in shown.items() if k != "load_before")
    options = " ".join(f"{k}={v}" for k, v in (case.settings | case.parameters).items())
    clock = time.strftime("%H:%M:%S")
    return f"{clock} {case.suite:7} {case.dataset:5} {case.system:10} {options}: {numbers}"


def _short(value: Json) -> str:
    if isinstance(value, float):
        return f"{value:.4g}"
    if isinstance(value, int) and value > MiB:
        return f"{value / MiB:.0f}M"
    return str(value)


if __name__ == "__main__":
    main()
