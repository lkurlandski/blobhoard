"""
Run benchmarks: `python benchmarks/run.py --root <directory on the disk to measure> ...`.

A run is a list of cases (suite, system, dataset, parameters). Each repetition visits all cases
in a new random order, so that a busy period of a shared machine does not hit one system only,
and every measurement happens in a fresh process. Results are appended to a JSON-lines file: one
line that describes the machine, then one line per measurement.

Suites:
    ingest   Store a dataset: time, CPU, memory, files and space. Ends with a flush to disk.
    random   Whole objects and 4 KiB ranges at random: latency and throughput, cold and warm,
             with 1, 8 and 64 reader processes.
    stream   One pass over the dataset, in order and shuffled: in one process and through a
             data loader with 8 workers. Cold.
    startup  From opening the store to the first object.
    mixing   How well a shuffled pass mixes data that was ingested sorted by label.
    parts    What the steps of an ingest cost on their own: hashing, checksums, plain writing.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import dataclasses
import hashlib
import json
import multiprocessing
import os
import random
import shutil
import subprocess
import sys
import time
import zlib
from collections.abc import Callable
from collections.abc import Iterable
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Any
from typing import cast

import numpy as np

import measure
from data import DATASETS
from data import Source
from data import key_of
from data import prepare
from measure import Cost
from measure import Json
from systems import SYSTEMS
from systems import GiB
from systems import MiB
from systems import Stored
from systems import System

RANGE_SIZE = 4096
LABELS = 100
MIXING_BATCH = 256
PROGRESS_STEPS = 20


@dataclasses.dataclass(frozen=True)
class Case:
    """
    One thing to measure. `settings` are fields of the system that differ from its defaults.
    """

    suite: str
    system: str
    dataset: str
    scale: float
    settings: dict[str, Json]
    parameters: dict[str, Json]

    def make_system(self) -> System:
        return SYSTEMS[self.system](**self.settings)

    def store_path(self, root: Path) -> Path:
        """
        Where the system's copy of the dataset is kept between suites.
        """
        variant = hashlib.sha256(json.dumps(self.settings, sort_keys=True).encode()).hexdigest()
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
    Store the dataset. A timed store is deleted again: the suites that read use one that is
    always made the same way (`_ensure_store`), not whatever the last timed ingest left.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    keep = bool(case.parameters.get("keep", False))
    path = case.store_path(root)
    if not keep:
        path = path.with_name(f"{path.name}-timed")
    remove_store(path, root)
    source.warm()
    measure.flush(root)
    workers = cast(int, case.parameters["workers"])
    with Cost() as cost:
        case.make_system().ingest(source, path, workers=workers, shard_size=shard_size(source))
        measure.flush(root)
    result = cost.result | measure.disk_usage(path) | _rates(cost, source)
    if not keep:
        remove_store(path, root)
    return result


def _rates(cost: Cost, source: Source) -> dict[str, Json]:
    return {
        "objects": len(source),
        "payload_bytes": source.total_bytes,
        "mib_per_second": source.total_bytes / cost.seconds / MiB,
        "objects_per_second": len(source) / cost.seconds,
    }


def run_random(case: Case, root: Path) -> dict[str, Json]:
    """
    `readers` processes read distinct random objects; each opens the store before the clock starts.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    readers = cast(int, case.parameters["readers"])
    path = case.store_path(root)
    metadata_dropped = case.parameters["cache"] == "cold" and measure.drop_cache(path)
    rng = np.random.default_rng(cast(int, case.parameters["repetition"]))
    operations = min(1000, len(source) // readers)
    chosen = rng.permutation(len(source))[: operations * readers].reshape(readers, operations)
    context = multiprocessing.get_context("fork")
    barrier = context.Barrier(readers + 1)
    results = context.SimpleQueue()
    ranges = case.parameters["what"] == "range"
    sizes = source.objects["size"]
    jobs = []
    for mine in chosen:
        offsets = rng.integers(0, np.maximum(1, sizes[mine] - RANGE_SIZE), endpoint=False)
        work = [(key_of(p), o) for p, o in zip(mine.tolist(), offsets.tolist(), strict=True)]
        jobs.append(
            context.Process(target=_read_randomly, args=(case, path, work, barrier, results))
        )
    for job in jobs:
        job.start()
    barrier.wait()
    start = time.perf_counter()
    answers = [results.get() for _ in jobs]
    seconds = time.perf_counter() - start
    for job in jobs:
        job.join()
    if any(job.exitcode != 0 for job in jobs):
        raise RuntimeError("A reader process failed.")
    latencies = np.concatenate([mine for mine, _ in answers])
    size = RANGE_SIZE * chosen.size if ranges else int(sizes[chosen].sum())
    return {
        "metadata_dropped": metadata_dropped,
        "operations": chosen.size,
        "seconds": seconds,
        "mib_per_second": size / seconds / MiB,
        "operations_per_second": chosen.size / seconds,
        "requested_bytes": size,
        "disk_read_bytes": sum(read for _, read in answers),
        "latency_ms": {
            f"p{p}": float(np.percentile(latencies, p)) * 1000 for p in (10, 50, 90, 99)
        },
    }


def _read_randomly(
    case: Case,
    path: Path,
    work: list[tuple[str, int]],
    barrier: Barrier,
    results: multiprocessing.SimpleQueue[tuple[list[float], int]],
) -> None:
    reader = case.make_system().reader(path)

    def read(key: str, offset: int) -> None:
        if case.parameters["what"] == "range":
            reader.read(key, offset, RANGE_SIZE)
        else:
            reader.get(key)

    if case.parameters["cache"] == "warm":
        for key, offset in work:
            read(key, offset)
    read_before, _ = measure.disk_bytes()  # leaves out the pass that warms the cache
    barrier.wait()
    latencies = []
    for key, offset in work:
        start = time.perf_counter()
        read(key, offset)
        latencies.append(time.perf_counter() - start)
    results.put((latencies, measure.disk_bytes()[0] - read_before))
    reader.close()


def run_stream(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    stored = Stored(case.store_path(root), len(source), source.total_bytes)
    metadata_dropped = measure.drop_cache(stored.path)
    system = case.make_system()
    shuffle = case.parameters["order"] == "shuffled"
    seed = cast(int, case.parameters["repetition"])
    workers = cast(int, case.parameters["workers"])
    sizes: Iterable[list[int]]
    count = total = 0
    first = 0.0
    # Seconds until each step of the payload had arrived, for throughput without the start-up.
    progress: list[Json] = []
    with Cost() as cost:
        start = time.perf_counter()
        if workers == 0:
            sizes = ([len(d)] for d in system.iterate(stored, shuffle=shuffle, seed=seed))
        else:
            sizes = system.load(stored, len, shuffle=shuffle, seed=seed, workers=workers)
        for batch in sizes:
            if not count:
                first = time.perf_counter() - start
            count += len(batch)
            total += sum(batch)
            while len(progress) < total * PROGRESS_STEPS // source.total_bytes:
                progress.append(time.perf_counter() - start)
    if (count, total) != (len(source), source.total_bytes):
        raise RuntimeError(f"Read {count} objects, {total} bytes instead of the whole dataset.")
    result = cost.result | _rates(cost, source)
    return result | {
        "first_item_seconds": first,
        "progress_seconds": progress,
        "metadata_dropped": metadata_dropped,
    }


def run_startup(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    path = case.store_path(root)
    metadata_dropped = False
    if case.parameters["cache"] == "cold":
        metadata_dropped = measure.drop_cache(path)
    else:
        for file in measure.files_of(path):
            with file.open("rb") as f:
                while f.read(16 * MiB):
                    pass
    position = random.Random(cast(int, case.parameters["repetition"])).randrange(len(source))
    with Cost() as cost:
        reader = case.make_system().reader(path)
        opened = time.perf_counter()
        reader.get(key_of(position))
        first = time.perf_counter() - opened
    reader.close()
    return cost.result | {"first_read_seconds": first, "metadata_dropped": metadata_dropped}


def run_mixing(case: Case, root: Path) -> dict[str, Json]:
    """
    Distance between the label distribution of each batch and that of the dataset.

    The input arrives sorted by label, as data often does. With `input` "shuffled" it is put in
    random order before it is stored, which is what WebDataset's documentation asks for.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    labels = np.arange(len(source)) * LABELS // len(source)
    label_of = dict(zip(source.digests(), labels.tolist(), strict=True))
    given = source.shuffled(seed=0) if case.parameters["input"] == "shuffled" else source
    path = root / "stores" / f"{case.store_path(root).name}-{case.parameters['input']}"
    if not path.exists():
        case.make_system().ingest(given, path, workers=1, shard_size=shard_size(source))
    seed = cast(int, case.parameters["repetition"])
    stored = Stored(path, len(source), source.total_bytes)
    order = np.array(
        [
            label_of[hashlib.sha256(data).digest()]
            for data in case.make_system().iterate(stored, shuffle=True, seed=seed)
        ]
    )
    if len(order) != len(source):
        raise RuntimeError(f"Read {len(order)} of {len(source)} objects.")
    ideal = np.random.default_rng(seed).permutation(labels)
    return {
        "batch_distance": _label_distance(order),
        "ideal_batch_distance": _label_distance(ideal),
    }


def _label_distance(order: np.ndarray) -> list[Json]:
    """
    10th, 50th and 90th percentile over batches of the total variation distance to uniform labels.
    """
    batches = order[: len(order) // MIXING_BATCH * MIXING_BATCH].reshape(-1, MIXING_BATCH)
    counts = np.stack([np.bincount(b, minlength=LABELS) for b in batches])
    distance = np.abs(counts / MIXING_BATCH - 1 / LABELS).sum(axis=1) / 2
    return [float(np.percentile(distance, p)) for p in (10, 50, 90)]


def run_parts(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    source.warm()

    def write() -> None:
        path = root / "stores" / "plain-write"
        path.parent.mkdir(exist_ok=True)
        with path.open("wb", buffering=0) as f:
            for _, data in source.items():
                f.write(data)
            os.fsync(f.fileno())
        path.unlink()

    def over_objects(function: Callable[[memoryview], object]) -> Callable[[], None]:
        def run() -> None:
            for _, data in source.items():
                function(data)

        return run

    work = {"sha256": over_objects(hashlib.sha256), "crc32": over_objects(zlib.crc32)}
    work["write"] = write
    result: dict[str, Json] = {}
    for name, function in work.items():
        with Cost() as cost:
            function()
        result[name] = cost.seconds
    return result | {"payload_bytes": source.total_bytes}


SUITES = {
    "ingest": run_ingest,
    "random": run_random,
    "stream": run_stream,
    "startup": run_startup,
    "mixing": run_mixing,
    "parts": run_parts,
}


def parameters_of(suite: str, system: System) -> list[dict[str, Json]]:
    """
    The parameter combinations a suite measures for `system`.
    """
    caches = ("cold", "warm")
    if suite == "ingest":
        return [{"workers": w} for w in ((1, 8) if system.parallel_ingest else (1,))]
    if suite == "stream":
        return [{"order": o, "workers": w} for o in ("stored", "shuffled") for w in (0, 8)]
    if suite == "mixing":
        return [{"input": i} for i in ("sorted", "shuffled")]
    if suite == "parts":
        return [{}] if system.name == "blobhoard" else []
    if not system.random_access:
        return []
    if suite == "startup":
        return [{"cache": c} for c in caches]
    return [
        {"what": w, "cache": c, "readers": r}
        for w in ("whole", "range")
        for c in caches
        for r in (1, 8, 64)
    ]


################################################################################
# Running cases
################################################################################


def remove_store(path: Path, root: Path) -> None:
    if path.parent != root / "stores":
        raise ValueError(f"{path} is not a store of this benchmark.")
    if path.is_dir():
        shutil.rmtree(path)
    path.unlink(missing_ok=True)


def run_case(case: Case, root: Path) -> dict[str, Json]:
    """
    Measure `case` in a fresh process.
    """
    command = [sys.executable, __file__, "--root", str(root), "--case"]
    command.append(json.dumps(dataclasses.asdict(case)))
    load = os.getloadavg()[0]
    done = subprocess.run(command, stdout=subprocess.PIPE, text=True, check=False)
    result: dict[str, Json] = {"load_before": load}
    if done.returncode != 0:
        return result | {"error": f"exit code {done.returncode}"}
    return result | cast(dict[str, Json], json.loads(done.stdout.splitlines()[-1]))


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--root", type=Path, required=True, help="holds the data; must exist")
    parser.add_argument("--suite", nargs="+", choices=SUITES, default=["ingest"])
    parser.add_argument("--system", nargs="+", choices=SYSTEMS, default=list(SYSTEMS))
    parser.add_argument("--dataset", nargs="+", choices=DATASETS, default=["large"])
    parser.add_argument("--scale", type=float, default=1.0, help="fraction of the objects")
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument(
        "--set",
        action="append",
        default=[],
        metavar="SYSTEM.FIELD=VALUE[,VALUE...]",
        help="measure a system with other settings; several values are compared",
    )
    parser.add_argument("--only", action="append", default=[], metavar="PARAMETER=VALUE")
    parser.add_argument("--out", type=Path, help="default: <root>/results/<time>.jsonl")
    parser.add_argument("--keep", action="store_true", help="keep the stores afterwards")
    parser.add_argument("--case", help=argparse.SUPPRESS)
    args = parser.parse_args()
    root = cast(Path, args.root).resolve(strict=True)
    if args.case:
        case = Case(**json.loads(args.case))
        print(json.dumps(SUITES[case.suite](case, root)))
        return

    variants = _variants(args.system, args.set)
    out = args.out or root / "results" / time.strftime("%Y%m%d-%H%M%S.jsonl")
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("a") as log:

        def record(line: dict[str, Json]) -> None:
            log.write(json.dumps(line) + "\n")
            log.flush()

        record({"environment": cast(Json, measure.environment(root))})
        for dataset in args.dataset:
            prepare(dataset, root / "sources", scale=args.scale)
            cases = [
                Case(suite, name, dataset, args.scale, settings, parameters)
                for suite in args.suite
                for name, settings in variants
                for parameters in parameters_of(suite, SYSTEMS[name](**settings))
                if _selected(parameters, args.only)
            ]
            _run_dataset(cases, args.repetitions, root, record)
            if not args.keep:
                shutil.rmtree(root / "stores", ignore_errors=True)
    print(f"Results: {out}")


def _run_dataset(
    cases: list[Case], repetitions: int, root: Path, record: Callable[[dict[str, Json]], None]
) -> None:
    """
    All repetitions of `cases`, which share a dataset. Ingests come first, in their own rounds,
    so that their writes do not disturb the suites that read.
    """
    rounds = [
        [c for c in cases if c.suite == "ingest"],
        [c for c in cases if c.suite != "ingest"],
    ]
    for group in rounds:
        for repetition in range(repetitions if group else 0):
            for case in random.sample(group, len(group)):
                if case.suite in ("random", "stream", "startup"):
                    _ensure_store(case, root)
                numbered = dataclasses.replace(
                    case, parameters={**case.parameters, "repetition": repetition}
                )
                result = run_case(numbered, root)
                line = dataclasses.asdict(numbered) | {"result": result}
                line["settings"] = cast(Json, dataclasses.asdict(cast(Any, case.make_system())))
                record(line)
                print(_summary(numbered, result), flush=True)


def _ensure_store(case: Case, root: Path) -> None:
    if not case.store_path(root).exists():
        workers = 8 if case.make_system().parallel_ingest else 1
        parameters: dict[str, Json] = {"workers": workers, "keep": True}
        made = run_case(dataclasses.replace(case, suite="ingest", parameters=parameters), root)
        if "error" in made:
            raise RuntimeError(f"Could not store {case.dataset} in {case.system}: {made['error']}")


def _variants(systems: list[str], changes: list[str]) -> list[tuple[str, dict[str, Json]]]:
    """
    (system, settings) pairs: each system with its defaults, or with every combination of the
    values given for it.
    """
    variants: list[tuple[str, dict[str, Json]]] = []
    for name in systems:
        settings: list[dict[str, Json]] = [{}]
        for change in changes:
            target, values = change.split("=", 1)
            system, field = target.split(".")
            if system == name:
                settings = [s | {field: _literal(v)} for s in settings for v in values.split(",")]
        variants += [(name, s) for s in settings]
    return variants


def _literal(text: str) -> Json:
    with contextlib.suppress(ValueError, SyntaxError):
        return cast(Json, ast.literal_eval(text))
    return text


def _selected(parameters: dict[str, Json], only: list[str]) -> bool:
    for condition in only:
        name, values = condition.split("=", 1)
        if name in parameters and parameters[name] not in map(_literal, values.split(",")):
            return False
    return True


def _summary(case: Case, result: dict[str, Json]) -> str:
    """
    One line for the terminal.
    """
    hidden = (
        "metadata_dropped",
        "cpu_seconds",
        "load_before",
        "objects",
        "payload_bytes",
        "requested_bytes",
    )
    numbers = " ".join(f"{k}={_short(v)}" for k, v in result.items() if k not in hidden)
    options = " ".join(f"{k}={v}" for k, v in (case.settings | case.parameters).items())
    return f"{case.suite:8} {case.dataset:14} {case.system:10} {options}: {numbers}"


def _short(value: Json) -> str:
    if isinstance(value, float):
        return f"{value:.4g}"
    if isinstance(value, int) and value > MiB:
        return f"{value / MiB:.0f}M"
    if isinstance(value, dict):
        return "/".join(_short(v) for v in value.values())
    if isinstance(value, list):
        return "/".join(_short(v) for v in value)
    return str(value)


if __name__ == "__main__":
    main()
