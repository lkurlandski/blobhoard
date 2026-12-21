"""
The benchmark: `python benchmarks/run.py --root <directory on the disk to measure>`.

Without further options it measures everything. Datasets differ only in the size of their objects
(data.py). For each one, every system stores it and is then measured:

    stream   One shuffled pass through a data loader. All datasets with 8 workers; two of them also
             with 0, 16 and 32, and in stored order. Cold.
    random   Whole objects at random, and 4 KiB ranges of one dataset, with 1 and 8 reader
             processes, cold and warm.
    calls    System calls of 1,000 random reads, counted by `strace`; not timed.
    ingest   Storing a fifth of a dataset, with 1 and 8 workers. Ends with a flush to disk.
    open     From opening a blobhoard store to its first object, for growing numbers of objects.

The speed of a stream is what arrives after the first WARM_UP seconds, divided by the time that
took. It ends MEASURED seconds later, or when 90% of the dataset has arrived: at the very end, a
system that reads ahead only hands out what it already holds.

Every measurement is a fresh process. Results are appended to a JSON-lines file: a line that
describes the machine, then one per measurement. Started again with the same --out, a run continues
where it stopped.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import dataclasses
import gc
import hashlib
import json
import multiprocessing
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from collections.abc import Iterable
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Any
from typing import cast

import numpy as np

import measure
import synthetic_store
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

WARM_UP = 10.0
"""
Seconds. On a workstation with a local SSD, every system reached its full speed within 4 s with 32
workers; the rest is margin. Other storage may need another value (`--warm-up`).
"""
MEASURED = 30.0
END = 0.9
"""Share of the dataset after which a stream is no longer measured."""

REPETITIONS = 5
INGEST_REPETITIONS = 3
INGEST_SCALE = 0.2
RANGE_SIZE = 4096
CALLS = 1000
READING = 60.0
"""Seconds after which a process stops its random reads, finished or not."""
DETAILED = ("256k", "2m")
"""The datasets measured with every number of workers, in stored order, and for ingest."""
RANGES = "2m"
"""The dataset that 4 KiB ranges are read from."""
OPEN_OBJECTS = (10**4, 10**6, 10**8)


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
        parameters: The suite's parameters for this case (workers, order, repetition, ...).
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


def run_stream(case: Case, root: Path) -> dict[str, Json]:
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    stored = Stored(case.store_path(root), len(source), source.total_bytes)
    metadata_dropped = measure.drop_cache(stored.path)
    system = case.make_system()
    shuffle = case.parameters["order"] == "shuffled"
    seed = cast(int, case.parameters["repetition"])
    workers = cast(int, case.parameters["workers"])
    warm_up = cast(float, case.parameters["warm_up"])

    # (seconds, bytes, CPU seconds) when the measured part starts and at the latest batch.
    begin: tuple[float, int, float] | None = None
    now = total = 0
    first = 0.0
    with Cost() as cost:
        start = time.perf_counter()
        sizes: Iterable[list[int]]
        if workers == 0:
            sizes = ([len(d)] for d in system.iterate(stored, shuffle=shuffle, seed=seed))
        else:
            sizes = system.load(stored, len, shuffle=shuffle, seed=seed, workers=workers)
        batches = iter(sizes)
        for batch in batches:
            now = time.perf_counter() - start
            first = first or now
            total += sum(batch)
            if begin is None and now >= warm_up:
                begin = (now, total, measure.running_cpu_seconds())
            if now >= warm_up + MEASURED or total >= END * source.total_bytes:
                break
        cpu = measure.running_cpu_seconds()
        del batches, sizes  # stops the workers
        gc.collect()
    result: dict[str, Json] = {
        "first_item_seconds": first,
        "peak_memory_bytes": cost.result["peak_memory_bytes"],
        "disk_read_bytes": cost.result["disk_read_bytes"],
        "delivered_bytes": total,
        "metadata_dropped": metadata_dropped,
        "measured_seconds": 0.0,
    }
    if begin is not None and now > begin[0]:
        seconds, delivered = now - begin[0], total - begin[1]
        result |= {
            "measured_seconds": seconds,
            "mib_per_second": delivered / seconds / MiB,
            "cpu_seconds_per_gib": (cpu - begin[2]) / (delivered / GiB) if delivered else 0.0,
        }
    return result


def run_random(case: Case, root: Path) -> dict[str, Json]:
    """
    `readers` processes read random objects; each opens the store before the clock starts.

    No object is read in two cold measurements, because a file server may still have it in memory:
    every repetition of every case has its own part of one random order of the objects.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    readers = cast(int, case.parameters["readers"])
    ranges = case.parameters["what"] == "range"
    path = case.store_path(root)
    metadata_dropped = case.parameters["cache"] == "cold" and measure.drop_cache(path)

    kinds = [(w, r) for w in ("whole", "range") for r in (1, 8)]
    kind = kinds.index((cast(str, case.parameters["what"]), readers))
    part = cast(int, case.parameters["repetition"]) * len(kinds) + kind
    operations = min(CALLS, len(source) // (REPETITIONS * len(kinds))) // readers
    operations = max(1, operations)
    order = np.random.default_rng(0).permutation(len(source))
    wanted = np.arange(operations * readers) + part * operations * readers
    chosen = order.take(wanted, mode="wrap").reshape(readers, operations)

    rng = np.random.default_rng(part)
    context = multiprocessing.get_context("fork")
    barrier = context.Barrier(readers + 1)
    results = [context.SimpleQueue() for _ in chosen]
    sizes = source.objects["size"]
    jobs = []
    for mine, result in zip(chosen, results, strict=True):
        offsets = rng.integers(0, np.maximum(1, sizes[mine] - RANGE_SIZE), endpoint=False)
        work = [(key_of(p), o) for p, o in zip(mine.tolist(), offsets.tolist(), strict=True)]
        jobs.append(
            context.Process(target=_read_randomly, args=(case, path, work, barrier, result))
        )
    for job in jobs:
        job.start()
    barrier.wait()
    start = time.perf_counter()
    answers = [result.get() for result in results]
    seconds = time.perf_counter() - start
    for job in jobs:
        job.join()
    if any(job.exitcode != 0 for job in jobs):
        raise RuntimeError("A reader process failed.")
    done = [mine[: len(latencies)] for mine, (latencies, _) in zip(chosen, answers, strict=True)]
    count = sum(map(len, done))
    size = RANGE_SIZE * count if ranges else sum(int(sizes[mine].sum()) for mine in done)
    return {
        "metadata_dropped": metadata_dropped,
        "operations": count,
        "operations_per_second": count / seconds,
        "requested_bytes": size,
        "disk_read_bytes": sum(read for _, read in answers),
        "latencies_ms": [round(s * 1000, 4) for mine, _ in answers for s in mine],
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
        deadline = time.perf_counter() + READING
        for done, (key, offset) in enumerate(work, start=1):
            read(key, offset)
            if time.perf_counter() > deadline:
                work = work[:done]
                break
    read_before, _ = measure.disk_bytes()  # leaves out the pass that warms the cache
    barrier.wait()
    latencies = []
    deadline = time.perf_counter() + READING
    for key, offset in work:
        start = time.perf_counter()
        read(key, offset)
        end = time.perf_counter()
        latencies.append(end - start)
        if end > deadline:
            break
    results.put((latencies, measure.disk_bytes()[0] - read_before))
    reader.close()


def run_calls(case: Case, root: Path) -> dict[str, Json]:
    """
    The work whose system calls `count_calls` counts. Imports and set-up are the same for any
    number of objects, so a run that reads none shows what to subtract.
    """
    source = prepare(case.dataset, root / "sources", scale=case.scale)
    order = np.random.default_rng(0).permutation(len(source)).tolist()
    count = cast(int, case.parameters["objects"])
    if count:
        reader = case.make_system().reader(case.store_path(root))
        for position in order[:count]:
            reader.get(key_of(position))
        reader.close()
    return {"objects": min(count, len(source))}


def count_calls(case: Case, root: Path) -> dict[str, Json]:
    if shutil.which("strace") is None:
        return {"error": "strace is not installed"}
    counts = []
    objects: Json = 0
    for count in (0, case.parameters["objects"]):
        variant = dataclasses.replace(case, parameters={**case.parameters, "objects": count})
        with tempfile.NamedTemporaryFile("r") as table:
            prefix = ["strace", "-f", "-c", "-U", "name,calls", "-o", table.name]
            result = _run_process(variant, root, prefix)
            if "error" in result:
                return result
            objects = result["objects"]
            rows = [line.split() for line in table.read().splitlines()]
        counts.append({r[0]: int(r[1]) for r in rows if len(r) == 2 and r[1].isdigit()})
    before, after = counts
    calls = {k: n - before.get(k, 0) for k, n in after.items() if k != "total"}
    return {"objects": objects, "calls": {k: n for k, n in calls.items() if n > 0}}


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
    "stream": run_stream,
    "random": run_random,
    "calls": run_calls,
    "ingest": run_ingest,
    "open": run_open,
}


def parameters_of(suite: str, name: str, dataset: str, *, exact: bool) -> list[dict[str, Json]]:
    """
    The parameter combinations that a suite measures. `exact` is blobhoard's other way to shuffle,
    which matters for shuffled streams only.
    """
    detailed = dataset in DETAILED
    if suite == "stream":
        chosen = [("shuffled", w) for w in ((0, 8, 16, 32) if detailed else (8,))]
        if detailed and not exact and name in ("blobhoard", "files", "webdataset"):
            chosen.append(("stored", 8))
        return [{"order": o, "workers": w} for o, w in chosen]
    if exact:
        return []
    if suite == "random":
        return [
            {"what": w, "cache": c, "readers": r}
            for w in (("whole", "range") if dataset == RANGES else ("whole",))
            for c in ("cold", "warm")
            for r in (1, 8)
        ]
    if suite == "calls":
        return [{"objects": CALLS}] if dataset == RANGES else []
    if suite == "ingest" and detailed:
        return [{"workers": w} for w in ((1, 8) if SYSTEMS[name].parallel_ingest else (1,))]
    return []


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
    load = os.getloadavg()[0]
    result = count_calls(case, root) if case.suite == "calls" else _run_process(case, root, [])
    return {"load_before": load} | result


def _run_process(case: Case, root: Path, prefix: list[str]) -> dict[str, Json]:
    command = [*prefix, sys.executable, __file__, "--root", str(root), "--case"]
    command.append(json.dumps(dataclasses.asdict(case)))
    done = subprocess.run(command, stdout=subprocess.PIPE, text=True, check=False)
    if done.returncode != 0:
        return {"error": f"exit code {done.returncode}"}
    return cast(dict[str, Json], json.loads(done.stdout.splitlines()[-1]))


class Log:
    """
    The results file. Knows which measurements an earlier, interrupted run already made.
    """

    def __init__(self, path: Path, root: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._done: set[str] = set()
        if path.exists():
            for text in path.read_text().splitlines():
                line = json.loads(text)
                if "environment" not in line and "error" not in line["result"]:
                    self._done.add(line["id"])
        self._file = path.open("a")
        self._write({"environment": cast(Json, measure.environment(root))})

    def _write(self, line: dict[str, Json]) -> None:
        self._file.write(json.dumps(line) + "\n")
        self._file.flush()

    def missing(self, cases: list[Case]) -> list[Case]:
        return [case for case in cases if self._id(case) not in self._done]

    @staticmethod
    def _id(case: Case) -> str:
        return json.dumps(dataclasses.asdict(case), sort_keys=True)

    def measure(self, case: Case, root: Path) -> None:
        result = run_case(case, root)
        line = dataclasses.asdict(case) | {"id": self._id(case), "result": result}
        line["changed"] = cast(Json, case.settings)
        line["settings"] = cast(Json, dataclasses.asdict(cast(Any, case.make_system())))
        self._write(line)
        print(_summary(case, result), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--root", type=Path, required=True, help="holds the data; must exist")
    parser.add_argument("--suite", nargs="+", choices=SUITES, default=list(SUITES))
    parser.add_argument("--system", nargs="+", choices=SYSTEMS, default=list(SYSTEMS))
    parser.add_argument("--dataset", nargs="+", choices=DATASETS, default=list(DATASETS))
    parser.add_argument("--scale", type=float, default=1.0, help="fraction of the objects")
    parser.add_argument("--repetitions", type=int, default=REPETITIONS)
    parser.add_argument(
        "--first-repetition", type=int, default=0, help="other seeds than the final runs (trials)"
    )
    parser.add_argument("--warm-up", type=float, default=WARM_UP, help="seconds (for trials)")
    parser.add_argument(
        "--set",
        action="append",
        default=[],
        metavar="SYSTEM.FIELD=VALUE[,VALUE...]",
        help="measure a system with other settings; several values are compared",
    )
    parser.add_argument("--only", action="append", default=[], metavar="PARAMETER=VALUE")
    parser.add_argument("--out", type=Path, help="default: <root>/results/<time>.jsonl")
    parser.add_argument("--case", help=argparse.SUPPRESS)
    args = parser.parse_args()
    root = cast(Path, args.root).resolve(strict=True)
    if args.case:
        case = Case(**json.loads(args.case))
        print(json.dumps(SUITES[case.suite](case, root)))
        return

    log = Log(args.out or root / "results" / time.strftime("%Y%m%d-%H%M%S.jsonl"), root)
    variants = _variants(args.system, args.set)
    if not args.set and "blobhoard" in args.system:
        variants.append(("blobhoard", {"shuffle": "exact"}))
    for dataset in args.dataset:
        cases = [
            Case(
                suite,
                name,
                dataset,
                args.scale * (INGEST_SCALE if suite == "ingest" else 1),
                settings,
                p | ({"warm_up": args.warm_up} if suite == "stream" else {}),
            )
            for suite in args.suite
            for name, settings in variants
            for p in parameters_of(suite, name, dataset, exact=settings == {"shuffle": "exact"})
            if _selected(p, args.only)
        ]
        _run_dataset(cases, args.first_repetition, args.repetitions, root, log)
        for source in (root / "sources").glob(f"{dataset}-*"):
            shutil.rmtree(source)
    if "open" in args.suite and "blobhoard" in args.system:
        cases = [
            Case("open", "blobhoard", "synthetic", 1, {}, {"objects": count, "cache": cache})
            for count in (max(1000, round(n * args.scale)) for n in OPEN_OBJECTS)
            for cache in ("cold", "warm")
        ]
        _run_dataset(cases, args.first_repetition, args.repetitions, root, log)


def _run_dataset(cases: list[Case], first: int, repetitions: int, root: Path, log: Log) -> None:
    """
    All measurements on one dataset, then delete what was stored. Each repetition visits the cases
    of all systems in a new random order, so that a busy period does not hit one system only.
    """

    def numbered(suites: Callable[[str], bool], count: int) -> list[Case]:
        return [
            dataclasses.replace(
                case, parameters={**case.parameters, "repetition": first + repetition}
            )
            for repetition in range(count)
            for case in random.sample(cases, len(cases))
            if suites(case.suite)
        ]

    for case in log.missing(
        numbered(lambda s: s == "ingest", min(repetitions, INGEST_REPETITIONS))
        + numbered(lambda s: s == "calls", 1)
        + numbered(lambda s: s not in ("ingest", "calls"), repetitions)
    ):
        if case.suite not in ("ingest", "open"):
            _ensure_store(case, root)
        log.measure(case, root)
    shutil.rmtree(root / "stores", ignore_errors=True)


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
    numbers = " ".join(
        f"{k}={_short(v)}"
        for k, v in result.items()
        if not isinstance(v, list) and k not in ("metadata_dropped", "load_before")
    )
    options = " ".join(f"{k}={v}" for k, v in (case.settings | case.parameters).items())
    return f"{case.suite:6} {case.dataset:5} {case.system:10} {options}: {numbers}"


def _short(value: Json) -> str:
    if isinstance(value, float):
        return f"{value:.4g}"
    if isinstance(value, int) and value > MiB:
        return f"{value / MiB:.0f}M"
    return str(value)


if __name__ == "__main__":
    main()
