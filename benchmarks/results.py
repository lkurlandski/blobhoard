"""
Which random reads are made, reading result files, and the numbers derived from them.
"""

from __future__ import annotations

import functools
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np

from data import sizes_of

type Line = dict[str, Any]
type Curve = list[tuple[float, int]]
"""(seconds, bytes that had arrived by then) of a stream."""

MiB = 1 << 20

WARM_UPS = (5.0, 2.0)
"""Seconds left out at the start of a stream: the second value if the first leaves too little."""
MIN_MEASURED = 5.0
"""Seconds. A shorter stream says more about its first moments than about its speed."""

REPETITIONS = 5
RANGE_SIZE = 64 << 10
READS = 20_000
WARM_READS = 2000
CACHED = ("32k", "2m")
RANGES = "128m"
BATCHES = ("batch", "batch 2")
BATCH = 32

LABELS = {
    "blobhoard": "blobhoard",
    "files": "Raw files",
    "webdataset": "WebDataset",
    "lmdb": "LMDB",
    "sqlite": "SQLite",
    "hdf5": "HDF5",
    "mds": "MDS",
}
"""The systems as readers see them, in the order of tables and figures."""
ORDER = tuple(LABELS)

################################################################################
# Streams
################################################################################


def _after(curves: list[Curve], warm_up: float) -> tuple[float, int]:
    """
    (seconds, bytes) without the first `warm_up` seconds of each curve.
    """
    seconds, delivered = 0.0, 0
    for curve in curves:
        rest = [point for point in curve if point[0] >= warm_up]
        if rest:
            seconds += rest[-1][0] - rest[0][0]
            delivered += rest[-1][1] - rest[0][1]
    return seconds, delivered


def is_short(curves: list[Curve]) -> bool:
    """
    Whether a shuffled stream ended too early to say how fast it was.
    """
    return _after(curves, WARM_UPS[-1])[0] < MIN_MEASURED


def speeds_of(runs: list[list[Curve]]) -> list[float]:
    """
    The steady speeds of streams that are to be compared, in MiB/s. All get the same warm-up: the
    first that leaves enough of each. A stream that is too short for any counts from its start.
    """
    chosen = WARM_UPS[-1]
    for warm_up in WARM_UPS:
        if all(_after(curves, warm_up)[0] >= MIN_MEASURED for curves in runs):
            chosen = warm_up
            break
    speeds = []
    for curves in runs:
        seconds, delivered = _after(curves, chosen)
        if seconds < 1:
            seconds = sum(curve[-1][0] for curve in curves)
            delivered = sum(curve[-1][1] for curve in curves)
        speeds.append(delivered / seconds / MiB)
    return speeds


def subset_speed(curves: list[Curve]) -> float:
    """
    MiB/s of streams of subsets one after another, from the start of each. Starting counts: on fast
    storage a subset takes about a second, so there is no steady part to look at instead.
    """
    return sum(curve[-1][1] for curve in curves) / sum(curve[-1][0] for curve in curves) / MiB


################################################################################
# Random reads
################################################################################


def random_kinds(dataset: str) -> list[tuple[str, str, int]]:
    """
    (what, cache, readers) of the random reads of a dataset.
    """
    kinds = [("whole", "cold", 1), ("whole", "cold", 8)]
    if dataset == RANGES:
        return [*kinds, ("range", "cold", 1)]
    # Of objects of 128 MiB there are too few, and a batch of them would be several GB.
    kinds += [(what, "cold", 1) for what in BATCHES]
    return kinds + ([("whole", "warm", 1)] if dataset in CACHED else [])


def random_work(
    dataset: str, sizes: np.ndarray, parameters: dict[str, Any]
) -> list[list[tuple[int, int]]]:
    """
    The reads of each reader process: (position of the object, offset). The same for every system.

    Every kind of read and every repetition has its own part of one random order of the objects, so
    that no object of a store is read twice: a file server may still have it in memory.
    """
    kinds = random_kinds(dataset)
    what, cache, readers = (parameters[k] for k in ("what", "cache", "readers"))
    part = parameters["repetition"] * len(kinds) + kinds.index((what, cache, readers))
    order = np.random.default_rng(0).permutation(len(sizes))
    mine = np.array_split(order, REPETITIONS * len(kinds))[part]
    rng = np.random.default_rng(part)
    if what == "range":
        mine = rng.choice(mine, READS)
        offsets = rng.integers(0, np.maximum(1, sizes[mine] - RANGE_SIZE))
    else:
        mine = mine[: WARM_READS if cache == "warm" else READS]
        offsets = np.zeros(len(mine), dtype=np.int64)
    work = list(zip(mine.tolist(), offsets.tolist(), strict=True))
    return [work[reader::readers] for reader in range(readers)]


@functools.cache
def _sizes(dataset: str, scale: float) -> np.ndarray:
    return sizes_of(dataset, scale)


def random_speeds(lines: list[Line]) -> list[float]:
    """
    MiB/s of random reads by several systems of the same objects, over those that all of them read
    in the time they had.
    """
    first = lines[0]
    sizes = _sizes(first["dataset"], first["scale"])
    work = random_work(first["dataset"], sizes, first["parameters"])
    per_call = BATCH if first["parameters"]["what"] in BATCHES else 1
    latencies = [line["result"]["latencies_ms"] for line in lines]
    counts = [min(len(found[reader]) for found in latencies) for reader in range(len(work))]
    if first["parameters"]["what"] == "range":
        delivered = RANGE_SIZE * sum(counts)
    else:
        read = [p for mine, n in zip(work, counts, strict=True) for p, _ in mine[: n * per_call]]
        delivered = int(sizes[read].sum())
    return [
        delivered / MiB / (max(sum(x[:n]) for x, n in zip(found, counts, strict=True)) / 1000)
        for found in latencies
    ]


################################################################################
# Result files
################################################################################


def load(paths: list[Path]) -> tuple[list[Line], list[Line]]:
    """
    (environments, measurements) of result files. Only the last of each measurement counts: the
    earlier ones failed or were disturbed.
    """
    environments: list[Line] = []
    lines: dict[str, Line] = {}
    for path in paths:
        for text in path.read_text().splitlines():
            line = json.loads(text)
            if "environment" in line:
                environments.append(line["environment"])
            else:
                lines[line["id"]] = line
    return environments, list(lines.values())


def setting_of(line: Line) -> str:
    """
    The number of workers and the settings of a stream.
    """
    return json.dumps([line["parameters"]["workers"], line["settings"]], sort_keys=True)


def without_replaced(lines: list[Line]) -> list[Line]:
    """
    Leave out streams with settings that were given up because some of them failed: of what is
    compared of a system, only the settings with the most successful streams count.
    """
    succeeded: dict[tuple[str, str], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    streams = [line for line in lines if line["suite"] in ("stream", "subset")]
    for line in streams:
        entry = succeeded[line["dataset"], name_of(line)]
        entry[setting_of(line)] += "error" not in line["result"]
    used = {key: max(entry, key=entry.__getitem__) for key, entry in succeeded.items()}
    return [
        line
        for line in lines
        if line["suite"] not in ("stream", "subset")
        or setting_of(line) == used[line["dataset"], name_of(line)]
    ]


def name_of(line: Line) -> str:
    kind = "exact" if line["settings"].get("shuffle") == "exact" else ""
    if "shard_bytes" in line["settings"]:
        kind = "small shards"
    method = line["parameters"].get("method", "")
    return " ".join(filter(None, [line["system"], kind, method]))


def group_of(line: Line) -> tuple[str, str, str]:
    """
    (suite, dataset, kind) of the measurements that are compared with each other.
    """
    parameters = line["parameters"]
    kind = ""
    if line["suite"] == "random":
        what = "batch" if parameters["what"] in BATCHES else parameters["what"]
        kind = f"{what}, {parameters['cache']}, {parameters['readers']} readers"
    elif line["suite"] == "ingest":
        kind = f"{parameters['workers']} workers"
    return str(line["suite"]), str(line["dataset"]), kind


def speeds(lines: list[Line]) -> dict[tuple[str, str, str], dict[str, list[float]]]:
    """
    MiB/s of every run, by group and system.
    """
    groups: dict[tuple[str, str, str], list[Line]] = defaultdict(list)
    for line in lines:
        if "error" not in line["result"]:
            groups[group_of(line)].append(line)
    found: dict[tuple[str, str, str], dict[str, list[float]]] = {}
    for key, members in groups.items():
        values: list[float]
        if key[0] == "stream":
            values = speeds_of([line["result"]["curves"] for line in members])
        elif key[0] == "subset":
            values = [subset_speed(line["result"]["curves"]) for line in members]
        elif key[0] == "random":
            values = []
            ordered: list[Line] = []
            same: dict[tuple[str, int], list[Line]] = defaultdict(list)
            for line in members:
                same[line["parameters"]["what"], line["parameters"]["repetition"]].append(line)
            for compared in same.values():
                ordered += compared
                values += random_speeds(compared)
            groups[key] = ordered
        elif key[0] in ("ingest", "storage"):
            values = [line["result"]["mib_per_second"] for line in members]
        else:
            continue
        by_name: dict[str, list[float]] = defaultdict(list)
        for line, value in zip(groups[key], values, strict=True):
            by_name["storage" if key[0] == "storage" else name_of(line)].append(value)
        found[key] = dict(sorted(by_name.items(), key=lambda item: rank(item[0])))
    return found


def by_system(systems: dict[str, list[float]]) -> dict[str, list[float]]:
    """
    The fastest entry of each system, where several ways to read were measured.
    """
    best: dict[str, list[float]] = {}
    for name, values in systems.items():
        system = name.split(maxsplit=1)[0]
        if system not in best or statistics.median(values) > statistics.median(best[system]):
            best[system] = values
    return best


def rounded(value: float) -> str:
    """
    A speed for readers. The runs differ by more than the digits left out.
    """
    return f"{value:.1f}" if value < 10 else f"{float(f'{value:.3g}'):,.0f}"


def spread(values: list[float]) -> tuple[float, float, float]:
    return statistics.median(values), min(values), max(values)


def rank(name: str) -> tuple[int, str]:
    system = name.split(maxsplit=1)[0]
    return ORDER.index(system) if system in ORDER else len(ORDER), name
