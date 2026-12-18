"""
Run the benchmark on storage that other users share, and record how busy it was.

    export PYTHONPATH=benchmarks
    python agent/notes/m9-with-reference.py run --root <root> --out <file> [other options of run.py]
    python agent/notes/m9-with-reference.py report <file>  # disturbed, paired ratios
    python agent/notes/m9-with-reference.py set-aside <file>  # then `run` repeats them
    python agent/notes/m9-with-reference.py spread --root <root>     # the reference alone, 20 times

`run` is run.py with its cases and settings unchanged. Before and after every measurement, never
during one, it reads the same amount from a file of its own: 8 GiB with 16 threads, then 50 pieces
of 4 KiB that were not read recently. Results go to <file> as usual, the reference and the bytes
the node received to <file>.reference.

The rule, fixed before any result is seen: a measurement is disturbed if the reference before or
after it is slower than the median of the whole run by more than --threshold, in throughput or in
latency. Then that case and repetition is measured again for all systems, once. What is set aside is
kept in <file>.set-aside. Results are never divided by the reference: load does not slow every
system alike.
"""

# ruff: noqa: S311 - random positions, nothing secret

import argparse
import json
import os
import random
import statistics
import sys
import time
from collections import defaultdict
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np
import run
from results import load
from results import name_of
from results import too_short
from units import received_bytes

type Line = dict[str, Any]

MiB, GiB = 1 << 20, 1 << 30
THREADS = 16
BLOCK = 8 * MiB
SMALL_READS = 50
PARTS = 8  # of the file; one is read each time, so a part is cold again when its turn comes
FRESH = (
    10.0  # seconds for which the reference after one measurement serves as the next one's before
)


class Reference:
    def __init__(self, root: Path, gib: float) -> None:
        self._share = max(BLOCK, int(gib * GiB / THREADS) // BLOCK * BLOCK)
        self._part = self._share * THREADS
        self._path = root / f"reference-{self._part * PARTS}"
        self._turn = random.randrange(PARTS)
        if not self._path.exists():
            self._write()

    def _write(self) -> None:
        unfinished = self._path.with_suffix(".unfinished")
        block = os.urandom(BLOCK)
        with unfinished.open("wb", buffering=0) as f:
            for i in range(self._part * PARTS // BLOCK):
                f.write(i.to_bytes(8, "little") + block[8:])
            os.fsync(f.fileno())
        unfinished.rename(self._path)

    def measure(self) -> Line:
        fd = os.open(self._path, os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            began = time.time()
            first = self._turn * self._part

            def read(thread: int) -> None:
                buffer = bytearray(BLOCK)
                start = first + thread * self._share
                for offset in range(start, start + self._share, BLOCK):
                    if os.preadv(fd, [buffer], offset) != BLOCK:
                        raise OSError("The reference file is shorter than expected.")

            start = time.perf_counter()
            with ThreadPoolExecutor(THREADS) as pool:
                list(pool.map(read, range(THREADS)))
            seconds = time.perf_counter() - start

            # From the part whose turn is furthest from both its last and its next.
            far = (self._turn + PARTS // 2) % PARTS * self._part
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_RANDOM)
            latencies = []
            for _ in range(SMALL_READS):
                offset = far + random.randrange(self._part // 65536) * 65536
                start = time.perf_counter()
                os.pread(fd, 4096, offset)
                latencies.append((time.perf_counter() - start) * 1000)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)
        self._turn = (self._turn + 1) % PARTS
        return {
            "began": began,
            "ended": time.time(),
            "mib_per_second": self._part / MiB / seconds,
            "median_ms": statistics.median(latencies),
        }


def sidecar(out: Path, name: str) -> Path:
    return out.with_name(f"{out.name}.{name}")


def run_with_reference(root: Path, out: Path, gib: float, options: list[str]) -> None:
    reference = Reference(root, gib)
    measure = run.Log.measure
    latest: list[Line] = []

    def measured(log: run.Log, case: run.Case, root: Path) -> None:
        if not latest or time.time() - latest[0]["ended"] > FRESH:
            latest[:] = [reference.measure()]
        before, received, began = latest[0], received_bytes(), time.time()
        measure(log, case, root)
        ended, received = time.time(), received_bytes() - received
        latest[:] = [reference.measure()]
        line = {
            "id": run.Log._id(case),
            "began": began,
            "ended": ended,
            "received_bytes": received,  # includes preparing the case, such as a warming pass
            "before": before,
            "after": latest[0],
        }
        with sidecar(out, "reference").open("a") as f:
            f.write(json.dumps(line) + "\n")

    run.Log.measure = measured  # ty: ignore[invalid-assignment] - patched on purpose
    sys.argv = ["run.py", "--root", str(root), "--out", str(out), *options]
    run.main()


################################################################################
# Afterwards
################################################################################


def references(out: Path) -> dict[str, Line]:
    """
    The latest record of each measurement.
    """
    lines = map(json.loads, sidecar(out, "reference").read_text().splitlines())
    return {line["id"]: line for line in lines}


def usual(records: dict[str, Line]) -> tuple[float, float]:
    both = [r[side] for r in records.values() for side in ("before", "after")]
    return (
        statistics.median(r["mib_per_second"] for r in both),
        statistics.median(r["median_ms"] for r in both),
    )


def is_disturbed(record: Line, speed: float, latency: float, threshold: float) -> bool:
    return any(
        r["mib_per_second"] < speed / (1 + threshold) or r["median_ms"] > latency * (1 + threshold)
        for r in (record["before"], record["after"])
    )


def comparison_of(line: Line) -> str:
    """
    What the measurements of all systems in one repetition of a case have in common.
    """
    return json.dumps([line["suite"], line["dataset"], line["scale"], line["parameters"]])


def disturbed(out: Path, threshold: float) -> tuple[list[Line], set[str]]:
    """
    The disturbed measurements, and the ids of everything to measure again because of them. System
    calls are counted, not timed, so load does not matter there.
    """
    records = references(out)
    speed, latency = usual(records)
    _, lines = load([out])
    timed = [x for x in lines if x["suite"] != "calls" and "error" not in x["result"]]
    found = [
        x
        for x in timed
        if x["id"] in records and is_disturbed(records[x["id"]], speed, latency, threshold)
    ]
    cases = {comparison_of(x) for x in found}
    return found, {x["id"] for x in timed if comparison_of(x) in cases}


def set_aside(out: Path, threshold: float) -> None:
    kept = sidecar(out, "set-aside")
    if kept.exists():
        sys.exit(f"{kept} exists: disturbed measurements are repeated once only.")
    _, again = disturbed(out, threshold)
    texts = out.read_text().splitlines()
    moved = [t for t in texts if json.loads(t).get("id") in again]
    kept.write_text("".join(f"{t}\n" for t in moved))
    rest = out.with_name(f"{out.name}.unfinished")
    rest.write_text("".join(f"{t}\n" for t in texts if json.loads(t).get("id") not in again))
    rest.rename(out)
    print(f"{len(moved)} measurements set aside. Start `run` again to repeat them.")


def speed_of(line: Line) -> float | None:
    """
    Higher is better. None where there is no speed to compare.
    """
    result = line["result"]
    if line["suite"] == "random":
        return 1 / float(np.mean(result["latencies_ms"]))
    if line["suite"] in ("stream", "ingest") and not too_short(line):
        return float(result["mib_per_second"])
    return None


def ratios(lines: list[Line]) -> Iterator[tuple[str, str, list[float]]]:
    """
    (case, other system, blobhoard's speed divided by the other's in each repetition).
    """
    speeds: dict[str, dict[str, float]] = defaultdict(dict)
    for line in lines:
        if "error" not in line["result"] and (speed := speed_of(line)):
            speeds[comparison_of(line)][name_of(line)] = speed
    found: dict[tuple[str, str], list[float]] = defaultdict(list)
    for key, systems in speeds.items():
        suite, dataset, _, parameters = json.loads(key)
        hidden = ("repetition", "warm_up")
        options = " ".join(f"{k}={v}" for k, v in parameters.items() if k not in hidden)
        for name, speed in systems.items():
            if name != "blobhoard" and "blobhoard" in systems:
                found[f"{suite} {dataset} {options}", name].append(systems["blobhoard"] / speed)
    for (case, name), values in sorted(found.items()):
        yield case, name, values


def report(out: Path, threshold: float) -> None:
    records = references(out)
    speed, latency = usual(records)
    both = [r[side] for r in records.values() for side in ("before", "after")]
    low, high = np.percentile([r["mib_per_second"] for r in both], [5, 95])
    fast, slow = np.percentile([r["median_ms"] for r in both], [5, 95])
    print(f"Reference: {speed:.0f} MiB/s (5-95%: {low:.0f}-{high:.0f}), ", end="")
    print(f"4 KiB {latency:.2f} ms (5-95%: {fast:.2f}-{slow:.2f})")
    found, again = disturbed(out, threshold)
    _, lines = load([out])
    print(f"Disturbed: {len(found)} of {len(lines)}; to repeat with all systems: {len(again)}\n")
    for x in found:
        print(f"- {x['suite']} {x['dataset']} {name_of(x)} {x['parameters']}")
    print("\n| suite | system | received / payload, median |\n| --- | --- | --- |")
    shares: dict[tuple[str, str], list[float]] = defaultdict(list)
    for x in lines:
        size = x["result"].get("delivered_bytes", x["result"].get("requested_bytes"))
        if size and x["id"] in records and x["parameters"].get("cache") != "warm":
            kind = f"{x['suite']} {x['parameters'].get('what', '')}".strip()
            shares[kind, name_of(x)].append(records[x["id"]]["received_bytes"] / size)
    for (suite, name), values in sorted(shares.items()):
        print(f"| {suite} | {name} | {statistics.median(values):.2f} |")
    print("\nblobhoard's speed divided by the other system's, in the same repetition\n")
    print("| case | other system | blobhoard faster | median ratio | range |")
    print("| --- | --- | --- | --- | --- |")
    for case, name, values in ratios(lines):
        wins = sum(v > 1 for v in values)
        middle, ends = statistics.median(values), f"{min(values):.2f}-{max(values):.2f}"
        print(f"| {case} | {name} | {wins} of {len(values)} | {middle:.2f} | {ends} |")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "spread"):
        command = commands.add_parser(name)
        command.add_argument("--root", type=Path, required=True)
        command.add_argument("--reference-gib", type=float, default=8.0, help="smaller for trials")
    commands.choices["run"].add_argument("--out", type=Path, required=True)
    for name in ("report", "set-aside"):
        command = commands.add_parser(name)
        command.add_argument("out", type=Path)
        command.add_argument("--threshold", type=float, default=0.25)
    args, options = parser.parse_known_args()
    if options and args.command != "run":
        parser.error(f"unknown options: {options}")
    if args.command == "run":
        run_with_reference(args.root.resolve(strict=True), args.out, args.reference_gib, options)
    elif args.command == "spread":
        reference = Reference(args.root.resolve(strict=True), args.reference_gib)
        for _ in range(20):
            r = reference.measure()
            print(f"{r['mib_per_second']:.0f} MiB/s  {r['median_ms']:.2f} ms", flush=True)
            time.sleep(10)
    elif args.command == "report":
        report(args.out, args.threshold)
    else:
        set_aside(args.out, args.threshold)


if __name__ == "__main__":
    main()
