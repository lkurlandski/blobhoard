"""
How to read the members of a unit (decisions #79-#81), with loose files and WebDataset for
comparison:

    library           one by one if they are large, after a read-ahead hint for each run of them
    unannounced       the same without hints
    object-announced  the same with one hint for each member
    unit-announced    the same with one hint for the whole unit
    one-request       always the whole unit at once

    python benchmarks/units.py --root <directory> --scale 0.1 --repetitions 5

Dropping the page cache empties this node's cache only. With `--condition fresh` every
measurement therefore reads a copy of the store that was written just before and never read, so
the servers have not cached it either. `repeated` reads one copy again and again.

Every measurement is a fresh process. Within a repetition the cases run in random order and use
the same seed, so all rules read the same objects in the same order. `--fraction` streams a random
part of the objects instead of all of them (the library only, without a loader).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import blobhoard
import blobhoard.stream
import measure
from data import DATASETS
from data import prepare
from run import shard_size
from systems import SYSTEMS
from systems import Stored

MiB = 1 << 20
WARM_UP = 0.25  # of the bytes, left out of the second throughput
VARIANTS = {
    "library": ("blobhoard", blobhoard.stream.ALONE),
    "unannounced": ("blobhoard", blobhoard.stream.ALONE),
    "object-announced": ("blobhoard", blobhoard.stream.ALONE),
    "unit-announced": ("blobhoard", blobhoard.stream.ALONE),
    "one-request": ("blobhoard", 1 << 62),
    "files": ("files", 0),
    "webdataset": ("webdataset", 0),
}


def announce_objects(fd: int, offsets: list[int], sizes: list[int]) -> None:
    """
    One hint per member.
    """
    for offset, size in zip(offsets, sizes, strict=True):
        os.posix_fadvise(fd, offset, size, os.POSIX_FADV_WILLNEED)


def announce_units(fd: int, offsets: list[int], sizes: list[int]) -> None:
    """
    One hint from the first to the last member, instead of one per member.
    """
    if offsets:
        span = offsets[-1] + sizes[-1] - offsets[0]
        os.posix_fadvise(fd, offsets[0], span, os.POSIX_FADV_WILLNEED)


def received_bytes() -> int:
    """
    Bytes the node received over its physical interfaces (virtual ones count the same bytes again).
    """
    return sum(
        int((i / "statistics/rx_bytes").read_text())
        for i in Path("/sys/class/net").iterdir()
        if (i / "device").exists()
    )


def stream_part(stored: Stored, fraction: float, seed: int) -> Iterator[list[int]]:
    """
    The sizes of a random part of the objects, streamed in one process with the defaults.
    """
    with blobhoard.open(stored.path) as store:
        part = store.all().sample(fraction, seed=seed)
        for item in store.stream(part, shuffle="chunks", seed=seed):
            yield [len(item.read())]


def stream(
    variant: str, stored: Stored, workers: int, seed: int, fraction: float
) -> dict[str, object]:
    name, alone = VARIANTS[variant]
    # Loader workers are forked, so they inherit the patched value.
    blobhoard.stream.ALONE = alone  # ty: ignore[invalid-assignment] - a constant, varied on purpose
    if variant == "unannounced":
        blobhoard.stream._announce = lambda fd, offsets, sizes: None  # ty: ignore[invalid-assignment] - patched on purpose
    elif variant == "object-announced":
        blobhoard.stream._announce = announce_objects  # ty: ignore[invalid-assignment] - patched on purpose
    elif variant == "unit-announced":
        blobhoard.stream._announce = announce_units  # ty: ignore[invalid-assignment] - patched on purpose
    system = SYSTEMS[name]()
    measure.drop_cache(stored.path)
    count = total = 0
    first = warm_at = 0.0
    warm_bytes = 0
    before = received_bytes()
    with measure.Cost() as cost:
        start = time.perf_counter()
        if fraction < 1:
            sizes = stream_part(stored, fraction, seed)
        elif workers == 0:
            sizes = ([len(d)] for d in system.iterate(stored, shuffle=True, seed=seed))
        else:
            sizes = system.load(stored, len, shuffle=True, seed=seed, workers=workers)
        for batch in sizes:
            now = time.perf_counter() - start
            first = first or now
            count += len(batch)
            total += sum(batch)
            if not warm_bytes and total >= WARM_UP * fraction * stored.total_bytes:
                warm_at, warm_bytes = now, total
    if fraction == 1:
        assert (count, total) == (stored.count, stored.total_bytes)
    return cost.result | {
        "mib_per_second": total / cost.seconds / MiB,
        "warm_mib_per_second": (total - warm_bytes) / (cost.seconds - warm_at) / MiB,
        "first_item_seconds": first,
        "received_per_byte": (received_bytes() - before) / total,
    }


def copy_store(source: Path, target: Path) -> None:
    for directory, _, _ in os.walk(source):
        (target / Path(directory).relative_to(source)).mkdir(parents=True)
    files = list(measure.files_of(source))
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda f: shutil.copyfile(f, target / f.relative_to(source)), files))
    measure.flush(target)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--dataset", choices=DATASETS, default="large")
    parser.add_argument("--scale", type=float, default=0.1)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--workers", type=int, nargs="+", default=[0, 1, 8])
    parser.add_argument("--condition", choices=("fresh", "repeated"), default="fresh")
    parser.add_argument("--variant", choices=VARIANTS, nargs="+", default=list(VARIANTS))
    parser.add_argument("--fraction", type=float, default=1.0)
    parser.add_argument("--one", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.one:
        variant, path, count, total, workers, seed, fraction = json.loads(args.one)
        stored = Stored(Path(path), count, total)
        print(json.dumps(stream(variant, stored, workers, seed, fraction)))
        return
    if args.fraction < 1 and (args.workers != [0] or {"files", "webdataset"} & set(args.variant)):
        parser.error("--fraction needs --workers 0 and only variants of the library.")

    work = args.root.resolve(strict=True) / "units" / f"{args.dataset}-{args.scale:g}"
    work.mkdir(parents=True, exist_ok=True)
    source = prepare(args.dataset, args.root / "sources", scale=args.scale)
    for name in {VARIANTS[v][0] for v in args.variant}:
        if not (work / name).exists():
            SYSTEMS[name]().ingest(source, work / name, workers=8, shard_size=shard_size(source))
    measure.flush(work)
    cases = [(v, w) for v in args.variant for w in args.workers]
    out = work / f"{args.condition}-{time.strftime('%Y%m%d-%H%M%S')}.jsonl"
    with out.open("w") as log:
        log.write(json.dumps({"environment": measure.environment(work)}) + "\n")
        for seed in range(args.repetitions):
            for variant, workers in random.sample(cases, len(cases)):
                path = work / VARIANTS[variant][0]
                if args.condition == "fresh":
                    copy_store(path, work / "copy")
                    path = work / "copy"
                one = [variant, str(path), len(source), source.total_bytes, workers, seed]
                one.append(args.fraction)
                command = [sys.executable, __file__, "--root", str(work), "--one", json.dumps(one)]
                load = os.getloadavg()[0]
                done = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True)
                shutil.rmtree(work / "copy", ignore_errors=True)
                line = {"variant": variant, "workers": workers, "seed": seed, "load": load}
                line["fraction"] = args.fraction
                line |= json.loads(done.stdout)
                log.write(json.dumps(line) + "\n")
                log.flush()
                print(" ".join(f"{k}={v:.4g}" if isinstance(v, float) else f"{k}={v}"
                               for k, v in line.items()), flush=True)  # fmt: skip


if __name__ == "__main__":
    main()
