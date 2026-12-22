"""
Throughput over time with 32 workers: shows whether the benchmark's warm-up is long enough on a
machine. Prints MiB/s in steps of 2 seconds, the mean of the runs, for each system.

    uv run --group benchmarks python agent/notes/m7-warmup.py <root> [repetitions] [scale]

Needs 240 GB under <root>: the `2m` dataset and one store at a time.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2] / "benchmarks"))

import measure
import numpy as np
from run import Case
from run import remove_store
from run import shard_size
from systems import SYSTEMS
from systems import Stored

from data import prepare

STEP = 2
SECONDS = 40


def stream_once(system: str, root: Path, seed: int, scale: float) -> None:
    """
    Print the bytes that arrived in each step, as JSON.
    """
    case = Case("stream", system, "2m", scale, {}, {})
    source = prepare("2m", root / "sources", scale=scale)
    stored = Stored(case.store_path(root), len(source), source.total_bytes)
    measure.drop_cache(stored.path)
    steps = [0] * (SECONDS // STEP)
    total = 0
    start = time.perf_counter()
    for batch in case.make_system().load(stored, len, shuffle=True, seed=seed, workers=32):
        step = int((time.perf_counter() - start) // STEP)
        total += sum(batch)
        if step >= len(steps) or total > 0.9 * source.total_bytes:
            steps = steps[:step]  # the last step is incomplete
            break
        steps[step] += sum(batch)
    print(json.dumps(steps), flush=True)
    os._exit(0)  # without waiting for what the workers still read


def main() -> None:
    if sys.argv[1] == "--one":
        stream_once(sys.argv[2], Path(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]))
    root = Path(sys.argv[1]).resolve(strict=True)
    repetitions = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    scale = float(sys.argv[3]) if len(sys.argv) > 3 else 1.0
    source = prepare("2m", root / "sources", scale=scale)
    for system in SYSTEMS:
        case = Case("stream", system, "2m", scale, {}, {})
        made, path = case.make_system(), case.store_path(root)
        remove_store(path, root)
        workers = 8 if made.parallel_ingest else 1
        made.ingest(source, path, workers=workers, shard_size=shard_size(source))
        measure.flush(root)
        runs = []
        for seed in range(repetitions):
            command = [sys.executable, __file__, "--one", system, str(root), str(seed), str(scale)]
            done = subprocess.run(command, stdout=subprocess.PIPE, text=True, check=True)  # noqa: S603 - our own command line
            runs.append(json.loads(done.stdout.splitlines()[-1]))
        shortest = min(map(len, runs))
        rates = np.mean([run[:shortest] for run in runs], axis=0) / STEP / 2**20
        print(f"{system:10}", *(f"{rate:6.0f}" for rate in rates), flush=True)
        remove_store(path, root)


if __name__ == "__main__":
    main()
