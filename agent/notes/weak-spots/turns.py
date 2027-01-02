"""
turns.py DIR THREADS_PY_DIR: get_many with hints only (0.2.1) and with 4 and 8 threads, in turns.

Uses `threads.py`. Unlike there, no object is read twice, since the servers may keep it in memory.
Writes about 81 GiB to DIR/turns. Single reads are measured in the same rounds for comparison.
"""

import statistics as st
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

import blobhoard

sys.path.insert(0, sys.argv[2])
import threads as t

SIZES = {"32k": (32 * t.KIB, t.GIB), "256k": (256 * t.KIB, 8 * t.GIB)}
SIZES |= {"2m": (2 * t.MIB, 24 * t.GIB), "16m": (16 * t.MIB, 48 * t.GIB)}
WAYS, ROUNDS = ["hints", "4", "8", "single"], 8
SECONDS = 2.0


def measure(path, count):
    order = np.random.default_rng(1).permutation(count)
    parts = iter(np.array_split(order, ROUNDS * len(WAYS)))
    speeds = {w: [] for w in WAYS}
    with blobhoard.open(path) as s:
        s.get(t.key(0))
        for r in range(ROUNDS):
            k = r % len(WAYS)
            for name in WAYS[k:] + WAYS[:k]:
                keys = [t.key(i) for i in next(parts)]
                t.drop(path)
                total, begin = 0, time.perf_counter()
                if name == "single":
                    for x in keys:
                        total += len(s.get(x))
                        if time.perf_counter() - begin > SECONDS:
                            break
                else:
                    with t.way(name) as n:
                        for at in range(0, len(keys), t.BATCH):
                            found = s.get_many(keys[at : at + t.BATCH], prefetch_threads=n)
                            total += sum(map(len, found))
                            if time.perf_counter() - begin > SECONDS:
                                break
                speeds[name].append(total / (time.perf_counter() - begin) / t.MIB)
    return speeds


def main():
    root = Path(sys.argv[1]) / "turns"
    root.mkdir()
    print(f"blobhoard {blobhoard.__file__}", flush=True)
    counts = {n: total // size for n, (size, total) in SIZES.items()}
    begin = time.perf_counter()
    with ProcessPoolExecutor(4) as pool:
        for job in [pool.submit(t.make, root / n, SIZES[n][0], counts[n]) for n in SIZES]:
            job.result()
    print(f"written in {time.perf_counter() - begin:.0f} s", flush=True)
    for name, count in counts.items():
        speeds = measure(root / name, count)
        for way, v in speeds.items():
            ratio = st.median(a / b for a, b in zip(v, speeds["hints"], strict=True))
            print(
                f"{name:5} {way:7} {st.median(v):7.1f} MiB/s [{min(v):.1f}-{max(v):.1f}]"
                f"  median of ratios to hints {ratio:.2f}",
                flush=True,
            )
    print(f"finished in {time.perf_counter() - begin:.0f} s", flush=True)


if __name__ == "__main__":
    main()
