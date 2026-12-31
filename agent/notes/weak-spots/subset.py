"""subset.py DATASET SCALE WORKERS PART...: MiB/s of streaming random tenths, cold."""

import sys
import time

sys.path.insert(0, "/home/lk3591/Documents/code/blobhoard/benchmarks")
import os
from pathlib import Path

import measure
import numpy as np
from systems import Blobhoard
from systems import Stored

import blobhoard
from data import sizes_of

W = Path(os.environ.get("STORE", "/scratch/lk3591/blobhoard-weakspots"))


def size(_, data):
    return len(data)


if __name__ == "__main__":
    name, scale, workers = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
    sizes = sizes_of(name, scale)
    parts = np.array_split(
        np.random.default_rng(7).permutation(len(sizes)), int(os.environ.get("PARTS", "10"))
    )
    st = Stored(W / f"{name}.blobhoard", len(sizes), int(sizes.sum()))
    for p in map(int, sys.argv[4:]):
        measure.drop_cache(st.path)
        mine = np.sort(parts[p])
        t = time.perf_counter()
        first = None
        n = 0
        for b in Blobhoard().load(st, size, seed=p, workers=workers, positions=mine):
            first = first or time.perf_counter() - t
            n += sum(b)
        s = time.perf_counter() - t
        assert n == sizes[mine].sum()
        print(
            f"{Path(blobhoard.__file__).parts[-3]:14} {name} w={workers} part={p}"
            f" {n / s / 2**20:7.0f} MiB/s"
            f"  {s:5.1f}s first={first:.1f}s",
            flush=True,
        )
