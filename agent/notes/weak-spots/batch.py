"""batch.py DATASET SCALE SEED BATCHES: where the time of cold get_many batches of 32 goes."""

import os
import statistics as st
import sys
import time

sys.path.insert(0, "/home/lk3591/Documents/code/blobhoard/benchmarks")
from pathlib import Path

import measure
import numpy as np

import blobhoard
from data import key_of
from data import sizes_of

W = Path(os.environ.get("STORE", "/scratch/lk3591/blobhoard-weakspots"))
name, scale, seed, n = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
path = W / f"{name}.blobhoard"
sizes = sizes_of(name, scale)
order = np.random.default_rng(100).permutation(len(sizes))[seed * n * 32 :][: n * 32]
measure.drop_cache(path)
s = blobhoard.open(path)
v = s._view
look = []
hint = []
read = []
tot = 0
for b in order.reshape(n, 32):
    t0 = time.perf_counter()
    found = [s._locate(key_of(int(i)), v) for i in b]
    t1 = time.perf_counter()
    for _, _, _, p, loc in found:
        s._announce(v, p, loc, 0, None)
    t2 = time.perf_counter()
    for _, d, _, p, loc in found:
        tot += len(s._read_whole(v, d, p, loc))
    t3 = time.perf_counter()
    look.append(t1 - t0)
    hint.append(t2 - t1)
    read.append(t3 - t2)


def f(x):
    return f"{1000 * st.median(x):6.1f}"


print(
    f"{name} ms per batch: lookup{f(look)} hints{f(hint)} read{f(read)}"
    f"  first/last lookup {1000 * look[0]:.0f}/{1000 * look[-1]:.0f}"
    f"  {tot / 2**20 / (sum(look) + sum(hint) + sum(read)):.0f} MiB/s"
)
