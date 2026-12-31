"""ways.py DATASET SCALE BATCHES: cold batches of 32 random objects, fetched in several ways."""

import os
import statistics as st
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, "/home/lk3591/Documents/code/blobhoard/benchmarks")
from pathlib import Path

import measure
import numpy as np

import blobhoard
from data import key_of
from data import sizes_of

W = Path(os.environ.get("STORE", "/scratch/lk3591/blobhoard-weakspots"))
name, scale, n = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
path = W / f"{name}.blobhoard"
N = len(sizes_of(name, scale))
measure.drop_cache(path)
s = blobhoard.open(path)
v = s._view
pools = {k: ThreadPoolExecutor(k) for k in (8, 32)}
for p, k in ((pools[8], 8), (pools[32], 32)):
    list(p.map(lambda _: time.sleep(0.05), range(k)))


def rd(x):
    return len(s._read_whole(v, x[1], x[3], x[4]))


def hint(found, step):
    for *_, p, loc in found:
        fd = s._open_shard(v, p).fd
        m = step or loc.stored_size
        for a in range(0, loc.stored_size, m):
            os.posix_fadvise(
                fd, loc.data_offset + a, min(m, loc.stored_size - a), os.POSIX_FADV_WILLNEED
            )


def h128(f):
    hint(f, 128 << 10)
    return sum(map(rd, f))


def h1m(f):
    hint(f, 1 << 20)
    return sum(map(rd, f))


def hw(f):
    hint(f, None)
    return sum(map(rd, f))


def loop(f):
    return sum(map(rd, f))


def t8(f):
    return sum(pools[8].map(rd, f))


def t32(f):
    return sum(pools[32].map(rd, f))


def ht8(f):
    hint(f, 128 << 10)
    return sum(pools[8].map(rd, f))


warm = os.environ.get("WARM")
ways = [h128, t8, ht8, loop] if warm else [h128, t8, ht8]
r = {w.__name__: [] for w in ways}
B = dict.fromkeys(r, 0)
order = (
    np.random.default_rng(int(os.environ.get("SEED", "5")))
    .permutation(N)[: n * 32 * len(ways)]
    .reshape(n * len(ways), 32)
)
for i, b in enumerate(order):
    f = [s._locate(key_of(int(x)), v) for x in b]
    w = ways[(i + i // len(ways)) % len(ways)]
    if warm:
        loop(f)
    t = time.perf_counter()
    B[w.__name__] += w(f)
    r[w.__name__].append(time.perf_counter() - t)
print(
    "warm" if warm else "cold",
    name,
    "ms per batch, median / mean, MiB/s:",
    ", ".join(
        f"{k} {1000 * st.median(x):.2f}/{1000 * st.mean(x):.1f} {B[k] / sum(x) / 2**20:.0f}"
        for k, x in r.items()
    ),
)
