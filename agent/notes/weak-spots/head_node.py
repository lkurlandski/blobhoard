"""
head_node.py DIR [SCALE]: is get_many faster with threads on the file system of DIR, and does #127
matter there?

Small enough for a head node: writes stores of about 1.5 and 3.5 GB (SCALE 1) with 2 threads, then
reads one batch at a time. Needs only blobhoard and numpy. Stores are reused if they exist; delete
DIR/blobhoard-headnode afterwards.

Batches: 32 random objects, every way on other objects, taking turns, lookups included. The page
cache is emptied before each batch; the servers may still have the data in memory.
"""

import os
import statistics as st
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

import blobhoard
from blobhoard import stream

root = Path(sys.argv[1]) / "blobhoard-headnode"
scale = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
BATCH, KEY = 32, "{:06d}".format
pools = {k: ThreadPoolExecutor(k) for k in (8, 32)}
for k, p in pools.items():
    list(p.map(lambda _: time.sleep(0.05), range(k)))  # start all threads


def make(path, median, count):
    rng = np.random.default_rng(0)
    sizes = np.exp(rng.normal(np.log(median), 0.5, count)).astype(int).tolist()
    t = time.perf_counter()
    with blobhoard.create(path) as s, s.writer(compress=False, shard_size=1 << 30, seed=0) as w:
        w.put_many(((KEY(i), rng.bytes(n), None) for i, n in enumerate(sizes)), threads=2)
        w.commit()
    print(
        f"made {path.name}: {sum(sizes) / 2**30:.1f} GiB in {time.perf_counter() - t:.0f} s",
        flush=True,
    )


def drop(path):
    for f in path.rglob("*"):
        if f.is_file():
            fd = os.open(f, os.O_RDONLY)
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)


def batches(path, n):
    s = blobhoard.open(path)
    v = s._view

    def read(x):
        return len(s._read_whole(v, x[1], x[3], x[4]))

    def find(keys, hint=False):
        found = [s._locate(k, v) for k in keys]
        if hint:
            for *_, p, loc in found:
                shard = s._open_shard(v, p)
                for a in range(0, loc.stored_size, 128 << 10):
                    os.posix_fadvise(
                        shard.fd,
                        loc.data_offset + a,
                        min(128 << 10, loc.stored_size - a),
                        os.POSIX_FADV_WILLNEED,
                    )
        return found

    ways = {
        "one by one": lambda k: sum(map(read, find(k))),
        "get_many (hints)": lambda k: sum(map(len, s.get_many(k))),
        "8 threads": lambda k: sum(pools[8].map(read, find(k))),
        "32 threads": lambda k: sum(pools[32].map(read, find(k))),
        "hints, 8 threads": lambda k: sum(pools[8].map(read, find(k, True))),
        "hints, 32 threads": lambda k: sum(pools[32].map(read, find(k, True))),
    }
    names = list(ways)
    times = {w: [] for w in names}
    read_bytes = dict.fromkeys(names, 0)
    order = np.random.default_rng(5).permutation(n)
    order = order[: n // (BATCH * len(ways)) * BATCH * len(ways)].reshape(-1, BATCH)
    for i, b in enumerate(order.tolist()):
        w = names[(i + i // len(names)) % len(names)]
        keys = [KEY(x) for x in b]
        drop(path)  # read-ahead for the batches before loads much of so small a store
        t = time.perf_counter()
        read_bytes[w] += ways[w](keys)
        times[w].append(time.perf_counter() - t)
    for w, x in times.items():
        print(
            f"  {w:18} median {1000 * st.median(x):7.1f} ms"
            f"  [{1000 * min(x):.1f}-{1000 * max(x):.1f}]"
            f"  {read_bytes[w] / sum(x) / 2**20:6.0f} MiB/s"
            f"  n={len(x)}"
        )


def subsets(path, n):
    """Random tenths, streamed without workers; "before" is without the hints of #127."""
    announce, speeds = stream._announce, {"before": [], "after": []}
    for i, part in enumerate(np.array_split(np.random.default_rng(7).permutation(n), 10)):
        way = ("before", "after")[(i + i // 2) % 2]
        drop(path)
        stream._announce = announce if way == "after" else lambda *a: None
        with blobhoard.open(path) as s:
            chosen = s.select(keys=[KEY(x) for x in np.sort(part).tolist()])
            t = time.perf_counter()
            got = sum(len(item.read()) for item in s.stream(chosen, seed=0))
            speeds[way].append(got / (time.perf_counter() - t) / 2**20)
    stream._announce = announce
    for w, x in speeds.items():
        print(
            f"  random tenth, {w} #127: median {st.median(x):.0f} MiB/s"
            f"  [{min(x):.0f}-{max(x):.0f}]"
            f"  n={len(x)}"
        )


root.mkdir(parents=True, exist_ok=True)
for name, median, rounds in (("256k", 256 << 10, 25), ("2m", 2 << 20, 8)):
    n = max(2, round(rounds * scale)) * 6 * BATCH
    path = root / f"{name}-{n}"
    if not path.exists():
        make(path, median, n)
    drop(path)
    print(f"{name}: batches of {BATCH}, cold")
    batches(path, n)
    if name == "256k":
        subsets(path, n)
