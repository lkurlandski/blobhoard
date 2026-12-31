"""
threads.py DIR [SCALE]: get_many and MapDataset with hints only (as in 0.2.1) and with threads.

For a compute node with 64 GB. At scale 1 it writes 57 GiB to DIR/threads and measures every way
three times, taking turns; that takes minutes, because the storage is shared and one round proves
little. Every measurement reads random objects after emptying the page cache (except "cached").
The servers may still have the data in memory.

Ways: "hints" is the old code; "N" is prefetch_threads=N with a pool per call, as implemented;
"N kept" uses one pool for all calls.
"""

import contextlib
import itertools
import os
import statistics as st
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
from torch.utils.data import DataLoader

import blobhoard
from blobhoard import store as store_module
from blobhoard.torch import MapDataset

KIB, MIB, GIB = 1 << 10, 1 << 20, 1 << 30
SIZES = {"32k": (32 * KIB, GIB), "256k": (256 * KIB, 8 * GIB), "2m": (2 * MIB, 24 * GIB)}
SIZES["16m"] = (16 * MIB, 24 * GIB)
BATCH, ROUNDS, SECONDS = 32, 3, 0.7
WAYS = ["hints", "1", "2", "4", "8", "16", "4 kept", "8 kept"]
LOADER_WAYS = ["hints", "2", "4", "8"]
WORKERS = (0, 2, 8, 32)


def key(i):
    return f"{i:07d}"


def make(path, median, count):
    rng = np.random.default_rng(0)
    pool = rng.bytes(64 * MIB)  # incompressible; offsets make every object different

    def objects():
        for i in range(count):
            n = min(int(median * np.exp(rng.normal(0, 0.5))), 60 * MIB)
            at = int(rng.integers(0, len(pool) - n))
            yield key(i), i.to_bytes(8, "little") + pool[at : at + n], None

    with blobhoard.create(path) as s, s.writer(compress=False, shard_size=GIB, seed=0) as w:
        w.put_many(objects(), threads=16)
        w.commit()


def drop(path):
    for f in path.rglob("*"):
        if f.is_file():
            fd = os.open(f, os.O_RDONLY)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)


def hints_only(self, objects, prefetch_bytes, prefetch_threads, *range_):
    """_read_ahead of 0.2.1: announces, and leaves the reading to the caller."""
    offset, size = range_ or (0, None)
    objects, pending, ahead = iter(objects), store_module.deque(), 0
    while True:
        while not pending or (ahead < prefetch_bytes and len(pending) < store_module.MAX_AHEAD):
            found = next(objects, None)
            if found is None:
                break
            _, view, path, loc = found
            start, n = store_module._range_ahead(loc, offset, size)
            if n:
                store_module._announce(self._open_shard(view, path).fd, start, n)
            pending.append((found, n))
            ahead += n
        if not pending:
            return
        found, n = pending.popleft()
        ahead -= n
        yield (*found, None)


class Kept(ThreadPoolExecutor):
    def shutdown(self, *args, **kwargs):
        pass


kept = {}


@contextlib.contextmanager
def way(name):
    """Patch the library for a way; gives its prefetch_threads."""
    old_ahead, old_pool = blobhoard.Store._read_ahead, store_module.ThreadPoolExecutor
    if name == "hints":
        blobhoard.Store._read_ahead = hints_only
    elif name.endswith("kept"):
        store_module.ThreadPoolExecutor = lambda n, **_: kept.setdefault(n, Kept(n))
    try:
        yield 4 if name == "hints" else int(name.split()[0])
    finally:
        blobhoard.Store._read_ahead, store_module.ThreadPoolExecutor = old_ahead, old_pool


def show(title, times):
    print(title, flush=True)
    for name, runs in times.items():
        speeds = [b / t / MIB for b, t, _ in runs]
        batches = f"  batch {1000 * st.median(m for *_, m in runs):8.2f} ms" if runs[0][2] else ""
        print(
            f"  {name:8} {st.median(speeds):8.0f} MiB/s [{min(speeds):.0f}-{max(speeds):.0f}]"
            f"{batches}",
            flush=True,
        )


def one_process(path, count, cached=False):
    times = {w: [] for w in WAYS}
    rng = np.random.default_rng(1)
    with blobhoard.open(path) as s:
        list(s.get_many([key(i) for i in range(min(64, count))]))  # loads the catalog
        for r in range(ROUNDS):
            for name in WAYS[r % len(WAYS) :] + WAYS[: r % len(WAYS)]:
                keys = [key(i) for i in rng.integers(0, count, 64 * BATCH)]
                if cached:
                    for _ in s.get_many(keys):
                        pass
                else:
                    drop(path)
                total, each, begin = 0, [], time.perf_counter()
                with way(name) as threads:
                    for at in range(0, len(keys), BATCH):
                        t = time.perf_counter()
                        found = s.get_many(keys[at : at + BATCH], prefetch_threads=threads)
                        total += sum(map(len, found))
                        each.append(time.perf_counter() - t)
                        if time.perf_counter() - begin > SECONDS and len(each) >= 4:
                            break
                times[name].append((total, sum(each), st.median(each)))
    return times


def length(item):
    return len(item.read())


def loader(path, count, workers):
    times = {w: [] for w in LOADER_WAYS}
    rng = np.random.default_rng(2)
    batches = max(16, 6 * workers)
    with blobhoard.open(path) as s:
        for r in range(ROUNDS):
            for name in LOADER_WAYS[r:] + LOADER_WAYS[:r]:
                drop(path)
                # An empty batch per worker first, so that starting the workers does not count.
                order = [[] for _ in range(workers)]
                order += rng.integers(0, count, (batches, BATCH)).tolist()
                with way(name) as threads:  # workers are forked, so they inherit the patch
                    ds = MapDataset(s, decode=length, prefetch_threads=threads)
                    it = iter(
                        DataLoader(
                            ds,
                            batch_sampler=order,
                            num_workers=workers,
                            collate_fn=sum,
                            multiprocessing_context="fork" if workers else None,
                        )
                    )
                    for _ in itertools.islice(it, workers):
                        pass
                    t = time.perf_counter()
                    total = sum(it)
                    times[name].append((total, time.perf_counter() - t, 0))
                    del it
    return times


def main():
    root = Path(sys.argv[1]) / "threads"
    scale = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
    print(f"blobhoard from {blobhoard.__file__}, {os.cpu_count()} CPUs", flush=True)
    root.mkdir(parents=True)  # fails if it exists: never measures old stores
    counts = {n: max(64, int(total * scale) // size) for n, (size, total) in SIZES.items()}
    t = time.perf_counter()
    with ProcessPoolExecutor(len(SIZES)) as pool:  # a store has one writer at a time
        jobs = [pool.submit(make, root / n, SIZES[n][0], counts[n]) for n in SIZES]
        for job in jobs:
            job.result()
    os.sync()
    print(f"stores written in {time.perf_counter() - t:.0f} s", flush=True)
    for name, count in counts.items():
        show(f"get_many, {name}, cold", one_process(root / name, count))
    for name in ("32k", "256k"):
        show(f"get_many, {name}, cached", one_process(root / name, counts[name], cached=True))
    for name, workers in itertools.product(("256k", "2m"), WORKERS):
        title = f"MapDataset, {name}, {workers} workers, cold"
        show(title, loader(root / name, counts[name], workers))
    print(f"finished in {time.perf_counter() - t:.0f} s", flush=True)


if __name__ == "__main__":
    main()
