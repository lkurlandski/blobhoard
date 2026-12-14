"""
Benchmark: blobhoard's NumPy central-directory parser vs zipfile.infolist() (dev-only record).

Usage: uv run python agent/notes/dir-parse-bench.py <scratch dir>

Result, 2026-12-14, Python 3.13.9, numpy 2.5.5, Xeon Gold 6544Y, base commit b3999bd plus the
Milestone 1 working tree, warm page cache (parsing only), median of 7:

     entries   ours ms  zipfile ms  ratio
        2000      1.15        6.34    5.5x
       20000     12.91       71.48    5.5x
      200000    127.61      714.88    5.6x

About 0.6 vs 3.6 us per entry. Matters only for full-store index rebuild and structure
verification; never on the read path.
"""

import statistics
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import numpy as np

from blobhoard import _shard
from blobhoard import _zip


def build(path, n):
    # Tiny objects with alignment 1: directory parsing cost depends only on the entry count.
    with _shard.ShardWriter(path, alignment=1) as w:
        for i in range(n):
            w.add([i.to_bytes(8, "little")], compress=False)
        w.finish()


def ours(path):
    d = _shard.read_directory(path)
    return d.entries, d.data_offsets


def with_zipfile(path, alignment):
    with zipfile.ZipFile(path) as z:
        infos = z.infolist()
    out = np.empty(len(infos), dtype=_zip.ENTRY_DTYPE)
    out["digest"] = np.frombuffer(b"".join(bytes.fromhex(i.filename) for i in infos), "V32")
    out["method"] = [i.compress_type for i in infos]
    out["crc"] = [i.CRC for i in infos]
    h = np.array([i.header_offset for i in infos], dtype=np.uint64)
    out["header_offset"] = h
    out["stored_size"] = [i.compress_size for i in infos]
    out["size"] = [i.file_size for i in infos]
    base = h + np.uint64(_zip.LOCAL_HEADER_BASE)
    a = np.uint64(alignment)
    return out, base + (a - base % a) % a


def timeit(fn, reps=7):
    ts = []
    for _ in range(reps):
        t = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t)
    return statistics.median(ts)


tmp = Path(tempfile.mkdtemp(dir=sys.argv[1]))
print(f"python {sys.version.split()[0]}, numpy {np.__version__}")
print(f"{'entries':>8} {'ours ms':>9} {'zipfile ms':>11} {'ratio':>6}")
for n in (2_000, 20_000, 200_000):
    p = tmp / f"{n}.zip"
    build(p, n)
    a, b = ours(p), with_zipfile(p, 1)
    assert (a[0] == b[0]).all()
    assert (a[1] == b[1]).all()
    to, tz = timeit(lambda p=p: ours(p)), timeit(lambda p=p: with_zipfile(p, 1))
    print(f"{n:>8} {to * 1e3:>9.2f} {tz * 1e3:>11.2f} {tz / to:>6.1f}x")
