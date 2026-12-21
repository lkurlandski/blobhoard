# Milestone 9: the cluster before the benchmark (2026-12-18)

At b26ddad, in an interactive allocation on a shared node. No benchmark result yet. Host, user and site
names are left out on purpose.

## Where the data goes: `/scratch`

| | `/scratch` | `/home` | `/shared/rc` (the lab's) |
|---|---|---|---|
| File system | CephFS, kernel client, 4 MiB objects, read-ahead 8 MiB | same | same |
| Free / quota | 32 of 64 TiB (shared by all users) | 221 GiB of 1 TiB | 2.1 of 10 TiB |
| Purged | in every maintenance window, next 2027-01-05 | no notice found | no notice found |

- `/home` is too small for 750 GB. The lab's share has room, but others depend on it.
- The node's 1.7 TB local data disk is not mounted, and `/tmp` is the 32 GB root disk.
- No root, so cached metadata cannot be dropped. `strace` is installed.
- ARM (Neoverse-V2), 64 KiB pages, 72 CPUs and 573 GiB per node, 400 Gbit/s. The allocation has 16 CPUs, but
  nothing enforces that: a process sees all 72. So 32 workers belong in an exclusive job.

## Throughput (72 GiB written per run, this node's cache emptied; two runs)

| | `/scratch` | lab share |
|---|---|---|
| Write, 8 threads, MiB/s | 10597, 10138 | 9656, 11050 |
| Read, 4 threads: first | 1041, 1039 | 1048, 1051 |
| Read, 8 threads: first | 1685, 1928 | 2029, 1838 |
| Read, 16 threads: first | 3212, 4286 | 4135, 3512 |
| Read, 32 threads: first | 5761, 6920 | 7623, 8688 |
| 4 KiB, first / again at once, ms | 11.6, 11.7 / 0.41, 0.19 | 11.1, 11.2 / 0.21, 0.18 |

- Reads grow with the number of requests in flight, about 260 MiB/s for each thread with 8 MiB reads. A system
  that keeps more requests in flight will look faster here.
- **Small trials mislead:** with 0.5 GiB just written, the first 4 KiB read took 0.5 ms, not 12. The
  trials of 2026-12-15 (4-8 GB, fresh copies) were probably helped by this, so their claim that a
  fresh copy is a cold input is doubtful.

## Are cold reads cold?

- Streams: yes. First and repeated reads of the same 16 GiB did not differ (4 to 32 threads).
- Random reads: an immediate repeat is cached. Read again after 16, 32, 64 and 128 GiB of other reads, 4 KiB took
  12.7-15.2 ms, as at first (12.5-14.2). `run.py` reads no object twice cold, and a stream of the same
  store is mostly pushed out by its own later reads. What a stream read last may still be cached.
- `/proc/self/io` counts no CephFS reads (0 in all 192 streams and random reads of the trial).

## Tests, on `/scratch`

- Python 3.14: 666 passed, 8 skipped; slow tests 5 passed (10^6 rows); release tests 38 passed.
- Python 3.13: 639 passed, 9 skipped; 26 failed because the guard, run at the same time with
  `UV_PROJECT_ENVIRONMENT` set to the same environment, replaced its installation of the package. Those 26
  pass after repairing it. Do not set that variable for `release/guard.py`.
- Harness: 87 passed on 3.13. On 3.14, 28 failed: loader workers no longer start with `fork` by default, and the
  harness's loaders cannot be pickled. The benchmark uses 3.13, as on the workstation.
- 1% pass: 219 measurements, no errors, 10.5 minutes. Too small to say anything about speed.
- `m9-two-nodes.py` passes with both workers on one node. **Two nodes are still untested.**

## Many small files

100,000 files of 32 KiB, one run: create 29 s (8 threads), `syncfs` 15 s, `drop_cache` 1.9 s, delete 95 s. In
proportion, deleting the 3.2 million loose files of `32k` takes about 50 minutes.

## Running the guard here

- Clean on Python 3.12 and 3.13. On 3.14 its `ty check` fails, because `backports.zstd` is not installed there;
  CI uses 3.12 for the same reason. Use `UV_PYTHON=3.13`.
- Set `TMPDIR` to a directory on `/scratch`: each run needs several GB, and three at once filled the node's
  32 GB root disk, which other users share.

## Warm-up check (2026-12-20): not passed

32 workers, `2m`, exclusive node, MiB/s in steps of 2 s, means of 3 runs (`m7-warmup.py`):

| | |
|---|---|
| blobhoard | 9736 20410 (90% of the dataset arrived within about 6 s) |
| Loose files | 2019 2888 3066 3182 2952 2771 2753 2706 2806 2715 2594 2520 2513 2704 2914 2539 2926 2614 |
| WebDataset | 2290 7249 7639 8093 6754 7238 7199 |
| LMDB | 756 1753 2122 2497 3460 4202 5541 8414 16328 |
| SQLite | 772 1235 1182 1884 1511 1751 2195 2322 2408 2531 3674 3732 4662 6031 8934 |

**1. blobhoard ends before the warm-up does**, so it gets no number with 32 workers, and a warm-up of 5 s is not
enough either. With 16 workers it took 9.4 s (below), which is too short as well. WebDataset with 32 workers has
about 5 s left after the warm-up, the minimum. 8 workers and other datasets: not measured.

**2. LMDB and SQLite never reach a steady speed.** The kernel reads ahead up to 8 MiB around each object, the node
has 573 GiB of memory, and so the neighbours stay cached until their turn comes. Checked with 16 workers on
an otherwise idle node, one run each, with the node's received bytes and page cache recorded:

| | Delivered, MiB/s | Received, MiB/s | Page cache grew by |
|---|---|---|---|
| LMDB, first steps -> last | 357 -> 9658 | 3669 -> 1814 | 107 GiB in 34 s |
| LMDB without read-ahead | 241-554 after 3 s, no trend | 392-558 | 19 GiB in 40 s |
| SQLite, after 3 s -> last | 531 -> 1246 | 1505-1951, no trend | 72 GiB in 40 s |

So their speed in the timed window depends on how much of the dataset has been cached already, and the rule
"after 10 s" times them when much of it is. With a dataset much larger than memory they would stay
nearer their early speed (an inference, not measured). "Every system reached its full speed within 4 s" (#84, `run.py`)
holds for the workstation, not here.

## Limiting the memory (2026-12-20)

- The scheduler enforces `--mem` on the batch nodes: earlier jobs that went over their request ended as
  `OUT_OF_MEMORY`. The interactive node does not enforce it (a step used 3 GiB of a 1 MB allocation).
  Page cache counts towards the limit.
- Proposed for all systems and all runs: an exclusive node with 64 GB. Streams, random reads and system calls at
  256 GiB (`--scale 2.3`), streams with a warm-up of 5 s; ingest and `open` at the normal scale, because ingest
  reads its source from memory.
- To be checked by a trial job first: whether LMDB and SQLite reach a steady speed under the limit (`m7-warmup.py
  <root> 3 2.3`), and whether `open` with 10^8 objects fits in 64 GB.
- Why not more: what matters is how much of the dataset fits in memory. Real datasets are often several TB; 64 GB for
  256 GiB stands in for that, with the same ratio as 128 GB for 512 GiB. LMDB read about 4 GiB/s with 16 workers, so it
  would fill 64 GB in about 16 s, 128 GB in about 32 s, and 256 GB not within the 35 s of a measurement
  (calculated, not measured). 512 GiB would need about 3.3 TB of storage.
- Why for all systems: a limit for LMDB and SQLite only would slow only the competitors.
- Rejected: no limit and a sentence in the README (the speeds would still rise); read-ahead off (LMDB was much slower).

## Trial with 64 GB (2026-12-20, at de374e1): passed

Exclusive node, `--mem=64G`, `2m` at 256 GiB, 32 workers, MiB/s in steps of 2 s, means of 3 runs (`m7-warmup.py <root> 3 2.3`):

| | |
|---|---|
| blobhoard | 5198 15186 18030 13809 15565 15998 16632 |
| Loose files | 1439 2633 2149 2980 2157 2563 2431 2355 2468 2389 2727 2407 2332 2391 2307 2488 2258 2118 2704 2680 |
| WebDataset | 858 6979 6702 7078 6791 7300 7909 6797 8079 7238 6554 7071 6348 7693 7392 |
| LMDB | 22 1930 1186 1948 1499 1923 1385 1813 1459 1356 1875 1489 1670 1687 1404 1668 1614 1902 1328 1810 |
| SQLite | 20 1374 1245 1175 1282 1137 1367 1401 1393 1293 1420 1316 1305 1667 1427 1002 1702 1246 1436 1579 |

- The limit was in force (`memory.max` 64 GiB, reached 2.6 million times), and nothing was killed for lack of memory.
- **LMDB and SQLite no longer rise.** Mean of the first and second half of 6-34 s: LMDB 1626 and 1630, SQLite 1293 and
  1406 (+9%, within the scatter of the steps). Without the limit both rose more than sevenfold.
- **blobhoard is measured for about 9-11 s** after a warm-up of 5 s: 90% of the dataset has arrived after 14-16 s.
  That is above the minimum of 5 s, but far from 30 s. At 20 GiB/s, its best step without the limit, about 6.5 s
  would be left (calculated).
- `open` with 10^8 objects works: 0.22 s cold, 7 ms warm, one run each.
- Programs should fit for the other datasets too: the highest peak on the workstation was 22.6 GB (blobhoard,
  `256k`, 32 workers; README, "Every number"). Not measured here.
- **Not tested under the limit:** timed ingest. Its source (24 GB) and what it writes (24 GB) are both page cache,
  about 48 GB together, so it should fit (calculated).
- The log says "1 CPUs", but that is only `nproc`, which obeys `OMP_NUM_THREADS=1`, set by the scheduler's task prolog.
  The benchmark's own record says 72 CPUs allowed.
- The whole job took 97 min, most of it generating the source, and storing and deleting five stores of 256 GiB.
