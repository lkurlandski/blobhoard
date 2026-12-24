# The second benchmark: plan (2026-12-23)

Status: **approved (User, 2026-12-23), steps 1 and 2.** Stop after the rehearsal, before the real runs. Amends #75, #83, #84, #87 and #99; #100 now applies on every machine.
Machines are described without names, because this branch is public.

## The question

On the same hardware, how fast can each system be made to go, and where does blobhoard excel?

CPU and memory use are recorded but are not results: GPU time costs far more, and blobhoard is meant to be fast and
convenient, not frugal (User). Several nodes at once are not measured (User).

## The rule: same hardware, own settings

Each system gets the same machine and runs with the settings that make it fastest there. Workers, threads and
prefetching are settings of a system, not something held equal. More workers are not always faster, so their number
is always tuned.

**The search**, per entry (see Shuffling), dataset and machine: first 4, 8, 16 and 32 workers with default settings, then up to
six variants of the other settings at the best number of workers. One of them has fewer workers and more threads, because the two
depend on each other. If the largest number of workers wins, twice as many are tried too. One run each, with seeds that the final
runs do not use. The setting found is then measured afresh. All settings tried are published.

There are no separate final runs with untuned settings. The search already gives speed against the number of workers with
defaults (single runs), which shows how much tuning a system needs. If "fast without tuning" becomes a claim, we add them.

| System | Settings searched besides workers |
|---|---|
| blobhoard | `read_size`, `prefetch_threads` |
| Raw files | threads or hints to the kernel (`posix_fadvise`) in a dataset with `__getitems__`, `prefetch_factor` |
| LMDB, SQLite | threads per worker (`__getitems__`), `prefetch_factor` |
| HDF5 | `prefetch_factor`. No threads: `h5py` has one global lock |
| WebDataset | `prefetch_factor`, a shuffle buffer of 1 GiB (common setup only, see below) |
| MDS | `prefetch_factor`. Not `predownload`: it only concerns downloads |

Subsets use the settings found for full streams. Batched reads try threads, and hints for raw files, in one short run each.

Settings of the stored data are chosen once, on the workstation at `2m`: the shard sizes, LMDB's and SQLite's settings
(already compared), and HDF5's layout (a dataset per object, or one byte array with a table of offsets; also tried at `32k`).

## Shuffling

Streams are compared in two groups, so that like is compared with like (User). A setting may never shuffle less than given here.

| Group | Entries |
|---|---|
| **Exact** (any object can come next) | blobhoard `exact`, raw files, LMDB, SQLite, HDF5, MDS with a shuffle block as large as the dataset |
| **Approximate, about equally good** | blobhoard `chunks` (default), MDS with a block of 64 shards, WebDataset with small shards |
| **WebDataset as commonly used** | WebDataset with shards of 1 GiB, which shuffles much less; labelled apart |

The approximate group is matched by shuffle quality, not by window (User, 2026-12-24, #122): blobhoard's default has about 0.8 at
`2m`, where 1 is a random order. MDS's block no longer depends on the number of workers. WebDataset gets 16 MiB shards and
512 MiB buffers per worker: at full size (`2m`, workstation, 2 runs each) 0.87-0.88 and 6000 MiB/s with 64 workers, against 0.86-0.87
and 5600 with 32 MiB shards and 1 GiB buffers, where 64 workers do not fit into memory.
That is a second store, so it costs one more ingest and search per dataset; only its streams are measured.
The common setup may also use a buffer of 1 GiB. No setting is tried whose buffers together need more than 40 GiB.

Quality measured on miniatures (object, chunk, shard and buffer sizes divided by 1024, the real libraries), 4 and 32 workers:

| | `32k` | `256k` | `2m` | `16m` | `128m` | `mixed` |
|---|---|---|---|---|---|---|
| blobhoard | - | 0.75 | 0.89 (full size: 0.80) | 0.97-0.99 | 0.99-1.00 | 0.81 |
| MDS, 64 shards | 0.80 | 0.80 | 0.80 | 0.83 | 0.87 | 0.86 |
| WebDataset, 32 MiB shards, 1 GiB buffer | - | 0.77-0.81 | 0.87-0.88 | 0.96-0.99 | 1.00 | 0.72-0.75 |
| WebDataset, 16 MiB shards, 512 MiB buffer | - | 0.79-0.81 | 0.88 | 0.97-0.99 | 0.99 | 0.72 |

So the match is close but not exact, and the quality of every entry is published. Two faults of the harness were found on the way:
WebDataset's own shard shuffle comes after the shards were dealt to the workers and starts with 100 of them, so now the list is
shuffled beforehand; and the quality was computed from the first 5000 batches, which at small objects is mostly warm-up.

## Systems

blobhoard, raw files, WebDataset, LMDB, SQLite, and new: MosaicML Streaming (MDS) and HDF5 (`h5py`). Both join the
benchmark only. MDS needs `numpy<2.2`, so it gets an environment of its own and does not hold the others back. Everything runs on
Python 3.12: on Arm with 3.13, MDS's `zstd` has no wheel. They work on x86; on Arm they only resolve so far.

## Data

It is not known which sizes blobhoard is best at, so the range is not narrowed (User): the five sizes of the first benchmark,
and a mixed dataset. 256 GiB each, sizes log-normal as before:

| Dataset | Median | Middle 90% | Largest | Objects |
|---|---|---|---|---|
| `32k` | 32 KiB | 14-73 KiB | 0.4 MiB | 3,700,000 (128 GiB) |
| `256k` | 256 KiB | 112-584 KiB | 2.9 MiB | 925,000 |
| `2m` | 2 MiB | 0.9-4.6 MiB | 18 MiB | 116,000 |
| `16m` | 16 MiB | 7-36 MiB | 117 MiB | 14,500 |
| `128m` | 128 MiB | 56-291 MiB | 720 MiB | 1,810 |
| `mixed` | 512 KiB | 34 KiB-7.5 MiB | about 810 MiB | 134,000 |

- `32k` is half as large, for every system, to keep the number of raw files near that of the first benchmark (3.2 million).
- `mixed` has a spread of 1.65 instead of 0.5. It stays below 1 GB per object, SQLite's default limit.

**Memory** is limited to 64 GB on every machine, page cache included, so that no dataset fits in it (#99, now everywhere).
A setting that needs more counts as not usable.

**Disk space.** One system at a time (User): store it, search its settings, do all its runs, delete it. Every store is filled from
one payload file, as in the present harness. So at most two copies exist, about 0.55 TB. Raw files are not the source: LMDB and
SQLite would read 3.7 million of them with one thread, about 12 hours at 12 ms each.
Alternating between the systems was rejected: it needs all seven copies at once.

## Workloads

| Workload | What is timed |
|---|---|
| **Shuffled streaming** | An epoch through a `DataLoader`, capped at 60 s. The main number is the steady speed: without the first 5 s, up to 90% of the data. If fewer than 5 s remain, the first 2 s are left out instead, for all systems in that case. The bytes over time are kept. |
| **Streaming a subset** | Random tenths of the objects, one after another without overlap, until 10 s are measured or 60 s have passed; the first 2 s of each are left out. Tar shards have to be read in full. |
| **Random reads** | Whole objects by key, cold, 1 and 8 processes, for at least 10 s and at least 100 reads. All systems get the same list of objects and are compared over the part that all completed. WebDataset keeps every shard open and indexes them before the clock starts; that time is reported apart. |
| **Batched random reads** | Other objects, 32 at a time (`get_many`; threads or hints for the others). Not `128m`: too few objects, and mostly too large for hints. |
| **Ranges** | 64 KiB from random places in objects of `128m` |
| **Reads from cache** | `32k` and `2m`, 1 process |
| **Writing** | A tenth of `2m` (input and output must fit in the 64 GB), each system's best number of writers. Secondary. |
| **Handling** | Number of files, and the time to delete the store, which the harness does anyway |

Also: shuffle quality, one number per system (how far batches differ from those of a true random order), computed once from the
orders without I/O. Opening a store and the counts of system calls stay as they are. Dropped: stored-order streams.

No object is read twice in cold random reads of a store: each run has its own part of the list.

5 runs per case, 3 for writing. Figures show every run as a dot, and the storage's own limit as a line: plain large
reads with 32 threads. As in #100, a short reference read runs before and after every measurement. If one is more than 25% slower
than the median so far, the measurement is repeated once, before the store is deleted.

**Results are given as measured** (MiB/s), not as percentages, so that they can also be compared across machines (User). How to
analyze and present them is decided once they are there (User).

## Machines

| | Storage | Processor | Role |
|---|---|---|---|
| Workstation | local NVMe, ext4 | x86, 32 cores | fast local disk |
| Server | 5 hard disks, RAID 5, xfs | x86, 20 cores | slow seeks |
| Cluster A | CephFS | Arm, 72 cores | network storage |
| Cluster B | Lustre | Arm or x86, see below | the target file system |

The suite is identical on all four. If a case cannot run somewhere, the page says so.

**Cluster B.** Its home directories are on all-flash NFS, which could later be a fifth kind of storage on the same nodes. The only
CPU-only x86 node is a single one that everybody shares; there are 60 Arm nodes without separate GPUs, with the same
processor family as cluster A. We use one Arm node. To check there first, with light commands: that these nodes mount Lustre,
our directory and quota (space and number of files), striping, how jobs are charged, whether memory limits are enforced.
Use Lustre's default striping for all systems, plus wide striping for the single-file ones (LMDB, SQLite, HDF5) if its
documentation advises it.

**Server.** `strace` is missing (no system-call counts). 867 GB are free, which is enough.

**Workstation.** `/scratch`, with 1 TB free, is enough.

**Cold reads.** Cached metadata can only be dropped with root. Where we lack it, raw files are favoured, and the page says so.

## Time

Calculated, not measured, per dataset and machine, at 75 s per stream: search 1.9 h (9 entries x 10 runs), streams 0.9 h (9 x 5
runs), subsets 0.7 h (7 systems), random and batched reads about 1.5 h, reference reads about 0.5 h. That is about 5.5 h, or
33 h for six datasets. Storing and deleting come on top: on cluster A about 1.5 h for the raw files of `32k` alone. Emptying the
cache of those files takes about another minute per measurement. Jobs continue where they stopped.

## Steps, with a stop after each

1. Go-ahead for this plan. Done.
2. Change the harness: new systems, timing, search, figures. Rehearse at 1% on the workstation, then one dataset at full
   size from start to end: the last rehearsal at 1% passed, and LMDB then failed at full size.
3. Workstation: search and final runs. **Look at the results together before going on**; settings and workloads may still change.
4. Server, cluster A, cluster B. Every job on a cluster needs approval.
5. Rewrite the two benchmark pages and the README's figure.

The job now running on cluster A finishes unchanged and serves as a pilot. Its random reads of
WebDataset are too slow: 128 open shards, but about 256 exist. Its results are not published next to the new ones.
Cluster A's scratch space is wiped on 2027-01-05; the new runs come after that.

## What may come out

- On the workstation WebDataset may win shuffled streaming. It leads there today with 32 workers (6522 against 5779 MiB/s at `2m`).
- blobhoard's lead on network storage may shrink once the others use threads.
- Then the claim would be "fast at everything from one copy of the data", not "fastest at streaming". If the results do not
  support that either, we publish them and discuss what to improve.

## Decided by the user (2026-12-23)

No narrower range of sizes; one system at a time; an Arm node on cluster B is fine; exact and approximate shuffling both, on
roughly equal footing. No untuned runs for now. The analysis is decided after
the experiments.
