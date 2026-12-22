# How fast is blobhoard?

We stored the same 120 GB in `blobhoard`, loose files, WebDataset, LMDB and SQLite, five times over
with different object sizes, and measured the things people do with a dataset. In short:

| | Compared with the others, `blobhoard` is |
|---|---|
| [Streaming shuffled data](#streaming) | Faster in most cases; 10-11% slower than WebDataset with 32 workers |
| [Reading single objects](#random-reads), cold | Close to loose files, mostly faster than the rest; slower for 32 KiB objects |
| [Reading single objects](#random-reads), cached | Slower for small reads |
| [Opening a store](#opening-a-store) | 13 ms for 10^8 objects (not compared) |
| [Filling a store](#filling-a-store) | Slower than all of them |

These are results from one workstation with a local NVMe disk, taken in December 2026. A parallel
file system has different costs, above all for opening files: [On a parallel file
system](#on-a-parallel-file-system) has the results from a cluster with CephFS (in progress).

The datasets are named by their median object size, from `32k` to `128m`. Numbers are medians of 5
runs (3 for filling a store); the full tables add the range of the runs in brackets. We call a system
faster only where the ranges do not overlap. [How we measured](#how-we-measured) has the details,
[Run it yourself](#run-it-yourself) the commands, and [Every number](#every-number) the rest.

## Streaming

One shuffled pass through a PyTorch `DataLoader` with 8 workers, in MiB/s:

| | `32k` | `256k` | `2m` | `16m` | `128m` |
|---|---|---|---|---|---|
| blobhoard | 2154 | 4427 | 4669 | 5988 | 4639 |
| blobhoard, exact shuffle | 1078 | 2867 | 6102 | 5867 | 5095 |
| loose files | 1344 | 3082 | 4919 | 5244 | 4672 |
| WebDataset | 2162 | 2815 | 3161 | 3176 | 2687 |
| LMDB | 836 | 2649 | 3071 | 3230 | 2796 |
| SQLite | 856 | 2155 | 3003 | 2856 | 2408 |

![Shuffled streaming against object size, 8 workers](figures/stream-by-size.svg)
![Shuffled streaming against the number of workers](figures/stream-by-workers.svg)

Over all 13 streaming cases, stored order included, `blobhoard` is faster than WebDataset in 10,
slower in 2 and not clearly different in 1. It is faster than loose files in 8 and not clearly
different in 5, and faster than LMDB and SQLite in all 11 cases where they were measured.

**Where WebDataset wins.** With 32 workers it streams 6038 against 5455 MiB/s on `256k`, and 6522
against 5779 on `2m`. `blobhoard`'s disk requests average about 500 KiB and WebDataset's 128 KiB, and
smaller requests help: with `read_size=128 << 10` (an option that never changes the items or their
order) and 8 workers, `2m` streamed at 6175 and 6213 MiB/s against 4265 and 3603 by default, and
`256k` at 4146 and 4894 against 3619 and 3701 (2 runs each, with other jobs on the machine). Without
workers they hurt, at about 2100 against 3400 MiB/s on `2m`, so they are not the default.

**Exact shuffle** reads objects one by one, so it suffers when they are small: on `32k` it has half
the speed of WebDataset and is 20% slower than loose files, and on `256k` without workers it is 41%
slower than loose files. From `2m` up it is as fast as chunk shuffle or faster.

**Memory** with 8 workers, from `32k` to `128m`, is 7.1, 5.8, 5.2, 5.9 and 4.5 GB, so it does not grow
with the objects. WebDataset's shuffle buffer holds whole objects and takes 4.6, 3.7, 4.2, 5.7 and
9.0 GB. With small objects `blobhoard` needs the most of all systems: 22 GB against WebDataset's 15 on
`256k` with 32 workers. Loose files, LMDB and SQLite use less in every case.

**How far to trust the 8-worker numbers.** `blobhoard`'s runs spread from 3112 to 5882 MiB/s on `256k`
and from 3499 to 5936 on `2m`. The slow runs cost up to 4 times the CPU time per GiB, in the kernel.
Loose files show the same on `2m`, WebDataset hardly at all, and smaller reads make it nearly
vanish. With 32 workers loose files vary too: 4048 and 5346 MiB/s on `2m` with the same settings.

## Random reads

![Random reads against object size](figures/random-by-size.svg)

**Cold**, `blobhoard` is faster than WebDataset in 11 of 12 cases, LMDB in 8 and SQLite in 7. From
`256k` up, its median latency is 19-39% lower than LMDB's, except on `2m` with 8 readers (6% higher).
On `32k`, loose files and SQLite are faster: 0.48 and 0.45 ms against 0.69 with 1 reader, and in the
same order with 8.

**From the page cache**, LMDB is faster in 9 of 12 cases, WebDataset in 6, loose files in 5 and SQLite
in 4. The gap is widest for small reads: 40 us against 6 (LMDB) and 13 (loose files) on `32k`, and
17 us against 5 (loose files) for 4 KiB ranges.

**System calls** matter more on a parallel file system, where each open goes to a metadata server.
`blobhoard` opens each shard once. For 1,000 reads of whole `2m` objects, including opening the store:

| System | All | Most frequent |
|---|---|---|
| blobhoard | 3501 | getpid 2004, pread64 1287, close 72, openat 71 |
| loose files | 7024 | read 2000, fstat 2000, openat 1000, close 1000, lseek 1000 |
| WebDataset (`wids`) | 2414 | fstat 338, lseek 338, close 337, openat 225, flock 224 |
| LMDB | 50 | the data is read through a memory map |
| SQLite | 143477 | pread64 143419 |

## Opening a store

From opening the store to holding its first object, read by key:

| Objects | Cold | Warm |
|---|---|---|
| 10^4 | 3.6 ms | 0.6 ms |
| 10^6 | 4.1 ms | 0.7 ms |
| 10^8 | 12.6 ms (slowest of 5: 31) | 6.8 ms |

Opening reads the store descriptor, lists `snapshots/` once, and reads one manifest and the headers
and shard tables of its index files.

## Filling a store

In MiB/s, including the final flush to disk:

| | `256k`, 1 worker | `256k`, 8 | `2m`, 1 | `2m`, 8 |
|---|---|---|---|---|
| blobhoard | 625 | 357 | 628 | 636 |
| loose files | 1237 | 2608 | 1270 | 2913 |
| WebDataset | 893 | 2359 | 1030 | 2650 |
| LMDB | 950 | | 1012 | |
| SQLite | 942 | | 931 | |

`blobhoard` computes a SHA-256 and a CRC-32 of every object; the others compute no checksum of the
content. Its "8 workers" are `put_many(threads=8)`, more than its documentation advises (1 for small
objects, 2-4 from about 1 MiB). In a separate run on 10% of the datasets, with other jobs on the
machine, one thread reached 871 MiB/s on `2m` without the SHA-256 and 1268 without both checksums,
and 4 threads with both reached 1143.

## On a parallel file system

**Draft: the streaming, random-read and system-call results are pending.**

We ran the same benchmark on one node of a shared HPC cluster whose parallel file system is CephFS.
It says nothing certain about Lustre or GPFS. The numbers are not comparable with the workstation's
above: the hardware differs, and so do two settings, for the reasons below.

### What differs from the workstation

| | Workstation | Cluster |
|---|---|---|
| Storage | ext4 on one local NVMe SSD | CephFS (kernel client, 4 MiB objects, read-ahead 8 MiB), shared with other users |
| Node | 2 x Xeon Gold 6544Y, 64 CPUs, 504 GiB, 4 KiB pages | Arm Neoverse-V2, 72 CPUs, 573 GiB, 64 KiB pages; the whole node for the job |
| Memory for the benchmark | all of it | 64 GB, page cache included, enforced by the scheduler |
| Data for streams, random reads and system calls | 120 GB per dataset | 256 GiB per dataset (`--scale 2.3`) |
| Warm-up of a stream | 10 s | 5 s |
| Ingest and opening a store | as above | as above |
| Cold | page cache and cached metadata dropped | this node's page cache dropped; cached metadata kept (no root); the storage servers' caches not dropped |

**Why less memory and more data.** With all 573 GiB and 120 GB of data, a dataset fits in memory
several times over. The kernel's read-ahead around each object then caches its neighbours, and LMDB
and SQLite sped up more than sevenfold during a single stream, so their number depended on how long
the stream had run. Real datasets are often several TB, far larger than memory; 64 GB for 256 GiB
keeps that ratio. Under the limit, LMDB and SQLite kept a steady speed (within 9% between the first
and second half of a stream). The limit applies to every system and every run.

**Why a shorter warm-up.** With 32 workers, `blobhoard` delivered 90% of 120 GB within about 6 s,
before a warm-up of 10 s had ended. With 256 GiB and 5 s, it is measured for about 9-11 s, less than
the 30 s of the other systems but more than the minimum of 5 s.

**Shared storage.** Other users' jobs load the same servers. Before and after every measurement,
never during one, the harness read the same amount from a file of its own (8 GiB with 16 threads,
then 50 reads of 4 KiB). A measurement counts as disturbed if either reference read was more than
25% slower than the median of the whole run, in throughput or in latency; that case and run was
then measured again for all systems, once. The threshold was fixed before any result was seen.
Results are never divided by the reference, because load does not slow every system alike.
Disturbed measurements: _pending_.

**Cold reads.** Without root, cached metadata cannot be dropped, which favours loose files, as
described above. The storage servers keep their own cache as well: a 4 KiB read that was just
written or read takes 0.2-0.4 ms instead of about 12. Streams are not affected (first and repeated reads
of 16 GiB did not differ), and random reads never read an object twice when cold. What a stream read
last may still be cached on the servers.

**What cannot be measured here.** `/proc/self/io` counts no reads from CephFS, so the column "Disk /
delivered" is empty. CephFS does not track sparse files, so the space LMDB occupies is reported as
the size of its memory map, which is sized to an upper bound of what it needs.

### Opening a store

From opening the store to holding its first object, read by key, in ms:

| Objects | Cold | Warm |
|---|---|---|
| 10^4 | 24 [13-82] | 0.61 [0.57-0.63] |
| 10^6 | 155 [45-215] | 0.69 [0.65-0.70] |
| 10^8 | 244 [197-275] | 7.27 [7.10-7.36] |

### Filling a store

_Pending: 14 of the 78 measurements are being repeated after a disturbance._

### Streaming

_Pending._

### Random reads and system calls

_Pending._

### The machine

Linux 6.18, Python 3.13.15, PyTorch 2.15 (CPU), webdataset 1.0.2, wids 0.1.11, lmdb 3.0.0 (LMDB 0.9.36,
32 KiB pages), SQLite 3.53.1. Ingest and opening a store at commit a4ab3e0 of the `dev` branch, the
rest at _pending_.

## How we measured

### The systems

| System | Setup |
|---|---|
| `blobhoard` | Defaults; `StreamDataset` with chunk and with exact shuffle, `Store.get`, `Writer.put_many` |
| Loose files | One file per object, 1000 to a directory; a `Dataset` that opens each file |
| WebDataset | Uncompressed tar shards in random order, then a shuffle buffer; `wids` over the list of shards for random reads |
| LMDB | One environment, loaded in key order; a `Dataset` over read-only transactions |
| SQLite | One database with the objects in a blob column; a `Dataset` that selects by key |

Each is meant to be what an experienced user would write. We followed the advice in its
documentation, and where that leaves a choice, we measured the options first (see
[Other settings we tried](#other-settings-we-tried)). The settings are the fields of the classes in
`systems.py`, and every result records them. All loaders use PyTorch's default `prefetch_factor` of 2.

### The data

Each dataset holds 120 GB. Object sizes follow a log-normal distribution with the same spread
(standard deviation of log(size) 0.5) and differ only in the median.

| Dataset | Median | Middle 90% | Largest | Objects |
|---|---|---|---|---|
| `32k` | 32 KiB | 14-73 KiB | 0.4 MiB | 3,200,000 |
| `256k` | 256 KiB | 113-584 KiB | 2.6 MiB | 404,000 |
| `2m` | 2 MiB | 0.9-4.6 MiB | 17 MiB | 50,500 |
| `16m` | 16 MiB | 7-36 MiB | 106 MiB | 6,300 |
| `128m` | 128 MiB | 56-292 MiB | 640 MiB | 789 |

Sizes are positive and vary by factors, so one log-normal shape fits every median, where a normal
distribution this wide would produce negative sizes. A spread of 0.5 is close to the MLPerf
Storage UNet3D workload (0.44 when fitted as a log-normal) and keeps the middle 90% of neighbouring
datasets apart. Sizes are taken at evenly spaced quantiles and then shuffled, so every dataset has
exactly this shape at any scale. The contents come from `tests/synthetic.py`, a mix of random,
structured and text bytes. Every system is fed from one memory-mapped file of the objects' bytes
(`data.py`), so an ingest measures the system and not the source.

### The procedure

- **Cold** runs start with the data out of the page cache and the file system's cached metadata
  dropped (`metadata_cache.py`, which needs root; without it, systems with many files are favoured,
  because opening a file then costs no disk access).
- **Streams** are one shuffled pass through a `DataLoader` with 0, 8, 16 or 32 workers. The first
  10 s are ignored (on the machine below, every system reached full speed within 4 s with 32
  workers); the bytes that arrive are then counted for 30 s, or until 90% of the dataset has
  arrived, since at the very end a system only hands out what it has read ahead. A stream measured
  for less than 5 s gives no number. Batches hold 32 objects, or about 64 MiB of large ones.
- **Random reads** are up to 1,000 whole objects per run, never the same object twice when cold, or
  4 KiB at random offsets of `2m`, with 1 and 8 reader processes. The figures show the mean time per
  read, because `wids` scans a shard's headers when it first opens it, which a median hides.
- **Ingest** stores a fifth of `256k` and `2m` with 1 and 8 workers, where the system supports more
  than one, including the final flush to disk.
- **Start-up** is `blobhoard` only: opening a store and reading one object by key, for 10^4, 10^6 and
  10^8 objects. `synthetic_store.py` makes the large stores with complete indexes and catalogs and
  shards that are sparse files.
- **System calls** of 1,000 random reads, including opening the store, are counted with `strace`.
- Every measurement runs in a fresh process. Runs of a case are interleaved with the other systems',
  with a different seed each: 5 runs, 3 for ingest. Tables give the median and, in brackets, the
  range of the runs. We call a system faster only where the ranges do not overlap.

### The machine

2 x Intel Xeon Gold 6544Y (64 CPUs), 504 GiB of memory, Linux 6.1, ext4 on one 3.84 TB NVMe SSD,
Python 3.13.9, PyTorch 2.15 (CPU), webdataset 1.0.2, wids 0.1.11, lmdb 3.0.0 (LMDB 0.9.36), SQLite
3.51.0, commit 5ad758a of the `dev` branch. All 1,043 measurements succeeded, and no stream was too
short to measure. The machine is shared. A monitor recorded its load throughout; a nightly backup
overlapped a few runs of `2m` and `128m`, never more than one run of a case, and those runs are in
line with the others. Compression was not measured.

### Other settings we tried

Before the final run, a short one compared other settings on `2m` and `256k` with 8 and 32 workers,
shuffled, two runs each. Nothing was better overall, so the defaults in `systems.py` stayed.

| Setting tried | Result, against the setting used |
|---|---|
| `prefetch_factor` 4 instead of 2, 32 workers (`2m` / `256k`) | loose files +22% / +14%, LMDB +5% / +36%, SQLite +2% / +16%, WebDataset -1% / +2%; -1% to +7% with 8 workers. Not used: PyTorch's default applies to every system alike. |
| WebDataset, shuffle buffer 1 GiB instead of 256 MiB | +22% / +12% with 32 workers, -10% / -8% with 8; 43 GB of memory instead of 16 |
| WebDataset, shuffle buffer 64 MiB | -4% to +4% |
| WebDataset, shards a quarter instead of half the size | streams with 32 workers -6% / -1%; random reads with 8 readers +16% / +10% |
| WebDataset, shards of the full size | streams with 32 workers -4% / -5% |
| WebDataset, read buffer 1 or 8 MiB | -3% to 0% |
| `wids`, 32 open shards instead of 128 | random reads 3% to 68% slower |
| LMDB without read-ahead | streams 2 to 9 times slower, random reads 3 to 8 times slower |
| SQLite, 64 KiB pages instead of 16 KiB | streams -24% to +5%, random reads -7% to +9% |
| SQLite, 4 KiB pages | streams -2% to +7%, random reads -8% to +1% |

## Run it yourself

The benchmark is the same on every machine: cases, sizes and settings are not adapted to the
hardware. It needs Linux, `strace`, and about 750 GB of free space on the disk to measure.

1. Install the dependencies with `uv sync --group benchmarks`, and check the harness with
   `(cd benchmarks && uv run --group benchmarks pytest -q .)`.
2. Choose a directory `<root>` on the disk to measure. As root, in a terminal of its own, start the
   helper that drops cached metadata, `sudo python3 -I benchmarks/metadata_cache.py serve <root>`
   (its docstring says exactly what it does), and check it with
   `python benchmarks/metadata_cache.py check <root>`.
3. Run a short pass at 1% of the data to see that everything works:
   `run.py --root <root> --scale 0.01 --warm-up 0 --repetitions 1`.
4. Commit or stash your changes, since results record the commit and whether the tree was clean.
   Then `run.py --root <root> --out <file>` measures everything. Started again with the same
   `--out`, it continues where it stopped.
5. `report.py <file>` prints the tables, and `figures.py --out <directory> <file>` draws the figures.

If streams are reported as too short (faster than about 6,900 MiB/s), repeat those cases for all
systems with a shorter warm-up into the same file, for example
`run.py --root <root> --out <file> --suite stream --dataset 2m --only workers=32 --warm-up 5`; the
report then uses only the new runs. `run.py --help` lists the other options, such as `--set` to try
other settings of a system.

| File | Contents |
|---|---|
| `run.py` | The cases, and running them |
| `systems.py` | The five systems behind one interface, with their settings |
| `data.py` | The datasets |
| `measure.py` | The machine description, and the cost of a piece of work (time, CPU, disk, memory) |
| `metadata_cache.py` | The root helper that drops cached file metadata |
| `synthetic_store.py` | Large stores for the start-up benchmark, in little disk space |
| `results.py`, `report.py`, `figures.py` | Reading result files, tables and figures |
| `test_*.py` | Tests of the harness |

## Every number

Streams. MiB/s, CPU seconds per GiB delivered, peak memory of the loader and its workers, seconds to the first object, and bytes read from disk per byte delivered.

`32k`, shuffled, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 2154 [2080-2357] | 4.51 [3.24-5.38] | 7082 [7060-7098] | 0.43 [0.41-0.67] | 1.11 [1.10-1.11] |
| blobhoard, exact | 1078 [1044-1089] | 8.45 [8.36-8.77] | 2825 [2822-2828] | 0.19 [0.16-0.21] | 1.18 [1.18-1.19] |
| loose files | 1344 [1238-1475] | 1.86 [1.47-2.09] | 2595 [2594-2596] | 0.15 [0.15-0.16] | 1.07 [1.07-1.07] |
| WebDataset | 2162 [2146-2248] | 3.73 [3.58-3.75] | 4611 [4609-4614] | 0.04 [0.04-0.07] | 1.07 [1.07-1.07] |
| LMDB | 836 [813-971] | 4.63 [3.48-4.75] | 2555 [2553-2557] | 0.15 [0.15-0.22] | 3.14 [2.87-3.19] |
| SQLite | 856 [837-947] | 3.52 [2.66-3.75] | 3073 [3072-3076] | 0.19 [0.14-0.20] | 1.85 [1.83-1.86] |

`256k`, shuffled, 0 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 2731 [2352-3030] | 1.43 [1.14-1.57] | 586 [559-630] | 0.12 [0.11-0.15] | 1.01 [1.01-1.02] |
| blobhoard, exact | 989 [955-1249] | 1.92 [1.33-2.27] | 67 [62-75] | 0.13 [0.12-0.18] | 1.17 [1.16-1.18] |
| loose files | 1670 [1613-1751] | 0.78 [0.65-0.87] | 34 [33-35] | 0.02 [0.02-0.03] | 1.01 [1.01-1.01] |
| WebDataset | 1155 [1093-1182] | 0.85 [0.82-0.90] | 305 [303-307] | 0.06 [0.05-0.08] | 1.01 [1.01-1.01] |
| LMDB | 1146 [1132-1278] | 1.44 [0.99-1.47] | 34 [32-36] | 0.03 [0.02-0.03] | 1.52 [1.48-1.52] |
| SQLite | 1160 [1070-1188] | 1.35 [1.20-1.68] | 315 [314-316] | 0.03 [0.02-0.03] | 1.37 [1.36-1.39] |

`256k`, shuffled, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 4427 [3112-5882] | 4.06 [2.18-6.33] | 5764 [5647-5878] | 0.47 [0.39-0.80] | 1.05 [1.04-1.05] |
| blobhoard, exact | 2867 [2499-3671] | 5.51 [3.73-6.80] | 1628 [1611-1629] | 0.11 [0.08-0.12] | 1.04 [1.04-1.05] |
| loose files | 3082 [2972-3096] | 0.62 [0.61-0.74] | 1448 [1428-1450] | 0.09 [0.09-0.11] | 1.01 [1.01-1.01] |
| WebDataset | 2815 [2708-2866] | 1.83 [1.76-1.93] | 3736 [3718-3749] | 0.17 [0.16-0.18] | 1.03 [1.03-1.03] |
| LMDB | 2649 [2362-2874] | 1.37 [1.12-1.85] | 1422 [1421-1428] | 0.12 [0.09-0.13] | 1.13 [1.08-1.19] |
| SQLite | 2155 [2109-2506] | 1.96 [1.11-2.01] | 1951 [1950-1953] | 0.09 [0.09-0.13] | 1.17 [1.12-1.19] |

`256k`, shuffled, 16 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 4787 [4620-5196] | 7.09 [5.22-7.27] | 11408 [11292-11520] | 1.02 [0.87-1.08] | 1.08 [1.07-1.08] |
| blobhoard, exact | 3292 [2531-4614] | 9.80 [4.48-12.50] | 3186 [3169-3189] | 0.19 [0.18-0.22] | 1.04 [1.04-1.05] |
| loose files | 4314 [3342-4506] | 0.78 [0.58-1.56] | 2884 [2884-2889] | 0.16 [0.14-0.19] | 1.01 [1.01-1.01] |
| WebDataset | 4437 [4336-4596] | 2.14 [2.06-2.26] | 7463 [7414-7474] | 0.25 [0.23-0.27] | 1.05 [1.05-1.05] |
| LMDB | 3414 [3093-3678] | 3.15 [2.77-4.06] | 2824 [2790-2828] | 0.21 [0.18-0.21] | 1.08 [1.08-1.08] |
| SQLite | 3086 [2815-3526] | 3.59 [2.66-4.50] | 3884 [3852-3887] | 0.18 [0.15-0.21] | 1.07 [1.07-1.07] |

`256k`, shuffled, 32 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 5455 [5359-5602] | 6.32 [4.79-6.69] | 22577 [21861-23220] | 1.82 [1.73-1.87] | 1.11 [1.11-1.11] |
| blobhoard, exact | 3748 [3592-4385] | 11.86 [9.45-12.93] | 6297 [6269-6312] | 0.27 [0.21-0.37] | 1.04 [1.04-1.04] |
| loose files | 3813 [2828-4625] | 2.90 [1.45-4.32] | 5756 [5755-5760] | 0.30 [0.23-0.31] | 1.01 [1.01-1.01] |
| WebDataset | 6038 [5968-6116] | 2.46 [2.37-2.52] | 14887 [14806-14894] | 0.40 [0.37-0.42] | 1.05 [1.05-1.05] |
| LMDB | 3186 [2904-3793] | 9.09 [7.18-10.13] | 5639 [5629-5639] | 0.33 [0.27-0.35] | 1.08 [1.08-1.08] |
| SQLite | 3746 [3287-4524] | 6.70 [4.35-8.34] | 7750 [7741-7751] | 0.30 [0.24-0.33] | 1.07 [1.07-1.07] |

`256k`, stored order, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 3908 [3350-4312] | 6.94 [6.11-8.25] | 4161 [4060-4332] | 0.63 [0.40-0.71] | 1.04 [1.04-1.04] |
| loose files | 2887 [2462-2960] | 0.78 [0.75-1.22] | 1432 [1430-1432] | 0.07 [0.05-0.07] | 1.01 [1.01-1.01] |
| WebDataset | 3113 [3100-3149] | 1.52 [1.49-1.53] | 1433 [1429-1434] | 0.07 [0.06-0.08] | 1.01 [1.01-1.01] |

`2m`, shuffled, 0 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 3023 [2746-3799] | 0.93 [0.50-1.07] | 534 [484-540] | 0.13 [0.09-0.15] | 1.01 [1.01-1.01] |
| blobhoard, exact | 2574 [2389-3201] | 1.00 [0.64-1.12] | 94 [93-103] | 0.04 [0.03-0.04] | 1.05 [1.03-1.07] |
| loose files | 3135 [3049-3347] | 0.53 [0.43-0.58] | 79 [77-81] | 0.02 [0.01-0.02] | 1.00 [1.00-1.00] |
| WebDataset | 1261 [1206-1309] | 0.74 [0.72-0.81] | 398 [394-410] | 0.51 [0.31-0.55] | 1.01 [1.01-1.01] |
| LMDB | 1808 [1799-1949] | 0.86 [0.71-0.89] | 58 [52-59] | 0.02 [0.02-0.02] | 1.04 [1.04-1.04] |
| SQLite | 1746 [1696-1937] | 1.02 [0.74-1.06] | 409 [392-441] | 0.02 [0.02-0.04] | 1.03 [1.03-1.03] |

`2m`, shuffled, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 4669 [3499-5936] | 3.12 [1.28-4.91] | 5194 [4819-5437] | 0.41 [0.37-0.62] | 1.05 [1.04-1.05] |
| blobhoard, exact | 6102 [5167-6222] | 1.37 [1.15-2.23] | 2342 [2085-2575] | 0.20 [0.17-0.24] | 1.05 [1.05-1.05] |
| loose files | 4919 [3483-5062] | 0.47 [0.39-1.18] | 1354 [1347-1360] | 0.18 [0.15-0.24] | 1.01 [1.01-1.01] |
| WebDataset | 3161 [3059-3376] | 1.19 [1.00-1.31] | 4230 [4205-4259] | 0.85 [0.78-0.97] | 1.03 [1.02-1.03] |
| LMDB | 3071 [2897-3377] | 1.57 [0.94-1.93] | 1356 [1346-1363] | 0.25 [0.19-0.28] | 1.02 [1.02-1.02] |
| SQLite | 3003 [2761-3336] | 1.62 [1.01-2.22] | 1950 [1941-1956] | 0.22 [0.18-0.24] | 1.02 [1.01-1.02] |

`2m`, shuffled, 16 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 5868 [5549-5924] | 2.08 [1.49-3.75] | 9336 [9253-9730] | 0.83 [0.72-0.98] | 1.09 [1.09-1.09] |
| blobhoard, exact | 6007 [5815-6135] | 2.77 [1.65-3.60] | 4320 [3796-4830] | 0.38 [0.35-0.41] | 1.06 [1.06-1.06] |
| loose files | 4922 [3399-5317] | 1.09 [0.64-2.29] | 2685 [2676-2696] | 0.31 [0.28-0.37] | 1.02 [1.01-1.02] |
| WebDataset | 5029 [4910-5135] | 1.27 [1.22-1.41] | 8309 [8279-8356] | 1.20 [1.12-1.21] | 1.05 [1.05-1.06] |
| LMDB | 3868 [3617-4570] | 3.25 [2.03-3.73] | 2687 [2682-2697] | 0.39 [0.34-0.43] | 1.03 [1.02-1.03] |
| SQLite | 3933 [3421-4198] | 2.99 [2.67-4.09] | 3508 [3488-3522] | 0.32 [0.29-0.40] | 1.02 [1.02-1.03] |

`2m`, shuffled, 32 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 5779 [5695-6075] | 4.25 [1.55-5.38] | 17655 [17434-18227] | 1.58 [1.56-1.82] | 1.11 [1.11-1.11] |
| blobhoard, exact | 6056 [6001-6176] | 2.62 [1.63-4.98] | 7580 [7166-7636] | 0.72 [0.62-0.75] | 1.09 [1.09-1.09] |
| loose files | 5632 [4198-5694] | 0.84 [0.77-2.53] | 5341 [5335-5349] | 0.55 [0.47-0.61] | 1.03 [1.03-1.04] |
| WebDataset | 6522 [6337-6657] | 1.33 [1.26-1.44] | 16308 [16159-16389] | 1.86 [1.79-1.97] | 1.06 [1.06-1.06] |
| LMDB | 5108 [4812-5602] | 5.30 [4.63-5.73] | 5343 [5341-5347] | 0.63 [0.55-0.73] | 1.04 [1.04-1.04] |
| SQLite | 5152 [4192-5485] | 5.21 [4.81-6.87] | 6282 [6210-6302] | 0.54 [0.50-0.73] | 1.04 [1.03-1.04] |

`2m`, stored order, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 4079 [3416-5336] | 5.18 [3.17-6.46] | 4146 [4042-4236] | 0.80 [0.40-0.85] | 1.04 [1.03-1.04] |
| loose files | 4676 [4436-5039] | 0.53 [0.38-0.61] | 1351 [1342-1357] | 0.16 [0.13-0.19] | 1.01 [1.01-1.01] |
| WebDataset | 3235 [3161-3295] | 1.20 [1.08-1.28] | 1574 [1565-1609] | 0.23 [0.20-0.26] | 1.01 [1.01-1.01] |

`16m`, shuffled, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 5988 [4985-6119] | 1.16 [0.99-2.51] | 5932 [5691-6065] | 0.36 [0.31-0.40] | 1.04 [1.04-1.04] |
| blobhoard, exact | 5867 [4270-5950] | 1.23 [1.12-3.52] | 4622 [4507-4684] | 0.25 [0.15-0.27] | 1.03 [1.03-1.04] |
| loose files | 5244 [4291-5392] | 0.79 [0.72-1.08] | 1647 [1622-1670] | 0.16 [0.15-0.17] | 1.01 [1.01-1.01] |
| WebDataset | 3176 [2971-3215] | 1.14 [1.11-1.38] | 5696 [5577-5771] | 0.92 [0.76-0.95] | 1.03 [1.03-1.03] |
| LMDB | 3230 [3021-3403] | 1.22 [0.97-1.62] | 1581 [1570-1609] | 0.24 [0.22-0.29] | 1.01 [1.01-1.01] |
| SQLite | 2856 [2847-3065] | 1.99 [1.70-2.05] | 1981 [1960-2033] | 0.23 [0.19-0.25] | 1.01 [1.01-1.01] |

`128m`, shuffled, 8 workers:

| System | MiB/s | CPU s/GiB | Peak memory MiB | First object s | Disk / delivered |
|---|---|---|---|---|---|
| blobhoard | 4639 [4342-4845] | 0.90 [0.74-1.05] | 4491 [4186-4657] | 0.53 [0.20-0.64] | 1.02 [1.02-1.03] |
| blobhoard, exact | 5095 [4559-5162] | 0.72 [0.63-0.93] | 4292 [4028-4577] | 0.53 [0.43-0.57] | 1.02 [1.02-1.03] |
| loose files | 4672 [4566-5125] | 0.92 [0.74-0.97] | 2535 [2423-2751] | 0.16 [0.13-0.34] | 1.02 [1.01-1.03] |
| WebDataset | 2687 [2168-2803] | 1.33 [1.17-1.69] | 9010 [8610-9238] | 1.24 [0.85-1.54] | 1.05 [1.05-1.07] |
| LMDB | 2796 [2382-2879] | 1.52 [1.31-2.06] | 1931 [1864-2140] | 0.34 [0.16-0.56] | 1.02 [1.01-1.03] |
| SQLite | 2408 [2102-2527] | 1.98 [1.74-2.70] | 3229 [2998-3358] | 0.39 [0.17-0.68] | 1.02 [1.02-1.03] |

Random reads. Mean, median and 90th percentile of the time per read, and bytes read from disk per byte asked for.

`32k`, whole objects, cold, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.694 [0.661-0.904] | 0.686 [0.647-0.901] | 1.007 [0.984-1.390] | 6.33 [6.16-6.35] |
| loose files | 0.483 [0.462-0.618] | 0.499 [0.480-0.644] | 0.636 [0.631-0.771] | 4.21 [3.64-4.72] |
| WebDataset | 654.031 [602.268-725.480] | 823.752 [797.367-902.553] | 1158.345 [1115.909-1209.895] | 19494.31 [18329.31-21773.50] |
| LMDB | 0.670 [0.656-0.844] | 0.650 [0.632-0.842] | 0.922 [0.889-1.089] | 9.30 [9.24-9.36] |
| SQLite | 0.446 [0.419-0.458] | 0.432 [0.408-0.444] | 0.608 [0.567-0.627] | 2.81 [2.73-2.83] |

`32k`, whole objects, cold, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.855 [0.828-0.973] | 0.810 [0.798-0.921] | 1.252 [1.195-1.389] | 6.34 [6.10-6.53] |
| loose files | 0.578 [0.541-0.780] | 0.584 [0.535-0.778] | 0.805 [0.764-1.043] | 3.85 [3.73-4.75] |
| WebDataset | 1617.528 [1545.350-1826.148] | 222.628 [189.618-266.009] | 4322.582 [4285.239-4365.241] | 10788.73 [9785.74-12027.83] |
| LMDB | 0.918 [0.895-0.994] | 0.880 [0.860-0.952] | 1.257 [1.233-1.357] | 9.33 [9.18-9.60] |
| SQLite | 0.525 [0.491-0.559] | 0.512 [0.470-0.534] | 0.730 [0.692-0.759] | 2.80 [2.78-2.83] |

`32k`, whole objects, warm, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.040 [0.026-0.040] | 0.039 [0.025-0.040] | 0.047 [0.030-0.047] | 0.00 [0.00-0.00] |
| loose files | 0.013 [0.009-0.014] | 0.012 [0.009-0.013] | 0.018 [0.013-0.020] | 0.00 [0.00-0.00] |
| WebDataset | 0.010 [0.009-0.016] | 0.009 [0.008-0.014] | 0.014 [0.011-0.023] | 0.00 [0.00-0.00] |
| LMDB | 0.006 [0.005-0.007] | 0.005 [0.004-0.006] | 0.009 [0.007-0.011] | 0.00 [0.00-0.00] |
| SQLite | 0.016 [0.013-0.016] | 0.014 [0.012-0.015] | 0.022 [0.019-0.023] | 0.00 [0.00-0.00] |

`32k`, whole objects, warm, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.046 [0.042-0.053] | 0.043 [0.038-0.048] | 0.060 [0.054-0.074] | 0.00 [0.00-0.00] |
| loose files | 0.016 [0.010-0.017] | 0.015 [0.009-0.015] | 0.024 [0.014-0.024] | 0.00 [0.00-0.00] |
| WebDataset | 0.012 [0.012-0.017] | 0.010 [0.010-0.014] | 0.016 [0.014-0.021] | 0.00 [0.00-0.00] |
| LMDB | 0.006 [0.004-0.007] | 0.005 [0.004-0.006] | 0.009 [0.006-0.010] | 0.00 [0.00-0.00] |
| SQLite | 0.018 [0.013-0.019] | 0.015 [0.011-0.017] | 0.026 [0.018-0.028] | 0.00 [0.00-0.00] |

`256k`, whole objects, cold, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.795 [0.697-0.927] | 0.687 [0.593-0.793] | 1.393 [1.262-1.594] | 1.44 [1.41-1.45] |
| loose files | 0.763 [0.710-0.871] | 0.728 [0.690-0.814] | 1.102 [1.017-1.345] | 1.27 [1.18-1.28] |
| WebDataset | 54.477 [50.750-55.608] | 0.372 [0.356-0.415] | 408.628 [403.743-426.458] | 177.75 [173.90-177.95] |
| LMDB | 1.136 [1.125-1.142] | 1.101 [1.084-1.111] | 1.493 [1.490-1.514] | 2.26 [2.23-2.27] |
| SQLite | 0.928 [0.916-0.934] | 0.867 [0.859-0.879] | 1.278 [1.252-1.299] | 1.66 [1.64-1.66] |

`256k`, whole objects, cold, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 1.228 [1.106-1.504] | 1.024 [0.939-1.119] | 2.079 [1.902-3.366] | 1.42 [1.40-1.44] |
| loose files | 1.083 [0.979-1.185] | 0.986 [0.905-1.151] | 1.726 [1.535-1.794] | 1.25 [1.16-1.28] |
| WebDataset | 202.266 [195.872-215.161] | 28.637 [23.503-30.408] | 1442.325 [1383.382-1536.607] | 175.84 [173.61-181.16] |
| LMDB | 1.728 [1.626-1.950] | 1.652 [1.547-1.884] | 2.441 [2.267-2.704] | 2.25 [2.23-2.29] |
| SQLite | 1.327 [1.238-1.406] | 1.225 [1.150-1.310] | 1.964 [1.900-2.041] | 1.65 [1.64-1.67] |

`256k`, whole objects, warm, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.084 [0.061-0.089] | 0.076 [0.057-0.080] | 0.128 [0.087-0.138] | 0.00 [0.00-0.00] |
| loose files | 0.052 [0.042-0.055] | 0.045 [0.037-0.047] | 0.087 [0.069-0.089] | 0.00 [0.00-0.00] |
| WebDataset | 0.042 [0.040-0.068] | 0.037 [0.035-0.057] | 0.066 [0.062-0.108] | 0.00 [0.00-0.00] |
| LMDB | 0.033 [0.019-0.044] | 0.028 [0.017-0.037] | 0.060 [0.032-0.073] | 0.00 [0.00-0.00] |
| SQLite | 0.079 [0.056-0.089] | 0.066 [0.048-0.073] | 0.133 [0.089-0.157] | 0.00 [0.00-0.00] |

`256k`, whole objects, warm, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.105 [0.077-0.127] | 0.095 [0.069-0.114] | 0.154 [0.115-0.190] | 0.00 [0.00-0.00] |
| loose files | 0.070 [0.042-0.106] | 0.060 [0.037-0.092] | 0.119 [0.067-0.176] | 0.00 [0.00-0.00] |
| WebDataset | 0.058 [0.052-0.060] | 0.048 [0.043-0.049] | 0.095 [0.077-0.099] | 0.00 [0.00-0.00] |
| LMDB | 0.044 [0.025-0.051] | 0.037 [0.020-0.041] | 0.077 [0.043-0.092] | 0.00 [0.00-0.00] |
| SQLite | 0.104 [0.098-0.117] | 0.083 [0.078-0.092] | 0.172 [0.164-0.202] | 0.00 [0.00-0.00] |

`2m`, 4 KiB ranges, cold, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.118 [0.115-0.130] | 0.094 [0.092-0.104] | 0.108 [0.106-0.127] | 3.71 [3.69-3.73] |
| loose files | 0.151 [0.144-0.152] | 0.098 [0.094-0.099] | 0.296 [0.267-0.309] | 5.62 [5.61-5.66] |
| WebDataset | 20.505 [20.466-21.187] | 3.827 [3.709-3.893] | 145.573 [144.848-145.790] | 2179.42 [2171.65-2197.80] |
| LMDB | 4.152 [4.139-4.198] | 3.915 [3.865-3.991] | 6.596 [6.375-6.629] | 650.42 [643.73-668.90] |
| SQLite | 0.334 [0.318-0.341] | 0.324 [0.309-0.332] | 0.425 [0.406-0.435] | 12.55 [12.45-12.64] |

`2m`, 4 KiB ranges, cold, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.160 [0.154-0.168] | 0.105 [0.104-0.113] | 0.163 [0.157-0.171] | 3.70 [3.68-3.70] |
| loose files | 0.180 [0.177-0.183] | 0.107 [0.106-0.108] | 0.387 [0.348-0.415] | 5.64 [5.61-5.66] |
| WebDataset | 30.434 [27.949-31.724] | 7.530 [6.561-7.788] | 180.532 [175.043-193.703] | 2176.75 [2168.52-2192.92] |
| LMDB | 6.004 [5.428-7.004] | 5.465 [4.897-6.332] | 9.753 [8.568-11.060] | 646.87 [638.64-664.03] |
| SQLite | 0.387 [0.382-0.396] | 0.370 [0.367-0.378] | 0.488 [0.485-0.502] | 12.56 [12.49-12.63] |

`2m`, 4 KiB ranges, warm, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.017 [0.014-0.018] | 0.014 [0.013-0.014] | 0.024 [0.018-0.027] | 0.00 [0.00-0.00] |
| loose files | 0.005 [0.004-0.006] | 0.005 [0.004-0.005] | 0.006 [0.005-0.007] | 0.00 [0.00-0.00] |
| WebDataset | 0.256 [0.192-0.268] | 0.220 [0.173-0.236] | 0.429 [0.313-0.466] | 0.00 [0.00-0.00] |
| LMDB | 0.011 [0.011-0.013] | 0.010 [0.010-0.011] | 0.017 [0.016-0.020] | 0.00 [0.00-0.00] |
| SQLite | 0.007 [0.006-0.007] | 0.007 [0.005-0.007] | 0.009 [0.007-0.010] | 0.00 [0.00-0.00] |

`2m`, 4 KiB ranges, warm, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.021 [0.015-0.024] | 0.017 [0.013-0.022] | 0.031 [0.019-0.038] | 0.00 [0.00-0.00] |
| loose files | 0.006 [0.004-0.007] | 0.005 [0.004-0.006] | 0.008 [0.005-0.011] | 0.00 [0.00-0.00] |
| WebDataset | 0.377 [0.265-0.407] | 0.323 [0.224-0.343] | 0.605 [0.429-0.682] | 0.00 [0.00-0.00] |
| LMDB | 0.012 [0.012-0.015] | 0.011 [0.011-0.012] | 0.018 [0.018-0.021] | 0.00 [0.00-0.00] |
| SQLite | 0.009 [0.007-0.009] | 0.008 [0.007-0.008] | 0.012 [0.009-0.012] | 0.00 [0.00-0.00] |

`2m`, whole objects, cold, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 3.054 [2.477-3.276] | 2.684 [2.226-2.858] | 4.670 [3.638-5.243] | 1.33 [1.33-1.33] |
| loose files | 2.571 [2.535-3.006] | 2.371 [2.287-2.679] | 3.935 [3.777-4.737] | 1.01 [1.01-1.01] |
| WebDataset | 20.370 [20.359-20.654] | 3.768 [3.618-3.904] | 143.866 [142.807-145.369] | 3.77 [3.74-3.82] |
| LMDB | 4.452 [4.417-4.485] | 4.139 [4.130-4.226] | 7.163 [6.748-7.252] | 1.13 [1.12-1.13] |
| SQLite | 4.615 [4.112-5.078] | 4.338 [3.777-4.699] | 7.105 [6.532-8.224] | 1.08 [1.08-1.08] |

`2m`, whole objects, cold, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 6.416 [4.804-7.929] | 5.488 [4.413-7.142] | 10.916 [7.183-13.680] | 1.33 [1.32-1.34] |
| loose files | 3.978 [3.810-4.989] | 3.550 [3.497-3.992] | 6.373 [5.819-9.173] | 1.01 [1.01-1.01] |
| WebDataset | 29.486 [27.862-31.253] | 7.135 [6.063-7.849] | 187.672 [173.026-189.668] | 3.81 [3.70-3.86] |
| LMDB | 5.934 [5.496-6.917] | 5.182 [4.919-6.183] | 9.337 [8.458-11.332] | 1.13 [1.12-1.13] |
| SQLite | 5.557 [5.431-6.513] | 4.987 [4.886-5.842] | 8.891 [8.796-10.544] | 1.08 [1.07-1.08] |

`2m`, whole objects, warm, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.339 [0.328-0.428] | 0.305 [0.287-0.369] | 0.551 [0.527-0.696] | 0.00 [0.00-0.00] |
| loose files | 0.305 [0.292-0.351] | 0.272 [0.253-0.304] | 0.519 [0.501-0.574] | 0.00 [0.00-0.00] |
| WebDataset | 0.234 [0.196-0.254] | 0.199 [0.172-0.226] | 0.385 [0.311-0.418] | 0.00 [0.00-0.00] |
| LMDB | 0.224 [0.203-0.235] | 0.192 [0.178-0.197] | 0.383 [0.340-0.403] | 0.00 [0.00-0.00] |
| SQLite | 0.508 [0.461-0.541] | 0.445 [0.408-0.471] | 0.836 [0.752-0.917] | 0.00 [0.00-0.00] |

`2m`, whole objects, warm, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 0.491 [0.394-0.868] | 0.429 [0.332-0.770] | 0.817 [0.655-1.527] | 0.00 [0.00-0.00] |
| loose files | 0.699 [0.436-0.785] | 0.609 [0.368-0.655] | 1.197 [0.743-1.356] | 0.00 [0.00-0.00] |
| WebDataset | 0.406 [0.362-0.420] | 0.343 [0.308-0.352] | 0.673 [0.585-0.695] | 0.00 [0.00-0.00] |
| LMDB | 0.315 [0.272-0.343] | 0.261 [0.231-0.295] | 0.525 [0.449-0.568] | 0.00 [0.00-0.00] |
| SQLite | 0.800 [0.647-0.970] | 0.652 [0.520-0.777] | 1.361 [1.111-1.703] | 0.00 [0.00-0.00] |

`16m`, whole objects, cold, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 16.358 [13.636-16.898] | 14.029 [12.159-14.516] | 25.010 [20.763-33.625] | 1.04 [1.04-1.04] |
| loose files | 15.216 [14.245-16.032] | 13.191 [12.315-13.704] | 23.424 [22.612-31.640] | 1.00 [1.00-1.00] |
| WebDataset | 26.880 [26.247-27.677] | 21.906 [21.358-23.086] | 41.765 [40.611-46.256] | 1.13 [1.13-1.14] |
| LMDB | 22.771 [21.482-23.402] | 19.777 [19.465-20.729] | 35.531 [32.658-40.236] | 1.01 [1.01-1.01] |
| SQLite | 23.568 [20.892-25.416] | 19.971 [18.463-22.231] | 37.975 [33.692-41.733] | 1.01 [1.01-1.01] |

`16m`, whole objects, cold, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 26.661 [25.580-29.653] | 23.473 [21.950-25.204] | 44.199 [42.768-53.665] | 1.04 [1.04-1.04] |
| loose files | 25.218 [23.467-27.429] | 21.917 [20.639-23.881] | 44.562 [38.923-47.519] | 1.00 [1.00-1.00] |
| WebDataset | 45.065 [43.128-45.430] | 41.673 [38.808-43.643] | 74.542 [70.161-75.222] | 1.13 [1.12-1.14] |
| LMDB | 41.822 [38.945-49.936] | 34.945 [34.328-42.135] | 74.202 [65.158-89.414] | 1.01 [1.01-1.01] |
| SQLite | 42.015 [36.971-44.938] | 36.534 [32.800-36.932] | 74.782 [60.582-83.202] | 1.01 [1.01-1.01] |

`16m`, whole objects, warm, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 3.166 [2.280-3.715] | 2.259 [1.663-2.280] | 5.326 [3.190-6.963] | 0.00 [0.00-0.00] |
| loose files | 3.217 [2.352-3.906] | 2.302 [1.758-2.793] | 5.246 [3.444-8.966] | 0.00 [0.00-0.00] |
| WebDataset | 2.175 [2.010-5.908] | 1.397 [1.313-2.449] | 2.720 [2.517-14.231] | 0.00 [0.00-0.00] |
| LMDB | 3.216 [1.768-3.814] | 1.693 [1.209-1.854] | 3.830 [1.948-5.331] | 0.00 [0.00-0.00] |
| SQLite | 4.985 [4.665-5.996] | 3.480 [2.882-3.602] | 7.559 [7.246-13.362] | 0.00 [0.00-0.00] |

`16m`, whole objects, warm, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 4.094 [3.584-6.723] | 3.174 [2.907-5.427] | 7.259 [5.675-13.117] | 0.00 [0.00-0.00] |
| loose files | 5.914 [4.006-7.030] | 4.554 [2.795-5.347] | 9.719 [6.711-14.838] | 0.00 [0.00-0.00] |
| WebDataset | 2.801 [2.745-3.483] | 1.988 [1.612-2.036] | 5.001 [3.876-8.837] | 0.00 [0.00-0.00] |
| LMDB | 2.998 [2.616-3.459] | 1.869 [1.593-2.032] | 4.820 [3.434-9.097] | 0.00 [0.00-0.00] |
| SQLite | 7.413 [5.364-7.987] | 5.044 [4.196-5.430] | 15.957 [9.512-17.604] | 0.00 [0.00-0.00] |

`128m`, whole objects, cold, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 108.793 [86.563-129.982] | 92.834 [77.279-118.079] | 159.986 [128.837-211.538] | 1.00 [1.00-1.00] |
| loose files | 120.398 [87.654-127.447] | 102.741 [78.103-113.656] | 173.307 [134.161-206.487] | 1.00 [1.00-1.00] |
| WebDataset | 127.253 [95.742-149.249] | 111.136 [81.956-132.623] | 185.853 [152.203-272.716] | 1.01 [1.00-1.01] |
| LMDB | 128.053 [118.417-148.868] | 114.862 [102.928-145.795] | 200.004 [170.598-248.827] | 1.00 [1.00-1.00] |
| SQLite | 161.716 [134.034-171.213] | 146.230 [116.466-159.921] | 256.775 [225.053-277.047] | 1.00 [1.00-1.00] |

`128m`, whole objects, cold, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 211.922 [177.906-223.090] | 183.030 [149.629-212.713] | 310.963 [264.423-429.985] | 1.00 [1.00-1.01] |
| loose files | 199.471 [166.498-247.862] | 183.068 [139.331-207.065] | 315.258 [243.984-484.648] | 1.00 [1.00-1.00] |
| WebDataset | 319.525 [260.495-339.133] | 278.377 [211.660-325.657] | 492.039 [405.104-676.842] | 1.01 [1.00-1.01] |
| LMDB | 357.851 [252.793-380.524] | 301.718 [216.074-333.624] | 519.594 [388.788-746.270] | 1.00 [1.00-1.00] |
| SQLite | 339.288 [275.132-408.712] | 326.907 [237.035-351.441] | 581.190 [435.016-745.673] | 1.00 [1.00-1.00] |

`128m`, whole objects, warm, 1 reader:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 49.890 [37.789-65.751] | 46.121 [32.426-56.838] | 83.642 [53.159-106.898] | 0.00 [0.00-0.00] |
| loose files | 47.358 [38.570-69.577] | 44.636 [32.017-59.366] | 82.982 [62.905-117.655] | 0.00 [0.00-0.00] |
| WebDataset | 39.634 [33.655-70.689] | 38.020 [29.867-59.574] | 68.664 [47.863-149.440] | 0.00 [0.00-0.00] |
| LMDB | 56.085 [45.703-73.389] | 46.311 [41.261-63.028] | 95.520 [78.443-144.192] | 0.00 [0.00-0.00] |
| SQLite | 87.552 [74.672-144.600] | 80.803 [67.496-131.869] | 123.749 [121.964-248.728] | 0.00 [0.00-0.00] |

`128m`, whole objects, warm, 8 readers:

| System | Mean ms | Median ms | p90 ms | Disk / asked |
|---|---|---|---|---|
| blobhoard | 53.756 [47.519-84.733] | 47.447 [37.781-81.777] | 87.004 [81.725-141.078] | 0.00 [0.00-0.00] |
| loose files | 63.462 [58.089-69.204] | 56.525 [54.483-61.104] | 109.344 [91.293-127.592] | 0.00 [0.00-0.00] |
| WebDataset | 45.265 [37.661-45.848] | 38.475 [32.916-46.392] | 69.543 [63.789-83.328] | 0.00 [0.00-0.00] |
| LMDB | 45.015 [35.888-69.916] | 38.916 [31.146-60.042] | 84.432 [55.811-119.469] | 0.00 [0.00-0.00] |
| SQLite | 88.282 [83.027-242.539] | 89.013 [76.352-191.095] | 148.310 [139.100-488.797] | 0.00 [0.00-0.00] |

Ingest. MiB/s including the final flush, CPU seconds per GiB, peak memory, files written, and space used per byte of payload.

| Case | System | MiB/s | CPU s/GiB | Peak memory MiB | Files | Space / payload |
|---|---|---|---|---|---|---|
| `256k`, 1 worker | blobhoard | 625 [625-627] | 1.74 [1.73-1.74] | 69 [69-69] | 30 [30-30] | 1.0084 [1.0084-1.0084] |
| `256k`, 1 worker | loose files | 1237 [1050-1246] | 0.66 [0.65-0.81] | 6 [6-6] | 80795 [80795-80795] | 1.0069 [1.0069-1.0069] |
| `256k`, 1 worker | WebDataset | 893 [782-911] | 0.99 [0.98-1.16] | 8 [8-8] | 49 [49-49] | 1.0060 [1.0060-1.0060] |
| `256k`, 1 worker | LMDB | 950 [939-954] | 1.21 [1.20-1.22] | 4 [4-6] | 2 [2-2] | 1.0070 [1.0070-1.0070] |
| `256k`, 1 worker | SQLite | 942 [901-942] | 0.93 [0.93-0.99] | 275 [271-275] | 1 [1-1] | 1.0104 [1.0104-1.0104] |
| `256k`, 8 workers | blobhoard | 357 [356-357] | 9.93 [9.93-9.95] | 80 [80-81] | 30 [30-30] | 1.0084 [1.0084-1.0084] |
| `256k`, 8 workers | loose files | 2608 [2558-2683] | 1.14 [0.98-1.14] | 6 [6-6] | 80795 [80795-80795] | 1.0069 [1.0069-1.0069] |
| `256k`, 8 workers | WebDataset | 2359 [2325-2395] | 1.51 [1.43-1.55] | 1288 [1288-1288] | 49 [49-49] | 1.0060 [1.0060-1.0060] |
| `2m`, 1 worker | blobhoard | 628 [625-639] | 1.73 [1.66-1.75] | 11 [4-11] | 35 [35-35] | 1.0011 [1.0011-1.0011] |
| `2m`, 1 worker | loose files | 1270 [1252-1328] | 0.63 [0.58-0.64] | 4 [4-4] | 10099 [10099-10099] | 1.0009 [1.0009-1.0009] |
| `2m`, 1 worker | WebDataset | 1030 [1010-1044] | 0.83 [0.82-0.86] | 19 [19-19] | 49 [49-49] | 1.0008 [1.0008-1.0008] |
| `2m`, 1 worker | LMDB | 1012 [890-1073] | 1.09 [1.05-1.29] | 4 [4-6] | 2 [2-2] | 1.0009 [1.0009-1.0009] |
| `2m`, 1 worker | SQLite | 931 [920-933] | 0.94 [0.94-0.97] | 294 [294-294] | 1 [1-1] | 1.0018 [1.0018-1.0018] |
| `2m`, 8 workers | blobhoard | 636 [632-638] | 6.42 [6.42-6.42] | 15 [15-15] | 35 [35-35] | 1.0011 [1.0011-1.0011] |
| `2m`, 8 workers | loose files | 2913 [2846-3032] | 0.94 [0.93-0.96] | 4 [4-4] | 10099 [10099-10099] | 1.0009 [1.0009-1.0009] |
| `2m`, 8 workers | WebDataset | 2650 [2490-2692] | 1.12 [1.12-1.13] | 1326 [1325-1330] | 49 [49-49] | 1.0008 [1.0008-1.0008] |
