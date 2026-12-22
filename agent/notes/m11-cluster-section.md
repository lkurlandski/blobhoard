# Cluster section of benchmarks/README.md, unfinished

Taken out of the file for 0.1.0 (step 2, 2026-12-22). Put it back when the results are in.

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
