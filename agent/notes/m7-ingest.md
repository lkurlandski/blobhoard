# Milestone 7: ingest (2026-12-15)

Workstation (64 CPUs, `schedutil` governor, 0.8-3.6 GHz, local NVMe), 5% scale (about 4 GB), at
commit 683b79a, medians of 3 runs. Another user's job and an `rsync` were running.

## Baseline (`run.py --suite ingest parts`), MiB/s, including the final flush

| System | 100 KB, 1 worker | 100 KB, 8 | `large`, 1 | `large`, 8 |
|---|---|---|---|---|
| blobhoard | 411 | **253** | 521 | 609 |
| loose files | 966 | 2039 | 1199 | 2396 |
| WebDataset | 726 | 1887 | 683 | 2349 |
| LMDB | 706 | - | 686 | - |
| SQLite | 792 | - | 767 | - |

Alone, on one thread: SHA-256 1411-1692 MiB/s, CRC-32 2433-2877, plain writing 996-1190.

## Why 8 threads are slower than 1 on 100 KB objects

- Not the GIL's switch interval: 50 us, 5 ms and 100 ms give the same result.
- CPU time rises from about 8 to 40 s, in every step alike, also in SHA-256 (3 -> 12 s). On their
  own, hashing, CRC-32 and writing scale to 8 threads at little or no extra CPU.
- The same 8 threads restricted to 4 CPUs: 15.6 -> 4.8 s (one run each).
- The clock of the busy CPUs, whole machine, falls from about 2300 to 1350 MHz.

Explanation: each object is its own task of well under a millisecond, so threads sleep and wake
about 10 times per object on many CPUs that are each nearly idle, and the governor keeps those at a
low clock. The calling thread is slowed down as well. The clock is the best explanation, not a
proven one: the measured clock includes other users. Machines with a fixed clock may not show it.

## Prototype: tasks of several consecutive objects (`agent/scratch/ingest_batches.py`)

Put and commit, MiB/s (no final `syncfs`, so not comparable with the table above):

| Threads, MiB per task | 100 KB | `large` |
|---|---|---|
| 1, as now | 437 | 522 |
| 8, as now | 261 | 611 |
| 2, 4 MiB | **645** | 835 |
| 4, 4 MiB | 524 (484-747) | **1109** |
| 8, 1 MiB | 372 | 649 |
| 8, 4 MiB | 404 | 827 |
| 8, 16 MiB | 434 | 1088 |

Finishing the shards in 8 threads made no difference to the commit here (0.5-1.5 s either way).
It is meant for parallel file systems, where `fsync` was 12.2 of 16.6 s; not measured there yet.

The prototype leaves out key conflicts inside a batch, `commit_every`, errors part-way and tar
sources.

**Decision (#82):** no grouping. Parallel flushing is to be tried on the cluster.

## Seen on the way: streaming 42 GB with 8 workers

`large` at 50%, cold, medians of 2 runs (`stream-steady-check.jsonl`):

| Order | System | MiB/s | CPU s |
|---|---|---|---|
| shuffled | blobhoard | 4567 (4166-4968) | 122 |
| shuffled | loose files | 3672 (3461-3883) | 48 |
| stored | blobhoard | 3768 (3678-3858) | 209 |
| stored | loose files | 3912 (3628-4196) | 41 |

At 5% (4.2 GB, 3 runs), blobhoard reached 5150 shuffled and 5237 stored, loose files 4683 and 4368.
Explained in `m7-streaming-cpu.md`. Blobhoard's CPU time grew faster than the data. One of the three stored runs at 5%
shows the same without more data: 20.2 s of CPU instead of 4.5-5.0, and 2570 instead of about 5250 MiB/s.
The machine's load was higher during the 42 GB run (10-23 against 3-6 before each case).
