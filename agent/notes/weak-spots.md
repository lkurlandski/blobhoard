# Weak spots of the second benchmark (2026-12-30)

Measured on an Arm node of cluster A, while the user was away. Scripts: `weak-spots/` (paths and variants are hard-coded; only a record).

## Subsets of small objects: fixed (#127)

**Cause.** Where a chunk is sparsely selected, `_fetch` skips gaps above `GAP` (1 MiB) with separate reads. Only objects of 1 MiB or more on
average were announced to the kernel, so small ones waited for a round trip each. A random tenth at 256 KiB leaves gaps of about 2.5 MiB.

**Change.** If a unit has such gaps, its runs are announced as well, in pieces of 128 KiB. Units without gaps are read as before, so full
streams do not change.

Random parts of the objects, cold, MiB/s, medians. Every run on CephFS read other objects; variants took turns.

| Storage | Objects | Part | Workers | Before | After | Runs each |
|---|---|---|---|---|---|---|
| CephFS | 256 KiB | 1/10 | 4 | 273 | 994 | 3 |
| CephFS | 256 KiB | 1/20 | 16 | 646 | 1311 | 6 |
| CephFS | 256 KiB | 1/40 | 2 | 70 | 201 | 6 |
| local NVMe | 256 KiB | 1/10 | 0 | 2616 | 3094 | 9 |
| local NVMe | 256 KiB | 1/10 | 8 | 2754 | 2860 | 9 |
| local NVMe | 256 KiB | 1/100 | 0 | 2210 | 2413 | 9 |
| local NVMe | 32 KiB | 1/100 | 0 | 501 | 673 | 9 |

A full stream (CephFS, 256 KiB, 16 workers): 10147 before, 10867 after, ranges overlap.

- **Pieces matter.** One hint per run is as fast on this node, whose disks have a read-ahead of 4 MiB. Linux cuts a hint off there, and the
  workstation has 128 KiB. Imitated by cutting the hints: 5-9% slower than no hints at 256 KiB.
- Runs on NVMe took 0.1-0.3 s per part, so they are short, but they agree.
- A `GAP` of 256 KiB instead of 1 MiB: no clear gain, not changed.
- **Lustre (cluster B's head node, 2026-12-31):** no difference, as expected. Random tenths at 256 KiB without workers, medians of three runs:
  382, 373, 386 MiB/s before and 393, 359, 391 after; the ranges overlap.
- **Not checked:** the workstation (busy that day).
- The published benchmark still shows version 0.2.0.

## `get_many`: understood, the user decides (concerns #115)

Cold batches of 32 random objects, median ms per batch, own process:

| Storage | Objects | One by one | Hints (now) | 8 threads | 32 threads | Hints and 8 threads |
|---|---|---|---|---|---|---|
| CephFS | 256 KiB | 1002 | 64-66 | 141-162 | 69 | 69 |
| CephFS | 2 MiB | 1260 | 74-79 | 170-178 | 129 | 73 |
| local NVMe | 256 KiB | 5.5 | 2.1 | 2.3 | 2.4 | 2.0 |
| local NVMe, cached | 32 KiB | 0.14 | 0.19 | 0.57 | | 0.61 |
| local NVMe, cached | 256 KiB | 0.79 | 0.85 | 0.62 | | 0.70 |

- **Lustre (cluster B's results):** hints do little there. Raw files at 256 KiB take 32 ms per batch with hints and 5 ms with 8 threads.
  blobhoard, with hints, takes 21 ms. That is the whole difference in the benchmark.
- **CephFS:** hints are already as good as 32 threads. Nothing is gained by fetching differently.
  Raw files take 32 ms per batch in the benchmark, blobhoard 71-77; why is not known.
- **The first batches are slow** in a large cold store, because keys are looked up one by one in a catalog that is not in memory: at 32 KiB
  on CephFS (3.7 million keys) about 500 ms for the first batches, 65-105 ms later.

**Proposal:** hints and a small pool of threads, kept for the life of the store. By these numbers it would lose little or nothing when cold (CephFS, 256 KiB: 69 against 64-66 ms), cost about
0.4 ms per batch when small objects are cached, and should reach the speed of threads on Lustre, which is not tested. #115 rejected
threads because they cost about 6 ms per batch on the workstation; here a pool that already exists costs about 0.4 ms. To check
before deciding: `ways.py` on the workstation and on cluster B. More `prefetch_threads` did not clearly speed up subsets.

**Other costs, for the design:** `get_many` promises that only one object at a time is in memory. With threads, several finished objects
wait for their turn, so their bytes need a limit, and very large objects should still be read one at a time. The pool also has to be
closed with the store and to work after a fork (`DataLoader` workers). `MapDataset.__getitems__` reads the same way.

### Lustre: threads help, hints do not (2026-12-31)

`weak-spots/head_node.py` on cluster B's head node (x86), at a scale of 1, three runs. Cold batches of 32, median ms per batch:

| Way | 256 KiB (25 batches per run) | 2 MiB (8 batches per run) |
|---|---|---|
| one by one | 52, 65, 65 | 192, 188, 187 |
| `get_many` (hints) | 55, 64, 65 | 211, 207, 206 |
| 8 threads | 13, 14, 13 | 88, 63, 65 |
| 32 threads | 33, 17, 24 | 163, 118, 140 |
| hints, 8 threads | 12, 14, 16 | 87, 39, 58 |
| hints, 32 threads | 37, 13, 26 | 75, 135, 67 |

- With hints and 8 threads a median batch takes 1/4 to 1/5 of the time of `get_many` at 256 KiB, and 1/2 to 1/5 at 2 MiB. By total time
  (MiB/s over all batches) the gain is smaller: 2.5 to 3.2 times at 256 KiB, 2.1 to 4.6 times at 2 MiB.
- Hints alone gain nothing. Added to 8 threads they make no clear difference; CephFS needs them.
- 32 threads are not better than 8 here.
- **Limits of this test:** the account may use 2 CPUs and 8 GB on the head node (cgroup), and the kernel paused the process for exceeding the
  CPU quota (11 periods in a run of 9 s at a scale of 0.3). That probably explains at least part of the slow batches with threads (up to 84 ms at
  256 KiB), and is worse for 32 threads. The node is shared, and the servers may have had the data in memory. So the direction is
  certain, the factor is not.
- The runs used at most 0.3 GB of memory. The test stores are deleted.

### Proposed design (not approved; amends #115)

- `get_many` keeps its hints, and 8 threads read the announced objects. Results come in the same order, errors when their turn comes.
- Memory: finished and running reads together hold at most `prefetch_bytes` (64 MiB by default). An object that does not fit is read
  alone by the caller, as now. The promise "only one object at a time is held in memory" changes to this limit.
- `prefetch_bytes=0` uses no threads and behaves as now.
- The pool is made by the first `get_many`, kept for the life of the store, closed with it, and made again after a fork.
- No new parameter and no new dependency.
- Known cost: about 0.4 ms per batch of small cached objects (measured on cluster A's NVMe).

To confirm first: one batch job on an Arm node of cluster B with the same script, where no CPU quota disturbs it. To check when a
machine is idle: cached reads on the workstation.
