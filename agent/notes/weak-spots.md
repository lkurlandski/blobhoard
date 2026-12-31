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

**Earlier proposal (before the test on Lustre; a record, not decided):** hints and a small pool of threads, kept for the life of the store. By these numbers it would lose little or nothing when cold (CephFS, 256 KiB: 69 against 64-66 ms), cost about
0.4 ms per batch when small objects are cached, and should reach the speed of threads on Lustre, which is not tested. #115 rejected
threads because they cost about 6 ms per batch on the workstation; here a pool that already exists costs about 0.4 ms. To check
before deciding: `ways.py` on the workstation and on cluster B. More `prefetch_threads` did not clearly speed up subsets.

**Other costs, for the design:** `get_many` promises that only one object at a time is in memory. With threads, several finished objects
wait for their turn, so their bytes need a limit, and very large objects should still be read one at a time. The pool also has to be
closed with the store and to work after a fork (`DataLoader` workers). `MapDataset.__getitems__` reads the same way.

### Lustre: threads help, hints do not (2026-12-31)

`weak-spots/head_node.py` on cluster B's head node (x86), at a scale of 1, three runs (raw output:
`weak-spots/lustre-2026-12-31/`). Cold batches of 32, median ms per batch:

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
  256 KiB); not measured per way of reading. The node is shared, and the servers may have had the data in memory. Single process only.
- The runs used at most 0.3 GB of memory. The test stores are deleted.

### Discussion with the user (2026-12-31): nothing decided

The user ended this discussion because the proposals had become poor, and wants a fresh session to review the work and work out the next steps.
The ideas below are a record, not a recommendation. Nothing is implemented, no batch job was submitted, and `decisions.md` has no entry.

**What the user said**
- "Roughly" approved the first two points of the first proposal: (1) `get_many` keeps its hints and a pool of 8 threads that lives as long as
  the store reads the objects; (2) results stay in order, without a new parameter or dependency. In the same message the user asked whether
  hints or threads should be controllable through the API, perhaps with a default chosen by detecting the file system.
- The memory promise ("only one object at a time") may be relaxed: most users have much memory and care about speed. Arguments could
  let the others limit it.
- Small objects that are already in memory are an unlikely case for the intended uses.
- Suspects that even a few `DataLoader` workers make threads largely redundant, and asked, as devil's advocate, whether threads are then
  worth adding at all.
- If `MapDataset` used threads, or left them out, without the user being able to control their number, that would be unacceptable.
- Different defaults for the same setting in different places of the API are usually a bad choice.
- Has not answered the requests to submit a batch job, so none is approved.

**What was proposed, in order**
- Memory limited by `prefetch_bytes`, larger objects read alone; later a default of 256 instead of 64 MiB. 256 MiB was never measured.
- An argument `threads=8` for `get_many` (0: as now), and no detection of the file system.
- `MapDataset` left without threads; the user objected.
- `prefetch_threads` as the name, 8 in `get_many` and 0 in `MapDataset`, with 256 and 64 MiB; the user objected to the different defaults.
- A batch job on one Arm node comparing numbers of threads, `MapDataset` with 0 to 16 workers, larger objects and both memory limits.

**Facts from the code**
- `Store.stream` and `StreamDataset` have `prefetch_threads` (default 4, at least 1) and `prefetch_bytes`. Streams do not use `get_many`.
- `get_many` and `MapDataset` have `prefetch_bytes` (default 64 MiB, 0: no hints) and no argument for threads.
- `MapDataset.__getitems__` does not call `get_many`; both use `Store._read_ahead`. It passes `Item`s to `decode`, which may read only a part.
- Hints put data into the page cache, which the kernel can reclaim. Results of threads would be in the memory of the process.

**Not measured**
- Threads together with several processes or `DataLoader` workers, on any system.
- Lustre from a compute node, without the head node's CPU quota.
- Objects larger than 2 MiB, other memory limits, and numbers of threads other than 8 and 32 on Lustre.
- A pool that stays open on the workstation. #115 measured about 6 ms per batch for threads there.
