# Milestone 7: profiling and optimizing streaming (dev-only)

2026-12-15, at da1db72 plus the working tree; Python 3.13.9, 2 x Xeon Gold 6544Y, ext4 on local
NVMe, shared machine (load 6-10). Datasets at 5% (about 4 GB each).

## What was slow

- **Allocation, not I/O.** A unit was read into one 64 MiB buffer. The allocator gives buffers of
  that size back to the kernel, so every unit faulted in new pages. Warm cache, one process,
  `large`: raising the allocator's mmap threshold alone cut CPU from 4.0 to 1.9-2.7 s and raised
  throughput from 3.1 to 3.9-6.3 GiB/s.
- **A second copy** in `Item.read`, on the consuming thread: about half of its time on `large`.
- **Two windows at once.** The finished window stayed referenced until the next one had arrived,
  so a worker could exceed the documented `window` + `prefetch_bytes`.

## What was tried (medians of 7, one process, shuffled, MiB/s)

| reads of a unit | large cold | large warm | 100k cold | 100k warm |
|---|---|---|---|---|
| one request, one buffer (as before) | 2576 | 3230 | 2836 | 3037 |
| objects >= 1 MiB alone, rest together | 3125 | 7205 | 2023 | 3208 |
| requests of up to 8 MiB | 2345 | 4637 | 1865 | 2527 |
| one `preadv` into 8 MiB buffers | 2628 | 4057 | 2948 | 4656 |

More requests per unit hurt 100 KB objects. Waiting for the GIL after each read explains only part
of it: a switch interval of 0.2 ms gave 2001 -> 2380 cold and nothing warm. The rest is unexplained.

**Chosen:** decide per unit. One by one if its objects average 1 MiB or more, else one request.

## Result (benchmark harness, cold, medians of 5)

| case | system | MiB/s | first item s | CPU s | peak MiB |
|---|---|---|---|---|---|
| large, shuffled, 8 workers | before | 4142 | 0.503 | 15.5 | 4718 |
| | after | 4927 | 0.409 | 7.6 | 3287 |
| | loose files | 2996 | 0.261 | 6.0 | 1395 |
| large, shuffled, 1 process | before | 2080 | 0.115 | 6.4 | 657 |
| | after | 2997 | 0.113 | 3.9 | 425 |
| | loose files | 2411 | 0.011 | 3.5 | 139 |
| 100k, shuffled, 8 workers | before | 2859 | 0.486 | 16.0 | 4773 |
| | after | 3088 | 0.493 | 15.3 | 4702 |
| | loose files | 2095 | 0.055 | 6.0 | 1262 |
| 100k, shuffled, 1 process | before | 1908 | 0.145 | 7.4 | 595 |
| | after | 1859 | 0.147 | 7.9 | 514 |
| | loose files | 1038 | 0.010 | 5.6 | 18 |

Ranges overlap in most rows (the machine was busy); the gains on `large` in memory and CPU are far
outside them. About 1.3 GB of every 8-worker peak is the worker processes themselves.

## What is left

- **Memory with 100 KB objects** (4.7 GB): a unit's buffer lives until its last object is used, so
  a window is held whole. Only a smaller `window` or `prefetch_bytes` lowers it.
  `prefetch_bytes=64 MiB`: 3.8 GB but 2323 instead of 3088 MiB/s.
- **Time to first item** (0.4-0.5 s, 8 workers): the first window of every worker is 2 GiB in
  total, which is what the disk delivers in that time. It is paid once per epoch. In stored order
  `prefetch_bytes=64 MiB` halves it (0.40 -> 0.21 s) because less is read ahead.
- **Parallel filesystem:** units of large objects are now several consecutive reads instead of one
  of 64 MiB. That should suit client read-ahead, but has to be measured there: compare the rule
  with one request per unit (`stream.ALONE` set very high) on `large`, cold, with 1 and 8 workers.

## User's answers (2026-12-15)

- The rule is accepted for now; confirming it on the cluster is required (#79).
- Memory at this scale is not a big concern: take easy wins, add no complexity for it.
- Time to the first item does not matter in practice; let streaming benchmarks warm up instead.
