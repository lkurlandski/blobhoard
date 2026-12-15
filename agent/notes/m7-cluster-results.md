# Milestone 7: first results on a parallel filesystem (dev-only)

2026-12-15, on branch `cluster` from 772b9e6. One interactive allocation on one node. Library code
was not changed. Host, user and site names are left out on purpose.

## Summary

- **The library is correct on CephFS**, as far as one node can show: hard links, the writer lock and
  SQLite work, also with many processes at once. Four tests fail. None of them is a wrong result, but
  one shows wasted reads.
- **#79 is not confirmed for one process.** One request per unit is about 50% faster there (3384
  against 2219 MiB/s). With 8 workers the two cannot be told apart.
- **A third way was better than both with one worker:** keep the rule, but announce the whole unit to
  the kernel first (`posix_fadvise(WILLNEED)`). 4629 MiB/s, at the CPU cost of the current rule.
- Streaming is ahead of loose files and WebDataset in every case measured.
- **Ingest is 4 to 9 times slower than the baselines**, because shards are fsynced one by one.

## 1. The machine

| | |
|---|---|
| Filesystem | **CephFS**, kernel client (not Lustre or GPFS) |
| Mount options | `rw,nosuid,relatime,ms_mode=crc,rbytes,acl` |
| File layout | 4 MiB objects, stripe unit 4 MiB, stripe count 1 (the defaults) |
| `st_blksize` / read-ahead | **4 MiB** / 8 MiB |
| CPU | Neoverse-V2 (ARM), 72 cores; the job may use 16 |
| Memory | 573 GiB in the node; the job has no enforced limit |
| Page size | **64 KiB** |
| Network | 400 Gbit/s links |
| Software | kernel 6.18, Python 3.13.15, SQLite 3.53.1, torch 2.15.0 (CPU), webdataset 1.0.2 |

Other jobs share the node (load 3-9) and the filesystem, so absolute numbers move between runs.

## 2. Test suite

CephFS: **529 passed, 4 failed**, 9 skipped. Local disk of the same node: 533 passed, 9 skipped. The
four fail on every CephFS run (6 of 6) and never on the local disk (6 of 6). Skipped: `--run-slow`
(the index scale test alone needs 80 GB), `7z` and `bsdtar` (not installed), zstd in `zipfile`.

**Three failures have one cause: `st_blksize` is 4 MiB.** Python sizes the buffer of a plain
`open(path, "rb")` from it, so such a file costs 4 MiB of memory and reads 4 MiB after every seek.
With the default buffer forced to 64 KiB, the three pass on CephFS.

| Test | What happens | Matters? |
|---|---|---|
| `test_ingest::test_skipped_members_of_a_plain_tar_are_not_read` | 4 MiB read per skipped member instead of a header | **Yes, a little:** resuming a tar ingest reads up to 4 MiB per object already stored |
| `test_cli::test_reading_commands_use_flat_memory` | `get --range` peaks at 30 MiB, the limit is 28 | No: a constant 4 MiB |
| `test_shard::test_memory_does_not_grow_with_object_size[True]` | 16.8 MiB, the limit is 16 | No: it is the test's own `open` |

**The fourth is a timing assumption in the test.**
`test_store::test_parallel_put_many_commits_every_n_bytes` expects at least 6 snapshots and gets 5.
Objects in flight when a commit falls due join it, and on slower storage more are in flight (10-17
per commit instead of 10-12). The data is complete and verifies. With one thread the counts are
exact.

**Locking, hard links, SQLite** (an extra stress test, 3 runs, all correct):
- `link(2)`, 12 processes racing for 100 names: exactly 100 winners. Link counts are right afterwards.
- 8 writers with 5 commits each, against 4 readers: 40 objects, 41 snapshots, no lost commit, no
  inconsistent read, no lock left behind, `verify("full")` clean.
- SQLite with its normal POSIX locks (which blobhoard does not use): 160 of 160 increments.
- Median cost, CephFS against local disk: create + fsync 2.2 against 0.16 ms (worst 50 ms),
  `link` 0.19 against 0.015 ms, fsync of a directory 0.48 against 0.04 ms.

**Not tested: two nodes at once.** That needs a second node. It is the case where a parallel
filesystem is most likely to differ, so R6 stays open.

## 3. Are cold reads cold?

- **This node's cache: yes.** `fincore` shows 0 bytes cached after `posix_fadvise(DONTNEED)`, and in
  the runs below the node received 1.01 bytes per payload byte. So nothing came from the local cache,
  and read-ahead wasted nothing.
- **The servers' cache: no, not when data is read again.** First read against the repeats, each time
  with this node's cache empty:

| Random reads, one thread | first p50 | repeat p50 | first p90 | repeat p90 |
|---|---|---|---|---|
| 4 KiB | 0.63 ms | 0.21-0.24 ms | 10.9 ms | 0.28-0.57 ms |
| 100 KiB | 0.85 ms | 0.30-0.33 ms | 14.1 ms | 0.41-0.84 ms |

- Writing a file does not seem to put it in the servers' cache. A copy that was just written and never
  read is therefore a cold input, and section 4 uses one per measurement.
- **The `random` suite would be wrong here:** its repetitions read the same store, so all but the
  first are warm on the servers. It needs fresh copies or objects not read before.
- **The report's "disk/asked" column does not work:** `/proc/self/io` counts no CephFS reads.
- **Metadata stays cached** on the node (the helper that drops it needs root), so opening a file took
  0.01 ms. That favors loose files in every result below.
- One 4 KiB read transfers 64 KiB, because that is the page size.

Throughput ceiling for plain sequential reads of 1 GiB files: 0.7-1.2 GiB/s with 1 thread, 7-8 GiB/s
with 8.

## 4. Decision #79

`large` at 10% (2,500 objects, 8.4 GB, 24 shards), shuffled, cases interleaved at random, a fresh
process each, the same order of objects for both rules. Script: `benchmarks/units.py`.

- *current*: members one by one if they average 1 MiB or more.
- *one request*: `stream.ALONE` set very high.
- *announced*: *current*, after one `posix_fadvise(WILLNEED)` for the whole unit. Not in the library;
  the script patches it in.

**Cold on the servers too** (a fresh copy per measurement; median and range):

| Workers | System | Runs | MiB/s | CPU s | Peak MiB |
|---|---|---|---|---|---|
| 1 | current | 10 | 2219 [1870-2503] | 1.16 | 695 |
| | one request | 10 | 3384 [2708-4342] | 2.11 | 769 |
| | announced | 5 | **4629** [2784-4739] | 1.21 | 767 |
| | loose files | 5 | 294 [244-312] | 1.13 | 216 |
| | WebDataset | 5 | 502 [466-527] | 2.97 | 681 |
| 8 | current | 10 | 10924 [8386-14323] | 1.66 | 4647 |
| | one request | 10 | 11061 [7009-13361] | 2.86 | 5009 |
| | announced | 5 | 9263 [8601-13406] | 1.76 | 4844 |
| | loose files | 5 | 2798 [2412-3050] | 1.23 | 1464 |
| | WebDataset | 5 | 3685 [3510-3826] | 3.56 | 4437 |

**Repeated reads of one copy** (only this node's cache dropped, 7 runs, MiB/s):

| Workers | current | one request | announced |
|---|---|---|---|
| 0 (no loader) | 2748 [1523-3347] | 3734 [2856-4238] | 3866 [2774-5146] |
| 1 | 2680 [1412-3455] | 3669 [2497-4505] | 4603 [3813-5083] |
| 8 | 10927 [9723-16728] | 11482 [9541-13102] | 10276 [7338-13186] |

**Reading the numbers**
- **One worker: clear.** Compared within each repetition, *one request* won 10 of 10 fresh runs, and
  *announced* won 5 of 5 (1.35 to 2.34 times as fast as *current*).
- **Eight workers: no difference shown.** *One request* won 5 of 10 fresh runs, *announced* 3 of 5.
  These runs last under a second, and 20-40% of that passes before the first item. After the first
  quarter of the bytes the medians are 17-19 GiB/s with a range from 9 to 38. That includes data
  prefetched during start-up, so it is not a sustained rate and decides nothing either.
- CPU: *one request* costs about 1.8 times as much as the other two, as on the workstation.
- A likely reason, not tested: a read of 3 MiB keeps less data in flight than one of 64 MiB, which
  costs little on a local disk and a lot over a network.

**Fairness of the baselines.** A loader worker reads loose files with one thread, while blobhoard
prefetches with 4. In one process with 4 threads, loose files reached 1125 MiB/s in the one run made.
WebDataset has the harness's settings, which were not tuned here.

## 5. The small harness run

`large` at 5% (4.2 GB), one repetition, so these are only a first look:

| Ingest, MiB/s | 1 worker | 8 workers |
|---|---|---|
| blobhoard | 382 | 355 |
| loose files | 1649 | 3027 |
| WebDataset | 1509 | 3260 |

A profile of the ingest with one worker: **12.2 of 16.6 s in `fsync`**, SHA-256 2.7 s, CRC-32 1.0 s,
writing 0.5 s. The shards (about 24) are filled side by side and then flushed one after another. The
baselines are flushed at once, by one `syncfs`.

## 6. Proposals (nothing is changed yet)

1. **#79: keep the rule and add the announcement.** It is one system call per unit and the fastest
   with one worker. First check that it does no harm on the local NVMe disk, and with 100 KB objects.
   If it does, the choice is between one request (faster here) and the current rule (less CPU and
   memory).
2. **Ingest: start flushing shards before the end, or flush them in parallel.** The largest gain
   found today, but ingest comes after the reads in your order.
3. **Give the tar reader a fixed buffer** (for example 64 KiB). One argument, and it fixes the only
   real defect among the four tests. The other three need their limits adjusted.
4. **Before the overnight run:** fresh copies for cold random reads, received network bytes instead of
   "disk/asked", and longer streams for 8 workers.

## 7. Open

- Two nodes: locking, links, and a commit read from another node.
- Random reads against the baselines: not run here, for the reason in section 3.
- Lustre and GPFS: CephFS says nothing certain about either.
- 100 KB objects on CephFS.

## Harness changes on this branch

- `benchmarks/measure.py`: the environment record crashed on ARM. It also records how many CPUs the
  job may use, and leaves out mount options that identify the site.
- `benchmarks/units.py`: the comparison of section 4.
