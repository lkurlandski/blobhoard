# Milestone 7: first results on a parallel filesystem (dev-only)

2026-12-15, on branch `cluster` from 772b9e6. One interactive allocation on one node. Sections 1-5
measure the library as it was; section 8 has what changed afterwards. Host, user and site names are left out on purpose.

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

## 6. Proposals and the user's answers (2026-12-15)

1. **#79: keep the rule and announce the objects first.** Approved, if it does no harm on local NVMe
   and with 100 KB objects. Implemented (#80); see section 8. The NVMe check is still to do.
2. **Ingest: start flushing shards before the end, or flush them in parallel.** Stays in Milestone 7,
   after the work on reading.
3. **Give the tar reader a fixed buffer** of 64 KiB and correct the three other tests. Approved and
   done: the suite passes on CephFS (535 passed, 9 skipped).
4. **Before the overnight run** (not discussed yet): fresh copies for cold random reads, received
   network bytes instead of "disk/asked", and longer streams for 8 workers.

## 7. Open

- Two nodes: locking, links, and a commit read from another node.
- Random reads against the baselines: not run here, for the reason in section 3.
- Lustre and GPFS: CephFS says nothing certain about either.
- Sparse selections through a loader: run in one process only (section 8).

## 8. The hint as implemented (#80)

Section 4 announced a whole unit with one call. The library announces **each object** instead:

- Linux may cut one call off at the read-ahead size. On this node's local disk, a call for 64 MiB
  fetched 4 MiB, while 16 calls of 4 MiB fetched all 64. CephFS has no such limit.
- A call for the whole unit would also fetch the unselected gaps of a sparse selection.

Fresh copies, interleaved; median and range in MiB/s. "Wins" compares with no hint in the same
repetition.

| Dataset | Workers | Runs | No hint | Per object (library) | Wins | Per unit |
|---|---|---|---|---|---|---|
| `large` | 1 | 7 | 1960 [1753-2173] | **3607** [2537-4276] | 7 of 7 | 4249 [3645-4950] |
| `large` | 8 | 7 | 8814 [7360-12318] | 9988 [7829-12128] | 4 of 7 | 10648 [6847-13101] |
| 100 KB | 1 | 9 | 3033 [2532-4191] | 3407 [2139-4326] | 4 of 9 | |
| 100 KB | 8 | 9 | 8249 [4433-10065] | 8270 [5484-10274] | 6 of 9 | |

- CPU time is unchanged (1.20 against 1.15 s on `large`, 1 worker).
- 100 KB objects are read with one request and never announced, so those two columns run the same
  reads: their differences show the noise.
- One run each of the baselines with 100 KB objects (3.9 GB): loose files 12 MiB/s with 1 worker and
  199 with 8, WebDataset 500 and 2538.

### Checked on the workstation's NVMe disk: #80 does harm with few workers

2026-12-15, ext4, shared machine (load 6-16), `large` at 10%, 7 interleaved repetitions; median and
range in MiB/s. "Wins" compares with no hint in the same repetition.

| Workers | No hint | Per object (library) | Wins | Per unit | Wins | One request | Wins |
|---|---|---|---|---|---|---|---|
| 0 | 3290 [3092-3682] | 2893 [2807-3465] | 0 of 7 | 3250 [3148-3530] | 3 of 7 | 2505 [2285-2750] | 0 of 7 |
| 1 | 3212 [3176-3689] | 2905 [2762-3018] | 0 of 7 | 3283 [3111-3670] | 3 of 7 | 2582 [2287-3347] | 0 of 7 |
| 8 | 5315 [5232-5499] | 5173 [3776-5269] | 0 of 7 | 5346 [5217-5387] | 3 of 7 | 5333 [5280-5378] | 4 of 7 |

An earlier run of the first two on a busier machine agrees for 0 and 1 workers (10% slower, 1 win of
7 each) and shows nothing with 8 (3 of 7). One hint per unit does no harm here and was the faster
form on CephFS. A likely reason, not tested: this disk's read-ahead is 128 KiB, so one call for a
unit is cut off early and does almost nothing. Proposed as #81.

### #81 as implemented, on the same disk

One hint per run of members without a gap above 1 MiB. Same setting, median and range in MiB/s.

| Selected | Workers | Runs | No hint | Per run (library) | Wins | Per object (#80) | Wins |
|---|---|---|---|---|---|---|---|
| all | 0 | 9 | 3264 [3018-3386] | 3236 [3043-3769] | 3 of 9 | 2837 [2696-3277] | 0 of 9 |
| all | 1 | 9 | 3137 [3069-3319] | 3184 [3042-3288] | 5 of 9 | 2812 [2733-3130] | 0 of 9 |
| all | 8 | 9 | 5361 [5212-5447] | 5308 [4859-5360] | 1 of 9 | 5144 [4968-5186] | 0 of 9 |
| random 50% | 0 | 11 | 2655 [2472-3146] | 2721 [2515-2971] | 6 of 11 | 2482 [2208-2749] | 0 of 11 |
| random 10% | 0 | 11 | 1785 [1586-2070] | 1821 [1603-2099] | 7 of 11 | 1758 [1584-2018] | 5 of 11 |

- With 8 workers the library lost 8 of 9 times, by 1.5% in the median of the paired ratios. After the
  first quarter of the bytes the two are equal (7595 and 7597), so the loss is in the start-up.
- Sparse selections were run in one process only.

Command (`repeated` is enough, a local disk has no servers that cache): `uv run --group benchmarks python benchmarks/units.py --root <root> --condition repeated
--repetitions 7 --workers 0 1 8 --variant library unannounced object-announced`; sparse: `--workers 0
--fraction 0.5`

### #81 as implemented, on CephFS

2026-12-15, at 683b79a, same node type and settings as section 4: `large` at 10%, a fresh copy per
measurement, interleaved. **On another file system than the runs above:** same Ceph cluster, stripe
layout and read-ahead, but other metadata servers and another storage pool, because the first one was
full. Compare within this table, not with the earlier ones. The test suite passes there (537 passed,
9 skipped). Median and range in MiB/s; "wins" compares with no hint in the same repetition.

| Selected | Workers | Runs | No hint | Per run (library) | Wins | Per object (#80) | Per unit |
|---|---|---|---|---|---|---|---|
| all | 0 | 9 | 2105 [1359-2374] | **3981** [2877-5162] | 9 of 9 | 3344 [2319-4634] | 3472 [1651-4730] |
| all | 1 | 9 | 2002 [1461-2407] | **3935** [2682-5027] | 9 of 9 | 3210 [1591-4097] | 3563 [1667-4614] |
| all | 8 | 9 | 9766 [6292-10870] | 8812 [5821-12657] | 3 of 9 | 8196 [3389-10527] | 8014 [6220-10955] |
| random 50% | 0 | 11 | 955 [753-1150] | 1847 [1101-2467] | 11 of 11 | 1810 [1391-2505] | 2364 [1293-2830] |
| random 10% | 0 | 11 | 566 [421-692] | 711 [495-940] | 9 of 11 | 696 [497-902] | 736 [497-964] |

- **#81 is confirmed:** about twice as fast as no hints with 0 and 1 workers (median of the paired
  ratios 2.08 and 2.01), 1.88 times with a random half of the objects and 1.28 with a tenth.
- With everything selected, "per run" and "per unit" give the same hints, so the difference between
  those two columns is noise.
- 8 workers: no difference shown. The paired ratios range from 0.58 to 1.86 (median 0.94); after the
  first quarter of the bytes the library won 7 of 9.
- Against #80: won 6 of 9 and 7 of 9 with 0 and 1 workers, no difference shown on sparse selections.
- Sparse selections receive more than they use. Bytes received per byte of payload, medians:

| Selected | No hint | Per run (library) | Per object (#80) | Per unit |
|---|---|---|---|---|
| random 50% | 1.54 | 1.69 | 1.60 | 1.95 |
| random 10% | 1.86 | 2.65 | 2.59 | 4.70 |

The baselines in a separate run, 5 repetitions, everything selected, MiB/s:

| Workers | Library | Loose files | WebDataset |
|---|---|---|---|
| 1 | 3964 [3015-4352] | 228 [204-235] | 436 [375-466] |
| 8 | 10007 [9511-11392] | 2511 [1779-2662] | 3195 [2668-3596] |

## Harness changes on this branch

- `benchmarks/measure.py`: the environment record crashed on ARM. It also records how many CPUs the
  job may use, and leaves out mount options that identify the site.
- `benchmarks/units.py`: the comparisons of sections 4 and 8. Section 4 calls "current" what is
  now `unannounced`, and "announced" what is now `unit-announced`.
