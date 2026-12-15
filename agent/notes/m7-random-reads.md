# Milestone 7: random reads (dev-only)

2026-12-15, at 739b48c plus the working tree; ext4 on local NVMe, shared machine (load 5-9). Stores
at 5%. 1000 random objects per run, one reader, 9 interleaved repetitions, a fresh process each.

## Where the time went

A warm 4 KiB read by key took 24 us, about 1 us of it in `pread`. Timed on their own: index search
4.4, catalog 3.8, joining the shard's path with `pathlib` 3.7, decoding the location 2.9 us.

Changed, without effect on the format or the API: one binary search instead of two, digests compared
and the location decoded from the mapped bytes instead of through NumPy scalars, the path as an
f-string, the SQL text built once per file. The catalog (3.4 us, mostly SQLite) is now the largest
step.

## Result (median of the runs' p50, ms)

| case | before | after | loose files |
|---|---|---|---|
| 4 KiB range, warm, 100 KB objects | 0.0263 | 0.0120 | 0.0044 |
| 4 KiB range, warm, `large` | 0.0270 | 0.0115 | 0.0045 |
| whole, warm, 100 KB | 0.0470 | 0.0320 | 0.0282 |
| whole, warm, `large` | 0.3385 | 0.3426 | 0.3489 |
| 4 KiB range, cold, 100 KB | 0.0999 | 0.0829 | 0.0985 |
| 4 KiB range, cold, `large` | 0.0974 | 0.0825 | 0.0991 |
| whole, cold, 100 KB | 0.3886 | 0.3452 | 0.2798 |
| whole, cold, `large` | 2.3831 | 2.3307 | 2.2657 |

Ranges do not overlap for warm 4 KiB reads. They do for whole objects, where `large` shows no
difference. Cached file metadata was not dropped, which favors loose files in the cold rows.

## What is left for cold 100 KB objects

- **Part of the gap is not the library's.** Before the change: library 0.383, the same ranges with a
  bare `pread` 0.316, loose files with a bare `pread` 0.270. With `O_DIRECT`, so without the kernel's
  cache and read-ahead, the shards are still slower (0.295 against 0.236). Not explained; where the
  files lie on the disk is one possibility.
- **Index and catalog page faults are not the cause:** keeping both cached changed nothing (0.398).
- **Read-ahead past the end of an object** is real (1.27 bytes read per byte asked for), but does not
  cost latency. `POSIX_FADV_RANDOM` removes it (1.03) with no gain on 100 KB objects and makes `large`
  about 60% slower (3.9 against 2.5 ms). Dropped.

Not measured after the change: 8 and 64 readers, LMDB and SQLite, CephFS.
