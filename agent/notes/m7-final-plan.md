# Milestone 7: the final benchmarks (2026-12-16)

One simple benchmark, defined without regard to the machine and run unchanged on every system (first a
fresh server and an exclusive cluster node). Priorities: streaming >> random reads >> batched writes.
The harness (`benchmarks/`) implements this note.

## 1. Data

Object sizes follow a **log-normal** distribution. Five datasets of 120 GB each have the same spread
(sigma 0.5) and differ only in the median (user, 2026-12-16). "Middle 90%" and the maximum were computed, not guessed:

| Dataset | Median | Sigma | Middle 90% | Largest | Objects |
|---|---|---|---|---|---|
| `32k` | 32 KiB | 0.5 | 14-73 KiB | 0.4 MiB | 3,200,000 |
| `256k` | 256 KiB | 0.5 | 113-584 KiB | 2.6 MiB | 404,000 |
| `2m` | 2 MiB | 0.5 | 0.9-4.6 MiB | 17 MiB | 50,500 |
| `16m` | 16 MiB | 0.5 | 7-36 MiB | 106 MiB | 6,300 |
| `128m` | 128 MiB | 0.5 | 56-292 MiB | 640 MiB | 789 |

- Why log-normal: sizes are positive and vary by factors, so the same shape fits every median. Normal
  and Laplace distributions are symmetric: with a standard deviation of half the mean, 2-3% of the
  sizes would be negative. A Pareto distribution has its most common size at the minimum, so it has no
  typical object.
- Why sigma 0.5: it is close to the MLPerf Storage UNet3D workload (mean 146.6 MB, standard deviation
  68.3 MB, which is sigma 0.44 as a log-normal). And neighbouring medians are 8 times apart, and the middle 90% of two datasets then do not
  overlap. The mean is 1.13 times the median.
- Sizes are taken at evenly spaced quantiles and then shuffled, not drawn at random. The dataset has
  the stated shape exactly, at any scale and without clipping.
- The proposed 1 GiB point is dropped: 120 GB would hold 99 such objects, too few to measure.
- These replace `lognormal_100k`, `large` and `heavy_tail` (#77).

## 2. How a stream is timed

**Ignore the first 10 s. Then count the bytes that arrive, until 30 s later or until 90% of the dataset
has arrived. The result is bytes / seconds: one number.**

- 10 s (user): with 32 workers every system measured reached its full speed within 4 s and then only
  fluctuated by about 10% (table below). The rest is margin.
- At least 5 s have to be measured, so 120 GB are enough up to about 6,900 MiB/s. Faster streams are
  reported as too short, not as a number. Then that case is measured again for **all** systems with a
  warm-up of 5 s (enough up to about 10,300 MiB/s), and the report uses only the new runs. If that is
  still too short, with a dataset of 256 GiB (user).
- It stops at 90% because at the end a system only hands out what it has already read ahead.
- The time to the first object is reported separately, so the start-up is not hidden.
- The loader's batch is 32 objects, or fewer for large ones (about 64 MiB, at least one object), so that
  bytes arrive steadily.

MiB/s over time, 32 workers, 122 GB of the old `large` dataset (median 2 MiB), shuffled, cold,
workstation NVMe, means of 3 runs (measured with the old harness):

| Seconds | 0-2 | 2-4 | 4-6 | 6-8 | 8-10 | 10-12 | 12-14 | 14-16 |
|---|---|---|---|---|---|---|---|---|
| blobhoard | 1938 | 3427 | 5408 | 5205 | 5797 | 4963 | 5774 | 5355 |
| WebDataset | 160 | 5212 | 6506 | 6958 | 5229 | 6270 | 6325 | 6373 |
| Loose files | 3532 | 5229 | 5483 | 4873 | 5158 | 5169 | 4447 | 4422 |
| LMDB | 3525 | 5179 | 5098 | 5144 | 5207 | 5292 | 5110 | 5134 |

SQLite and small objects were not measured. The same table is made once on each new machine, with 32
workers, before its final runs (`m7-warmup.py`).

## 3. Cases

Systems: blobhoard, loose files, WebDataset (`wids` for random reads), LMDB, SQLite. 5 runs each,
interleaved, in fresh processes, after dropping the caches.

| Part | Cases |
|---|---|
| **Streaming by object size** | all systems and blobhoard `exact`; shuffled; 8 workers; all five datasets |
| **Streaming by workers** | the same systems; shuffled; 0, 8, 16, 32 workers; `256k` and `2m` |
| **Streaming in stored order** | blobhoard, loose files, WebDataset; 8 workers; `256k` and `2m` |
| **Random reads by object size** | all systems; whole objects; 1 and 8 readers; cold and warm; all five datasets |
| **Random 4 KiB ranges** | the same; `2m` only. `wids` and LMDB have to read the whole object |
| **Ingest** | all systems; 1 and 8 workers where supported; `256k` and `2m` at 20%; 3 runs |
| **Start-up** | blobhoard only; 10^4, 10^6, 10^8 objects: open the store and read one object by key |

- Start-up stops at 10^8 because a store of 10^9 objects needs a catalog of about 140 GB. C2 is then
  claimed for 10^8 objects. (User.)

- Random reads: up to 1,000 per run, fewer where a dataset is small, and no object is read twice cold;
  each reader stops after 60 s. The figure shows the mean time per read, the table also the median and
  the 90th percentile: `wids` scans a whole shard when it opens it, which a median hides.
- `wids` finds objects by number, so the harness maps keys to numbers. Scanning a shard's headers at
  its first use is counted.
- About 360 streams of at most 40 s each, so at most 4 hours of reading, plus opening, dropping caches
  and storing the data.

## 4. What comes out

| | Shows | Claim |
|---|---|---|
| **F1** | Streaming MiB/s against object size | C4 |
| **F2** | Streaming MiB/s against number of workers | C4, #78 |
| **F3** | Random-read latency against object size | C8 |
| **F4** | Start-up time against number of objects | C2 |
| **T1** | Streaming: CPU s per GiB, peak memory, time to the first object | C6 |
| **T2** | Files on disk, space / payload, system calls per 1,000 objects (counted in separate runs) | C1, C3 |
| **T3** | Ingest: MiB/s, CPU s per GiB | parity only |

Figures show the median and the range of the runs. "Faster" is said only if the ranges do not overlap.
Cases where another system wins are listed first (#78).

Not measured now: compression and partial decompression (user, 2026-12-16). C9 keeps its correctness
test and gets no performance claim.

## 5. Tuning pilot

A few values each for WebDataset (read buffer, shard size, shuffle buffer), `wids` (number of open
shards), LMDB (read-ahead), SQLite (page size) and the loader's `prefetch_factor`. One set of settings
per system for everything, shown to the user and logged as a decision before the final runs. blobhoard
keeps its defaults.

Run on 2026-12-16 with `m7-pilot.py` (NVMe, ext4; datasets `2m` and `256k`; 8 and 32 workers; shuffled;
two runs each, without blobhoard). Result (#87): nothing changes. Changes are relative to the
settings in `systems.py`.

| Setting | Result |
|---|---|
| `prefetch_factor` 4 instead of 2, 32 workers (`2m` / `256k`) | files +22% / +14%, LMDB +5% / +36%, SQLite +2% / +16%, WebDataset -1% / +2%. With 8 workers -1% to +7%. |
| WebDataset, shuffle buffer 1 GiB instead of 256 MiB | +22% / +12% with 32 workers, -10% / -8% with 8; 43 GB of memory instead of 16. On `2m` the whole dataset had been read before the measurement ended, so part of the gain is the buffer being emptied. |
| WebDataset, shuffle buffer 64 MiB | -4% to +4% |
| WebDataset, shards a quarter instead of half the size | streams with 32 workers -6% / -1%; random reads with 8 readers +16% / +10% |
| WebDataset, shards of the full size | streams with 32 workers -4% / -5% |
| WebDataset, read buffer 1 or 8 MiB | -3% to 0% |
| `wids`, 32 open shards instead of 128 | random reads 3% to 68% slower |
| LMDB, no read-ahead | streams 2 to 9 times, random reads 3 to 8 times slower |
| SQLite, pages of 64 KiB instead of 16 KiB | streams -24% to +5%, random reads -7% to +9% |
| SQLite, pages of 4 KiB | streams -2% to +7%, random reads -8% to +1% |

Runs with 32 workers vary: loose files with the same settings gave 4,048 and 5,346 MiB/s on `2m`.
The report has to say that some of the other systems are faster with `prefetch_factor` 4.

## 6. Order of work on a new machine

See the handoff in `agent/plans/status.md`.
