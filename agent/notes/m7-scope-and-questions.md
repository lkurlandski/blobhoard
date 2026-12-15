# Milestone 7 (benchmarks): scope and open questions (dev-only)

Written 2026-12-15, before any Milestone 7 code. design.md 10 fixes the method (systems, data,
measurements B1-B9, rules for a run) and design.md 4 the claims C1-C14 that need evidence. This
note says what will be built, where the plan does not fit reality, and what is open. Proposed
decisions #74-#78 match the recommendations.

## 1. What the benchmarks are for

In this order:
1. **Find what must change before the format is frozen** (#73): container overhead, alignment,
   chunk size, frame size.
2. **Find what to optimize** in M8, and settle the defaults users rarely touch (`window`, open
   shards, prefetch).
3. **Back or drop the public claims** C1-C14 for M10.

## 2. What was checked first (2026-12-15, ec02cd2)

- **Workstation:** 2 x Xeon Gold 6544Y (64 hardware threads), 503 GB RAM, ext4 on local NVMe.
  `/scratch` has 1.2 TB free; `/home` is 99% full (76 GB free) and must not be used. Other
  people use the machine, so runs must record the load and be repeated.
- **No parallel filesystem and no scheduler here.** Everything in the design's "needs a real
  parallel filesystem" list needs another system (Q1).
- **Cold reads work without root:** `posix_fadvise(DONTNEED)` on our own files took a 2 GiB read
  from 5.6 to 1.6 GiB/s, repeatedly. No dataset larger than memory is needed locally. On a
  parallel filesystem this empties only the client's cache, not the servers'.
- **The generator makes 430-710 MiB/s per core.** Fine for writing datasets once; too slow to run
  inside a timed ingest, so sources are prepared before the clock starts.
- **The design and the generator disagree on sizes.** design.md 10.2 says median 256 KB for
  `small` and 8 MB for `large`; `tests/synthetic.py` has 32 KiB and 2 MiB. Its largest runs also
  do not fit: 10^6 `large` objects are 3.3 TB, and 10^7 are 33 TB (Q4).

## 3. Scope

**Part A, on the workstation**
- `benchmarks/`: one adapter per system with the same few operations (ingest, get, range read,
  stream), and one entry point, `run.py --suite ... --system ...`, writing JSON results with the
  environment record (design.md 10.4).
- Suites B1 ingest, B2 random reads, B3 streaming (1 process and 8 workers), B4 memory, B6 startup,
  B7 storage, B8 compression, B9 shuffle quality; and the file-operation counts of B5. Neither
  `strace` nor `perf` is installed here, so the counts need `strace` from an administrator, or
  come from the cluster.
- Index, catalog and startup at 10^9 objects without payload (the M3 scale tests exist).
- A report: results, what they say about each claim, and proposed changes for M8.

**Part B, on a parallel filesystem:** B3 on several nodes, cold B2, B5's server counters, B6 with
32 ranks. Same code, plus batch scripts.

**Rules for a fair comparison**
- Competitors are configured as their documentation recommends, and the settings are recorded.
- blobhoard also hashes and deduplicates on ingest. Ingest is reported as users get it, plus a
  breakdown (hash, CRC, write, commit), so the cost of those features is visible.
- Every system's data is flushed to disk before the clock stops.
- At least 5 repetitions, median and spread; systems are interleaved rather than run one after
  another, so a busy period does not hit only one of them. Bad results are published too.

**Not in this milestone:** optimization (M8), public claims and charts (M10), continuous
benchmarking in CI (shared CI machines are too noisy for it).

## 4. Questions

### Q1. Which parallel filesystem can we use?

*Background.* The project is designed for Lustre and GPFS, but has never run on either. The risks
ranked highest in Phase 1 (R1 streaming speed, R4 SQLite reads, R6 `link` and lock files) can
only be tested there, and claims C1, C2, C4, C8 and C13 depend on it. Needed: which system and
filesystem, the scheduler, how many nodes a job may use, the quota (about 1 TB is enough), and
whether nodes can install Python packages. The user would submit the jobs, or run the commands
Claude prepares.

*Options.*
- (a) Build and run Part A now, Part B as soon as access is there. The format is not frozen before
  Part B has run.
- (b) Part A only. Faster, but freezes the format and publishes without testing the main use.

*Recommendation:* (a), starting Part B with a short smoke test (the test suite, then one small
ingest and stream) before any large run, because correctness there is also untested.

### Q2. Which competitors?

*Background.* The brief asks for at least loose files, WebDataset, LMDB and SQLite. The design adds
MDS (MosaicML), ArrayRecord and Lance "where time allows". Each system costs an adapter, a fair
configuration and run time in every suite.

*Options.*
- (a) The four required ones. Every comparative claim in design.md 4 names one of them.
- (b) The four plus MDS, the closest alternative with exact resume for training. Its inclusion
  would support a claim about resumable shuffled streaming, which we do not make today.
- (c) All seven.

*Recommendation:* (a). The adapter interface lets others be added later.

### Q3. Where the code lives, and its dependencies

*Background.* The competitors are Python packages (`webdataset`, `lmdb`) that blobhoard itself
must not depend on. `benchmarks/` is a new top-level directory; by default nothing in it is
exported to `main`.

*Options.*
- (a) `benchmarks/` with **its own** `pyproject.toml` and lock file. blobhoard's own dependency
  files do not change, and the cluster installs exactly the locked versions.
- (b) A `benchmarks` dependency group in the main `pyproject.toml`: one environment, but the
  competitors enter the public lock file and every development setup.

*Recommendation:* (a), dev-only for now. Readers should be able to reproduce published numbers, so
whether to export it is decided with the documentation (M10).

### Q4. Data sizes

*Background.* See section 2: the planned sizes do not fit, and design and generator disagree.

*Proposal.* Use the generator's presets (they are covered by tests) and add the missing
100 KB-median one:

| Dataset | Objects | Total | Used for |
|---|---|---|---|
| `lognormal_100k` (new) | 500,000 | about 80 GB | per-object overhead at the 100 KB scale target |
| `large` (median 2 MiB) | 25,000 | about 85 GB | the main case |
| `heavy_tail` (to 512 MiB) | 40,000 | about 50 GB | memory, uneven sizes |
| no payload | 10^9 in the index, 10^8 in the catalog | 80 GB + 14 GB (M3) | startup, lookup, planning |

The catalog stops at 10^8 because writing it took 50 minutes in M3; 10^9 would take over 8 hours.
Each system stores its own copy, one dataset at a time, so the peak is about 0.5 TB of
`/scratch`; everything is deleted afterwards. On the cluster, the first two grow to about 500 GB.

*Alternative:* a quarter of these sizes: faster runs, but few shards (2 GiB each), which makes
shuffling and multi-worker reading look unrealistically simple.

*Recommendation:* as proposed, with a `--scale` option so that everything can first run small.

### Q5. Decide now what each result will mean

*Background.* Choosing thresholds after seeing the numbers invites explaining bad ones away. These
are the results that could change the format or a default.

| Measured | If | Then |
|---|---|---|
| ZIP cost (headers, CRC-32, padding) as a share of ingest time | over 2% | discuss the container again before the freeze (threshold from Phase 1) |
| Padding for 4096-byte alignment at 100 KB objects, and what alignment gains | gain under 5% | propose a smaller default alignment |
| Streaming against WebDataset (C4) | more than 10% slower | M8 work; drop the claim if it stays |
| Random reads against LMDB (C8) | more than 10% slower locally | M8 work; drop the claim if it stays |
| Label mixing (B9) with `window=4` | distinguishable from random batches | raise the default window, or document it |
| Compression loss from 2 MiB frames | over 3% | propose larger frames |
| Throughput at 16, 64, 256 MiB chunks | 64 MiB more than 5% below the best | change the default |

*Recommendation:* adopt this table. A crossed threshold leads to a proposal, never to an automatic
change. The 5% values are judgement calls: about the smallest difference worth acting on.

## 5. Order of work

1. Harness, environment record, adapters for the four systems, each checked by a small test that
   every system returns the right bytes.
2. Everything at `--scale 0.01`, to find mistakes cheaply.
3. Full local runs, then the 10^9-object runs.
4. Report for Part A. Stop for review.
5. Part B on the cluster, its report, and the list of proposed changes for M8.

## 6. Resolutions (user, 2026-12-15)

- Q1: the user has a cluster reachable by SSH; its filesystem, scheduler and limits are to be
  found out with light commands. Approval before submitting any job; nothing intense on the head
  node. (#74)
- Q2: the four systems. "It is extremely important that we implement the baseline methods
  fairly": show the user each baseline's configuration before the full runs. (#75)
- Q3: option (b): a plain `benchmarks/` folder and a `benchmarks` dependency group in the main
  `pyproject.toml`, not installed by default. (#76)
- Q4: approved. (#77)
- Q5: thresholds only start a discussion. The main bad result is another system doing better than
  blobhoard, so every such case is reported, also below the thresholds. (#78)
- The work starts in a new session.
