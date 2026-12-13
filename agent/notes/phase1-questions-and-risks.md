# Phase 1: questions and riskiest assumptions (dev-only)

## Questions: all resolved (2026-12-13)

| Q | Resolution | Decision |
|---|---|---|
| Q1 method 93 vs 0 | 93, after a tool probe (`zip-tool-probe.md`) | #12 |
| Q2 alignment | user-controlled, default 4096 | #14 |
| Q3 dictionaries | later | #13 |
| Q4 selection interface | SQL WHERE + indexed columns + saved selections (level 2) | #20, #27 |
| Q5 every object has a key | yes (key defaults to hex digest) | #17 |
| Q6 shard size | 2 GiB default, random placement | #24 |
| Q7 scale | 10^9 objects / 100 TB, room to grow | #25 |
| Q8 default shuffle | chunk shuffle with random layout; exact optional | #19, #24 |
| Q9 dependencies | numpy required; backports.zstd on < 3.14 | #21 |
| Q10 names | accepted as proposed | - |
| Q11 elastic resume | later | #19 |
| Q12 fsspec/S3 | later | - |
| Q13 deleted-key semantics | content removed when its last key is deleted | #17 |
| Container optional? | ZIP only in v1, revisit on measured overhead | #11 |
| Index merging | automatic geometric merging + `optimize` | #27 |

## Riskiest assumptions, ranked (revised)

1. **R1: chunk-shuffled reads (64 MiB, many shards) stream at >= WebDataset throughput on
   Lustre/GPFS, including disk-backed storage.** Mitigated by design: chunk size and window are
   user-tunable, so a wrong default is cheap to fix. Measured in the benchmark milestone
   (spike deprioritized by the user, 2026-12-13).
2. **R2: chunk shuffle over a random layout is close enough to IID** (B9). If not: smaller
   chunks, bigger windows, or exact shuffle as default on flash.
3. **R3: catalog at 10^9 records.** Newest-wins lookups over several SQLite files, merge time of
   100-200 GB catalogs, and query time on unoptimized stores. Mitigation: `optimize`, saved
   selections, indexed columns.
4. **R4: SQLite `immutable=1` reads on Lustre/GPFS** are fast enough for name lookups from many
   ranks (small random page reads). Mitigation: 64 KiB pages; streams avoid per-item catalog
   reads via materialized columns.
5. **R5: random placement with a 256-open-shard cap** gives enough randomness for one-shot
   100 TB ingests whose input is correlated (else `reshuffle`, a full rewrite).
6. **R6: `link(2)` create-if-absent and O_EXCL lock files** behave on both Lustre and GPFS.
7. **R7: seekable framing costs <= 3% compression ratio** at 2 MiB frames.
8. **R8: ingest is not bottlenecked by SHA-256 + CRC-32 + zstd** with a thread pool.
9. **R9: per-object overhead at a 100 KB average** (headers ~0.26%, 4 KiB alignment ~2%,
   index 80 B) is acceptable; alignment is user-adjustable.
10. **R10: tool compatibility** stays as probed (Python `zipfile` multi-frame limitation; worth an
    upstream report).
