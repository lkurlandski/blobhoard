# Milestone 7: the CPU time of streaming with 8 workers (2026-12-15)

Question: on 42 GB of `large`, blobhoard used up to five times the CPU of loose files and was no
faster in stored order (end of `m7-ingest.md`). Workstation, Linux 6.1, NVMe behind an IOMMU in
`DMA-FQ` mode, load 12-20. Scripts (not in git): `agent/scratch/stream_cpu.py`, `raw_reads.py`.

## Result: it is the kernel, not the library

`large` at 25% (21 GB), cold, 8 workers, medians of 5:

| Order | Variant | Readers | MiB/s | User s | System s |
|---|---|---|---|---|---|
| stored | library (4 prefetch threads) | 32 | 3922 | 1.2 | 88.9 |
| stored | 2 prefetch threads | 16 | 3615 | 1.2 | 61.4 |
| stored | loose files | 8 | 3657 | 0.5 | 25.6 |
| shuffled | library | 32 | 3919 | 1.5 | 80.7 |
| shuffled | 2 prefetch threads | 16 | 3645 | 1.5 | 54.2 |
| shuffled | loose files | 8 | 3589 | 0.5 | 25.5 |

- Bare reads of the same shards, without the library, cost the same: 81-85 s of system time with
  8 x 4 threads, 35 s with 8 x 1 (stored order, 2 runs).
- Not the hints of #81 (the same without them), not memory pressure (no direct reclaim, 15-39 GB
  free), not fresh buffers (reused ones cost the same), not threads against processes (32 x 1 as
  8 x 4).
- Single runs are sometimes much faster at half the CPU, for every system alike.

## Where in the kernel

It also happens with direct I/O, so below the page cache. Reads of 2 MiB: 3 s with 8 readers, about
40 s with 32, and slower (about 4,900 against 6,000 MiB/s). Reads of up to 256 KiB stay at 2-7 s even with 128
readers. At 512 KiB (the largest request the disk takes) it varies: 4-65 s with 128 readers. So it
needs many large requests in flight.

Probable cause, **not proven**: the IOMMU. Linux keeps freed address ranges ready for reuse only
up to 128 KiB; larger ones go through one lock. Against it: 256 KiB is above that limit and cheap.
A proof needs `perf` or a boot with `iommu=pt`, both as root.

## Consequences

- No change to the library. Two prefetch threads would save a third of the CPU here but cost 7-8%
  of throughput, and network file systems profit from more requests.
- Judge CPU seconds of 8-worker streams on this machine with care: they mostly count readers.
