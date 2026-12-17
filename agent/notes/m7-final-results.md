# Milestone 7: final benchmark, workstation (2026-12-16)

The suite of `m7-final-plan.md`, all of it, at 5ad758a with a clean tree. Xeon Gold 6544Y (64 CPUs),
504 GiB of memory, ext4 on one local NVMe disk, Linux 6.1. This is the machine the library was tuned on;
the run on a parallel filesystem is still to come. Numbers are medians of 5 runs (ingest 3).
"Faster" and "slower" are said only where the ranges of the runs do not overlap. Full tables and
figures: `report.py` and `figures.py` on the result file, which is not in git.

**Is the run valid?** 1,043 of 1,043 measurements, no errors, no stream too short, caches of file metadata
dropped before every cold run. The load monitor covered the whole run. A nightly backup (about 1.3 CPUs,
100 MiB/s of disk traffic) overlapped a few cases of `2m` and `128m`, never more than one repetition of a
case. Their results agree with the other repetitions, so nothing was repeated.

## Where another system wins

| Case | Result |
|---|---|
| Streaming, 32 workers | WebDataset is faster: 6038 against 5455 MiB/s (`256k`), 6522 against 5779 (`2m`). blobhoard is 10% and 11% slower. |
| Streaming, memory | 22 GB against 15 GB for WebDataset with `256k` and 32 workers; 7.1 against 4.6 GB with `32k` and 8. Loose files, LMDB and SQLite use less in every case. |
| Streaming, exact shuffle | With `32k` half the speed of WebDataset, 20% slower than loose files. With `256k` 41% slower than loose files without workers. Slower than WebDataset with 32 workers. |
| Random reads, cold, `32k` | 0.69 ms with 1 reader; loose files 0.48, SQLite 0.45. The same order with 8. |
| Random reads, warm | LMDB is faster in 9 of 12 cases, WebDataset (`wids`) in 6, loose files in 5, SQLite in 4. Largest for small reads: 40 us against 6 (LMDB) and 13 (files) at `32k`; 17 us against 5 (files) for 4 KiB ranges. |
| Ingest | Slower than every system in every case: 1 worker 625-628 MiB/s against 893-1270; 8 workers 357 (`256k`) and 636 (`2m`) against 2359-2913. |

## Where blobhoard wins

Shuffled streams, 8 workers, MiB/s:

| | `32k` | `256k` | `2m` | `16m` | `128m` |
|---|---|---|---|---|---|
| blobhoard | 2154 | 4427 | 4669 | 5988 | 4639 |
| blobhoard, exact shuffle | 1078 | 2867 | 6102 | 5867 | 5095 |
| Loose files | 1344 | 3082 | 4919 | 5244 | 4672 |
| WebDataset | 2162 | 2815 | 3161 | 3176 | 2687 |
| LMDB | 836 | 2649 | 3071 | 3230 | 2796 |
| SQLite | 856 | 2155 | 3003 | 2856 | 2408 |

- Streaming, all 13 cases (stored order included): faster than WebDataset in 10, 1 without a clear
  difference, slower in 2. Against loose files 8 faster, 5 unclear. Faster than LMDB and SQLite in all 11
  where they were measured.
- Cold random reads, 12 cases: faster than WebDataset in 11, LMDB in 8, SQLite in 7, loose files in 2
  (4 KiB ranges). Otherwise unclear, except the two `32k` losses to each of loose files and SQLite. With
  `2m` and 8 readers loose files have the better median (4.0 against 6.4 ms), but the ranges just overlap.

## Claims

| | Result | Holds here? |
|---|---|---|
| C1 | 71 opens for 1,000 random reads; loose files 1,000 | yes |
| C2 | 10^8 objects: open and read one object in 12.6 ms cold (slowest 31), 6.8 warm. 10^4: 3.6 cold | yes, under 100 ms |
| C4 | Shuffled against WebDataset in stored order, 8 workers: 4427 against 3113 (`256k`), 4669 against 3235 (`2m`) | yes with 8 workers. With 32 WebDataset was only measured shuffled, and leads by 10-11% |
| C6 | Peak memory, 8 workers, `32k` to `128m`: 7.1, 5.8, 5.2, 5.9, 4.5 GB. WebDataset: 4.6, 3.7, 4.2, 5.7, 9.0 | yes, but it is lower than WebDataset's only at `128m` |
| C8 | Cold median latency from `256k`: 19-39% lower than LMDB, except `2m` with 8 readers: 6% higher | yes (within 10% on a local disk) |
| T3 | Ingest was to show parity | **no**; claim dropped (#89) |

## The spread of 8-worker streams

blobhoard's repetitions range from 3112 to 5882 MiB/s (`256k`) and from 3499 to 5936 (`2m`). The slow ones
cost up to 4 times the CPU per GiB (6.3 against 2.2 s; 4.9 against 1.3). Loose files show the same with `2m`
(3483-5062), WebDataset hardly. This fits the kernel time found in `m7-streaming-cpu.md`, whose
probable cause, the IOMMU, is still unproven. It goes away with small reads (below). The medians of these cases are uncertain by this much.

## Why WebDataset is faster with 32 workers: the size of the disk requests (2026-12-17)

blobhoard's requests average about 500 KiB, WebDataset's 128 KiB. With blobhoard reading in pieces of
128 KiB (a prototype without the hints of #81), MiB/s, medians of 4 interleaved runs, full datasets, other jobs
running on the machine:

| | blobhoard | 128 KiB pieces | WebDataset |
|---|---|---|---|
| `2m`, 32 workers | 5356 | 6668 | 6485 |
| `2m`, 8 workers | 3267 | 6231 | 3091 |
| `256k`, 32 workers | 5827 | 6164 | 6455 |
| `256k`, 8 workers | 4537 | 5558 | 3224 |

- It explains the whole difference with `2m`, about half of it with `256k`. The rest is not explained.
- CPU per GiB with `2m` falls from 3-6 s to about 1 s, and the spread between runs nearly vanishes.
- Without workers the pieces are slower: 2089-2149 (4 runs, with and without hints) against 3439 (1 run).
- The hints make no difference here. They stay, because they matter on CephFS (#80).
- The option as built (`read_size`, #88), 8 workers, 2 runs each: `2m` 6175 and 6213 against 4265 and 3603;
  `256k` 4146 and 4894 against 3619 and 3701.

The comparison of #88 as a command: `run.py --suite stream --system blobhoard --set blobhoard.read_size=None,131072`.

## Why ingest is slower: checksums on one thread (2026-12-17)

10% of the datasets, medians of 3 runs, MiB/s including the final flush, other jobs running:

| | `2m` | `256k` |
|---|---|---|
| blobhoard, 1 thread | 615 | 574 |
| without SHA-256 | 871 | 649 |
| without SHA-256 and CRC-32 | 1268 | 1106 |
| 2 / 4 / 8 threads | 900 / 1143 / 673 | 627 / 419 / 366 |
| WebDataset, 1 worker | 1024 | 914 |
| loose files, 1 worker | 1291 | 1163 |

The benchmark's 8 threads are more than the documentation of `put_many` advises. Handing only SHA-256 to a
helper thread gives 822 and 542: less than `threads=4` with `2m`, nothing with `256k`.
