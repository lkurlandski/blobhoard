# Milestone 7: streaming with 8, 16 and 32 workers (2026-12-15)

Loose files and WebDataset read with one thread per loader worker, blobhoard with 4. Their users
raise the number of workers, so this compares the systems at more than 8. Workstation, local NVMe,
about 20 GB per dataset, cold, medians of 3 runs, MiB/s over the whole run, at 390737b, load 20-25
(`stream-more-workers.jsonl`; script `agent/scratch/more_workers.py`, not in git).

| Dataset, order | Workers | blobhoard | Loose files | WebDataset |
|---|---|---|---|---|
| `large`, shuffled | 8 | **4890** | 3619 | 2807 |
| | 16 | **4826** | 4305 | 4554 |
| | 32 | 4933 | 4677 | **5066** |
| `large`, stored | 8 | **4634** | 3724 | 2954 |
| | 16 | 4764 | 4308 | 4760 |
| | 32 | 4985 | 4930 | **5234** |
| 100 KB, shuffled | 8 | **4128** | 2526 | 2536 |
| | 16 | **4276** | 3404 | 3790 |
| | 32 | 4403 | 4034 | **4631** |
| 100 KB, stored | 8 | **4563** | 2529 | 2718 |
| | 16 | **4615** | 3385 | 4063 |
| | 32 | 4771 | 4096 | **5137** |

- **With 32 workers WebDataset is 3-8% faster than blobhoard in all four cases**, with ranges that do
  not overlap. Under #78 this has to be discussed.
- blobhoard is within 4-7% of its own best with 8 workers; the others need 32.
- At 32 workers blobhoard uses more CPU (100-114 s against 30-48 s for WebDataset) and more memory
  (12-22 GB against 5-16 GB).
- Direct reads of this disk reach about 6,000 MiB/s, so all systems are near its limit.

## Is it the number of readers?

No. `large`, 5 runs each: with 32 workers, 1 or 2 prefetch threads instead of 4 are 3-6% slower; with
16 workers, 1 thread is 12-15% slower and 2 threads 0-2%. Four stays the right value.

## Not explained

The runs last about 4 s, and blobhoard's first object arrives after 1.6-1.8 s with 32 workers
(WebDataset 0.2-0.6 s in three cases, 2.0 s on `large` shuffled). Whether that start-up is the whole
difference can only be told from longer runs: no window reached the 5 s that the steady rate needs.

## Proposed for the overnight run (not approved yet)

- `stream` measures 0, 8, 16 and 32 workers, for every system.
- Loose files and WebDataset keep their other settings. Every system is judged at its best number
  of workers as well as at equal numbers.
