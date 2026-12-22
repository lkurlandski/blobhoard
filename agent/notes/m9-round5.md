# Milestone 9, fifth round of bug hunting (2026-12-22)

Scope: what `m9-round4.md` lists as not covered. Read in full: `ingest`, `torch`, `stream`, `cli`, the writer in
`store`, `release/*.py`, and `benchmarks/` except `figures.py`, `units.py`, `synthetic_store.py` and
`metadata_cache.py`. Not covered: those four, macOS.

## Fixed (each with a test that fails on the code before)

1. **Parallel `put_many` did not see the keys of items in flight without a key.** Such an item gets its digest as key,
   but only when it is recorded. A later item of the same call naming that digest as its key was then not skipped
   (`skip_existing_keys`) and, with `on_conflict="replace"`, replaced the record; with "skip" it changed its metadata.
   Every time, not a matter of timing. Now the items in flight are recorded first (only for keys of 64 characters).
2. **`Writer.gc(keep_for_seconds=nan)`, also `gc --keep-hours nan`, ignored the retention time** and deleted every
   snapshot beyond `keep_snapshots`. Now refused.

## Random runs (scripts in `agent/scratch/`, which git ignores)

- `fuzz_put_threads.py`: 7,953 histories, each with 1 thread and with 2 to 8: items without a key, repeated content and
  keys, tar, directory and store sources, `commit_every`, abort, tiny shards. Same records, counts and conflicts, and
  `verify("full")` is clean. `stored_bytes` can differ with a store source: a compressed copy may meet the same content in
  flight uncompressed, and either may be kept (documented).
- `fuzz_loader.py`: 785 setups of `StreamDataset` (1-3 ranks, 0-3 workers, every `uneven`, resume at a random step, next
  epoch, persistent workers) and `MapDataset`. No failure.
- `fuzz_two_files.py`: 1,505 stores with two damaged files. `verify("full")` missed no loss, only the library's own
  errors, and no repair made a readable object unreadable.
- The command line: about 90 calls with odd arguments. No traceback; only `--keep-hours nan` above.

## The benchmark: cold random reads and warm ones share objects (not changed)

`run_random` says that no object is read in two cold measurements. But the cold and the warm measurement of a case and
repetition use the same objects, and their order is random; and `calls` reads the objects of repetition 0 of `2m`,
whole, 1 reader. With 16m and 128m, parts for 1 and 8 readers also overlap by some objects (225 and 90 in all at scale
2.3). On a local disk this is harmless, because the page cache is dropped. On the cluster the servers may still hold
such objects. It is probably rare: 16 GiB of other reads were enough to push them out (`m9-cluster-analysis.md`), and
the reference reads and streams lie in between, though the reference always reads the same file.

So the running job was left alone. When it has ended, `m9-cold-order.py` compares the cold runs before and after their
warm counterpart. If they differ, leave out those after it. The draft in `benchmarks/README.md` ("random reads never
read an object twice when cold") must be corrected either way.
