# Milestone 5 (adapters and ingest): scope and open questions (dev-only)

Written 2026-12-14, before any Milestone 5 code. The design (design.md 5.6, 5.7, 6.1, 8.1; the
`IngestSource`, `Writer.put_many`/`ingest` and `torch.pyi` stubs) fixes the outline. This note
lists what will be built and the decisions the design leaves open or gets wrong. Each question
has background, options and a recommendation; proposed decisions #56-#63 in `decisions.md`
match the recommendations.

Claims about `DataLoader` internals below are from reading PyTorch's
`torch/utils/data/dataloader.py` (2.x) from memory. The first build step checks each of them
against the installed version with a test, before any code relies on it.

## 1. Scope

New modules `ingest.py` and `torch.py` (design.md 8.1), plus changes to `store.py`
(`Writer.put_many(threads=...)`, `Writer.ingest`) and `stream.py` (batch-granularity
interleaving, Q1/Q2).

**PyTorch adapters (`blobhoard.torch`, extra `torch`)**
- `StreamDataset`: an `IterableDataset` over `Store.stream`. Rank and world size come from
  `torch.distributed` when it is initialized (else `RANK`/`WORLD_SIZE`, as now); the worker slot
  from `get_worker_info()`. Pickles by store path, snapshot and selection spec (works with
  `fork`, `spawn` and `forkserver`). `__len__`, `set_epoch`, `state_dict`, `load_state_dict`.
- `MapDataset`: a map-style `Dataset`; `__getitem__(i)` is one random read of the selection's
  i-th object (Q8).
- Fork safety: already in place for `Store` (`__reduce__`, fork-safe fd cache); M5 adds tests that
  run real `DataLoader`s with 0, 1 and several workers under each start method, with and without
  `persistent_workers`.

**Ingest**
- `Writer.put_many(items, *, skip_existing_keys=False, threads=None)`: hashing, CRC, compression
  and shard writes run on a thread pool (Q5).
- `IngestSource.directory`, `.files`, `.tar`, `.store` and `Writer.ingest(source,
  skip_existing_keys=True)` (Q6).
- Resumable ingest: `commit_every` + `skip_existing_keys` already exist; M5 adds a crash test
  that kills an ingest mid-way (fault hook), re-runs it and checks the store equals a clean
  ingest, and measures the re-run's skip cost.
- Throughput measurement of `put_many` against thread count (local SSD), recorded like the M2
  numbers. The full benchmark suite stays in Milestone 7.

**Not in this milestone:** the CLI (M6), ingest from ZIP files (later, design.md 7), JAX/Grain
adapter (later), torchdata's `StatefulDataLoader` protocol (Q4: proposed later).

## 2. Questions

### Q1. Who forms batches: the `DataLoader` or the dataset?

*Background.* Exact resume needs to know which items the training loop has consumed. The loop
knows a count; the dataset turns that count into a position for each worker. Milestone 4 assumed
the consumer takes **items** from workers in turn. That is not what `DataLoader` does when it
batches: each worker builds a whole batch from its own items, and the main process takes
**batches** from workers in turn (worker 0's batch, worker 1's batch, ..., skipping workers that
have finished, in order unless `in_order=False`). With `batch_size=32` and 8 workers, the first
256 items the loop sees are 32 from each worker, not items 0-255 dealt one at a time. The count
the loop reports is still enough, but only if the dataset knows the batch size. The dataset
cannot see the `DataLoader`'s arguments: a worker's `get_worker_info()` carries the dataset, not
the loader.

*Options.*
- (a) **The `DataLoader` batches** (`DataLoader(ds, batch_size=32)`, as in the stub), and the
  dataset is told the batch size again: `StreamDataset(..., batch_size=32)`. The two numbers must
  agree, and nothing can check that they do; a mismatch gives a silently wrong resume and, with
  DDP, can hang (Q2).
- (b) **The dataset batches** (`StreamDataset(..., batch_size=32, collate=...)`, used with
  `DataLoader(ds, batch_size=None)`). One number, in one place; the dataset knows exactly what
  each worker yields, so the rank's position, `len()` and balance (Q2) are all exact.
  `collate` defaults to PyTorch's `default_collate`, so the common case is just `batch_size=`.
  WebDataset recommends the same pattern (`.batched(n)` with `batch_size=None`) for the same
  reason. Cost: an idiom that differs from map-style datasets, which we document in the
  docstring and the README example. Without `batch_size` the dataset yields single items and
  must be used with `batch_size=None` (or 1) for resume to be exact.
- (c) **Per-worker state via torchdata's `StatefulDataLoader`**, which asks each worker for
  its own state at every checkpoint; no count needed. It needs another package and does not solve
  rank balance (Q2). See Q4.

*Recommendation:* (b). `state_dict(consumed)` then counts what the loop iterated over (batches
when `batch_size` is set, items otherwise); the docstring and the error message say which.
`Store.stream` gains the same notion internally (a "turn" of `batch` items per worker), so the
framework-agnostic stream and the adapter share one interleaving function and one set of tests.

### Q2. Balanced ranks at batch granularity (DDP hang)

*Background.* `uneven="truncate"` makes every rank yield the same number of **items**. With
batching, DDP needs the same number of **batches** per rank, or one rank's
`all_reduce` waits forever. Each worker's last batch can be partial, so a rank whose items are
split 5/5 between two workers yields 4 batches of size 4 (4+1, 4+1), while a rank split 6/4
yields 3 (4+2, 4): equal items, unequal batches. The current per-worker quotas are computed from
each rank's own counts, so this case occurs.

*Options.*
- (a) Quotas in **whole batches**: each worker gets a multiple of `batch_size` items, dealt in
  batch turns up to the rank target, and the target is the smallest rank total that every rank
  can reach in whole batches. Every rank then yields exactly `target / batch_size` full batches.
  Cost: up to `batch_size - 1` items per worker dropped per epoch (on top of the ~one unit per
  rank that truncation already drops); `uneven="repeat"` pads to whole batches instead.
- (b) Keep a partial final batch per rank: allow one partial batch at the very end of the rank's
  sequence (equal counts everywhere). More complex quota rule, keeps a few more items.
- (c) Document "use `drop_last`-like behaviour yourself": leaves a hang in the default path.

*Recommendation:* (a). Simple to state ("every rank yields the same number of full batches"),
easy to prove in a property test, and the dropped items are a few hundred out of millions; a
different epoch's permutation drops different ones. `uneven="allow"` keeps everything for users
who do not need equal counts.

### Q3. `set_epoch` and `load_state_dict` with persistent workers

*Background.* With `persistent_workers=True` (in the stub's own example), worker processes keep
the dataset copy they got when they started. A later `ds.set_epoch(e)` or `ds.load_state_dict(s)`
in the main process changes only the main copy, so workers would repeat epoch 0 and ignore the
resume. This is a known trap in other libraries' `set_epoch`.

*Options.*
- (a) Keep epoch and resume position in a small shared-memory tensor that the dataset creates
  (`torch.zeros(..., dtype=int64).share_memory_()`). `DataLoader` pickles the dataset with
  `torch.multiprocessing`, which passes shared tensors by handle under every start method, so
  workers read the current values each time a new `iter(loader)` restarts them.
- (b) Refuse `persistent_workers=True`: cannot be detected from the dataset either.
- (c) Document it: the bug is silent (a repeated epoch), so documentation is not enough.

*Recommendation:* (a); a test runs two epochs and a resume with persistent workers under `fork`
and `spawn`. Not a format or API change, so this is mostly for information.

### Q4. Support torchdata's `StatefulDataLoader` now?

*Background.* `torchdata.stateful_dataloader.StatefulDataLoader` is PyTorch's own answer to
mid-epoch resume: it calls `state_dict()` in each worker as batches are produced and hands each
worker its own state back on load. Supporting it means a worker-level state (its own count),
which our stream can compute, and a `state_dict()` without arguments.

*Recommendation:* later. Our count-based resume (Q1) works with the plain `DataLoader` that
everyone uses, and adding the protocol is additive (a no-argument `state_dict` in workers). It
would add `torchdata` as a test dependency now for a second path to the same result.

### Q5. Parallel `put_many`: threading model, determinism, default thread count

*Background.* M2 measured ~196 us per 100 KB object on one thread. SHA-256, CRC-32 and zstd
release the GIL on large buffers, and so do `read`/`write`, so threads give real parallelism. The
writer places each object in one of P open shards (16 by default) chosen by a seeded RNG, and
a duplicate is undone by truncating its shard back (rollback of the last entry). The catalog
(SQLite) is single-threaded.

*Proposal.*
- Slots are still chosen by the seeded RNG **in input order**, on the calling thread. A worker
  thread takes the slot's lock and streams the source into that shard (hash, CRC, compress,
  write). With P = 16 shards and a handful of threads, two objects rarely want the same shard at
  once. Different threads therefore write different shards concurrently, and a duplicate is still
  the last entry of its own shard when rolled back.
- Dedup between threads: the digest is claimed in a shared table under a lock right after the
  entry is written; the loser rolls its own entry back (it holds the slot lock).
- Records go into the catalog on the calling thread **in input order**, after the object's
  future completes, so key conflicts (`on_conflict`) resolve exactly as with sequential `put`, and
  the catalog is deterministic. An `on_conflict="error"` conflict rolls back if the entry is still
  the last of its shard; otherwise it is left as an unreferenced entry. That needs one change:
  commit leaves new objects without records out of the index (dead bytes, reclaimed by
  `optimize` like deleted objects; legal under #37).
- At most `2 x threads` objects in flight, so memory stays bounded (each streams in 1 MiB pieces).
- **Determinism:** which shard holds an object stays a function of the seed and input order;
  the order of entries **inside** a shard can vary between runs when `threads > 1`. Nothing reads
  that order except the chunk-shuffle stream, whose permutation already depends on the layout.
  `threads=1` keeps byte-identical shards for a given seed.
- **Default:** `threads=None` means `min(8, available CPUs)`, with CPUs counted by
  `os.sched_getaffinity` (the job's allocation on a cluster node, not the whole node);
  `threads=1` is the sequential path. 8 is a guess to be replaced by the throughput measurement in
  this milestone.
- `threads` is a `put_many`/`ingest` argument, not a `Store.writer` option: `put` of one object
  has nothing to parallelize (the stub's note said "writer option"; the stub changes).

*Alternatives.* Processes instead of threads: pickling sources and shard ownership across
processes, for parallelism that threads already get. Unordered catalog insertion: faster by a
little, but `on_conflict` would depend on timing.

### Q6. Ingest sources: details the stub leaves open

1. **Metadata.** The stub gives no way to attach metadata to ingested files, but labels often
   live in paths (`train/cat/001.jpg`). Proposal: every constructor takes
   `meta: Callable[[str], Mapping[str, MetaValue] | None] | None = None`, called with the key.
   (For `store`, metadata is copied and `meta` overrides columns.)
2. **Directory walking.** `os.scandir` recursion that streams entries (never a full file list in
   memory; a directory of 10^7 files is fine), sorted per directory so runs are reproducible.
   Regular files only; symlinks to files are followed, symlinks to directories are not (no cycles,
   no escaping the root). `pattern` matches the relative path with `PurePosixPath.full_match`
   semantics (3.13+; a small fallback on 3.12). Keys are POSIX relative paths.
3. **`files(paths, root=None)`.** Keys are paths relative to `root`; without `root`, the path as
   given, in POSIX form. A path outside `root` raises `ValueError`.
4. **`tar(paths, webdataset=...)`.** Members are read in stream mode, one member at a time,
   straight into the shard (bounded memory, `.tar`, `.tar.gz`, `.tar.zst` via
   `compression.zstd`). Keys are member names, which for WebDataset shards are already
   `<sample>.<ext>`; so the `webdataset` flag has nothing to do. Proposal: **drop the flag**.
   Parallelism: one tar stream is sequential, so threads take different tar files (one file per
   thread); a single tar is read on one thread. Skipping existing keys still reads through the
   skipped members of a compressed tar (uncompressed tars on a seekable file skip by seeking).
   Non-regular members (links, devices, directories) are skipped.
5. **`store(other, selection=None)`.** Entries are copied byte for byte (no recompression, as in
   `optimize`), so digests are known before reading: existing content is skipped without reading
   it. Columns are matched by name; a source column missing in the target raises `ValueError`
   naming it (add it with `add_column` first, or drop it with `meta`). Copies use the same threads
   as `put_many`.

### Q7. Torch as a development dependency

*Background.* #21 accepted `torch` as an optional extra; the adapters need it in the test
environment. A default `pip`/`uv` install of `torch` on Linux pulls the CUDA build and ~3 GB of
NVIDIA wheels. PyTorch publishes CPU-only wheels on its own index.

*Proposal.*
- `[project.optional-dependencies] torch = ["torch>=2.4"]` (the lowest version whose `DataLoader`
  behaviour our tests check; raised if a test shows otherwise).
- A `torch` dependency group for development, resolved from the CPU index
  (`[[tool.uv.index]] name = "pytorch-cpu", url = "https://download.pytorch.org/whl/cpu",
  explicit = true` and `[tool.uv.sources] torch = { index = "pytorch-cpu" }`), installed by
  default in `uv sync`. Size: ~200 MB.
- CI installs it on every Python version in the matrix; adapter tests use
  `pytest.importorskip("torch")` so a checkout without the group still passes the rest.
- `ty` then also checks `torch.py` and the `torch.pyi` design stub.

These edit `pyproject.toml` and the CI workflow (both exported), hence the question.

### Q8. `MapDataset` order

The stub says item i is "the i-th record of the selection in key order". #47 made a selection a
set of objects in physical order, and key order would need a catalog sort of the whole selection.
Proposal: item i is the i-th object in the selection's own order (what `iter(selection)` yields),
reached with no catalog access; `DistributedSampler` and friends shuffle and split the indices.

## 3. Order of work

1. Torch in the dev environment (after Q7); tests that pin the `DataLoader` behaviour this note
   relies on (batch turns, skipping finished workers, persistent workers).
2. Batch-granularity interleaving and balance in `stream.py` (Q1, Q2), with property tests.
3. `torch.py`, multi-process `DataLoader` tests, resume tests at every cut, two-rank DDP-shaped
   tests with `gloo` on CPU (equal batch counts; an `all_reduce` per step must not hang).
4. Parallel `put_many` (Q5), its crash and dedup tests, the throughput measurement.
5. `ingest.py` (Q6), resumable-ingest crash test, memory tests for large files and tar members.
6. Stub, design.md and FORMAT.md (only if Q5's unreferenced-entry change needs a sentence)
   updates; `/check` and the guard.

## 4. Resolutions (user, 2026-12-14)

- Q1: option (a): the `DataLoader` batches; `StreamDataset(batch_size=)` repeats the number only
  for resume; no batch concept in the core stream (#56).
- Q2: no batch-level balancing; item-level `uneven` stays; the docstring points to
  `torch.distributed.algorithms.Join` (`drop_last` is enough only with at most one worker) (#57).
- Q3, Q4, Q7, Q8: as recommended (#58, #59, #62, #63).
- Q5: `threads=1` by default; more threads only when the user asks (#60). Threads do scale on
  GIL Python for large buffers (measured; numbers in #60).
- Q6: `meta_fn=` (not `meta=`, which is a mapping elsewhere); `webdataset` flag dropped; `tar`
  kept (#61).
- The torch adapter stays a thin, optional layer over the public stream API; the format and the
  core never depend on torch (user, restated).

## 5. What changed while building ingest (step 5)

- Tar files are read on the calling thread rather than one thread per file (#67, accepted):
  a per-file thread conflicts with #60 (records in input order on the calling thread, catalog
  lookups only there, commits only with nothing in flight). Members up to 8 MiB go to the
  threads in memory; larger ones are streamed into their shard on the calling thread. The cost
  is single-threaded decompression of a compressed tar. If that turns out to limit real
  ingests, a later option is per-file reader threads that only decompress into bounded
  buffers, leaving placement and records on the calling thread.
- `IngestSource.store` reads a source shard's central directory (for CRCs) lazily, so content
  the target already holds costs no read of the source at all.
