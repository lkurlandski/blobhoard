# Milestone 4 (selection and streaming): scope and open questions (dev-only)

Written 2026-12-14, before any Milestone 4 code. The design (design.md 5.5, 5.6; FORMAT.md 11;
the `Selection`/`Stream`/`Item` stubs) fixes most of the milestone. This note lists what will be
built and the decisions the design leaves open or gets subtly wrong. Each question has
background, options and a recommendation; proposed decisions #47-#51 in `decisions.md` match the
recommendations.

## 1. Scope

New modules `select.py` and `stream.py` (both in design.md 8.1), plus small additions to
`store.py` (`select`, `all`, `stream`), `_index.py` (row and chunk helpers) and `_catalog.py`
(queries over several catalog files).

**Selection**
- `Store.select(where, params, keys=...)`: run the `WHERE` fragment over every catalog file with
  newest-wins resolution (a record matched in an older file counts only if no newer file mentions
  its key), read-only connections (`immutable=1`, plus `PRAGMA query_only`). Matching digests go
  through `Index.find_many` to global rows; deleted objects drop out.
- `Store.all()`: lazy. "Every live row" needs no catalog query and no materialized row array; it
  is all rows of the index files minus the deletion list. Streaming the whole store therefore
  never touches SQLite.
- `split(fractions, seed, by=...)`, `sample(n, seed)`, `spec()`, `total_size()`, `__len__`.
- `save(path, columns=...)` / `load(store, path)` per FORMAT.md 11 (with the changes in Q2 and Q3).
  `load` memory-maps `rows.npy` from the uncompressed ZIP entry, so 32 ranks loading a
  10^9-row selection share the page cache instead of each holding 8 GB.

**Streaming**
- Planner: map selected rows to the index's chunk table (`searchsorted`), drop empty chunks,
  split sparse chunks where the gap between selected objects exceeds 1 MiB, and treat objects
  larger than the chunk size as their own on-demand reads (they are never prefetched whole).
- `shuffle="chunks"`: permute read units by (seed, epoch), group `window` consecutive units, mix
  the objects of a window, deal windows round-robin to `world_size x num_workers` slots.
  `"exact"`: one permutation of all selected objects, dealt object by object. `"none"`: physical
  order, contiguous ranges per slot.
- `uneven`: `truncate` (every rank yields the minimum rank count), `repeat` (pad from the start
  of the rank's own sequence), `allow`.
- Reader: a small thread pool prefetches upcoming reads, bounded by `prefetch_bytes`; `Item.read()`
  slices the chunk buffer (decompressing compressed entries); `Item.open()` streams.
- `Item.key` / `Item.meta`: catalog lookups on first access; `Item.columns`: materialized
  columns of a saved selection.
- State: `state_dict()` / `load_state_dict()` with the rank-level `consumed` count. Each worker
  derives its own skip from the rank count, assuming the consumer takes items from workers
  round-robin (what PyTorch's `DataLoader` does). The `DataLoader` wiring itself is Milestone 5.
- Multi-process tests: ranks and workers as separate processes (`multiprocessing`, `fork` and
  `spawn`); partitions disjoint and covering; resume equals the uninterrupted tail; equal orders
  across processes and runs.
- Bounded-memory tests for streams over multi-GB synthetic objects; a planning-time and memory
  run at 10^9 synthetic rows in `test_scale.py` (`--run-slow`).

**Not in this milestone:** PyTorch adapters (M5), elastic resume onto a different world size
(later, #19), reshuffling a subset of the store (Q5).

## 2. Questions

### Q1. Is a selection a set of objects or a set of records?

*Background.* A record is `(key, digest, columns)`; an object is a stored content (one digest).
With deduplication, several records can point to one object. The design is not consistent here:
FORMAT.md 11 saves **global rows**, which are objects, and `Item` is an object (`Item.key` is "a
name of the object", looked up afterwards). But the stub's `Selection.__iter__` yields "keys, in
key order", and `split(by="key")` assumes each member has one key.

*Options.*
- **(a) Objects.** A selection is a sorted set of global rows. An object is selected if at
  least one of its records matches the query. A stream yields each object once per epoch.
  Materialized columns come from the matching record with the smallest key (deterministic).
  `__iter__` yields `Digest`s in physical order; keys stay one lookup away (`store.keys(d)`).
  `split(by="key")` uses that smallest matching key.
- **(b) Records.** A selection is a set of keys. The saved file would need the keys themselves
  (variable-length strings: tens of GB at 10^9 records) or catalog row ids (SQLite `WITHOUT
  ROWID` tables have none, and they differ per catalog file). The same content could appear
  twice in one epoch.

*Trade-offs.* (a) matches what streaming needs, keeps saved files fixed-width and memory-mappable,
and never repeats content within an epoch (deduplicated content was deduplicated for a reason).
Its cost: two records with the same content but different labels collapse into one item with one
label (the smallest key's). In practice that is a labelling conflict that duplicates would turn
into contradictory training signal anyway. `len(selection)` then counts objects while
`len(store)` counts records; the docs must say so.

*Recommendation:* (a). Change the stub: `Selection.__iter__` yields `Digest` in physical order.

### Q2. Should a saved selection outlive its snapshot?

*Background.* Global rows are valid for exactly one snapshot: any commit that merges index files
renumbers them (#27, #41). GC keeps a snapshot only while it is among the newest 2 or younger
than 24 hours (#45). A team that saves `train.sel` once and trains from it for weeks while the
store still receives updates loses the snapshot and gets "re-open with `snapshot=`", which then
fails because the snapshot was collected.

*Options.*
- **(a) Rows only** (the current FORMAT.md 11). Users must pin a snapshot by raising GC retention
  or re-run the query after updates. Simple, but it breaks the "select once" promise as soon as
  the store changes.
- **(b) Rows plus digests.** Add `digests.npy` (32 bytes per object, aligned with `rows.npy`).
  `load` uses the rows when the snapshot matches (fast, no lookups). Otherwise
  `load(store, path, remap=True)` maps digests to rows of the current snapshot with `find_many`
  (measured at 1.4 µs per digest: about 2.5 minutes for 10^8 objects). Objects deleted since then
  are reported (dropped or an error, as the caller chooses). Cost: the file grows from 8 to
  40 bytes per object (4 GB for a 10^8-object selection).
- **(c) Snapshot pins.** A pin file under the store that GC respects. It protects the snapshot
  indefinitely, along with all its garbage, and adds new state and a new failure mode
  (forgotten pins).

*Recommendation:* (b). Digests are the stable identity of content, and storing them makes a
saved selection a durable artifact; rows stay the fast path. `remap` defaults to `False`, so
using a different snapshot is always an explicit choice.

### Q3. How are materialized columns encoded in the saved file?

*Background.* FORMAT.md 11 says "one `.npy` array per column" but not how NULLs (every user
column is nullable, FORMAT.md 10.2) or TEXT/BLOB values are stored. `.npy` cannot hold
variable-length strings without pickled object arrays, which are unsafe to load and not allowed.

*Options.*
- **(a) Typed arrays with an optional null mask.** INTEGER -> `<i8`, REAL -> `<f8`; TEXT and BLOB
  -> two arrays, `columns/<name>.offsets.npy` (`<u8`, n+1 entries) and `columns/<name>.data.npy`
  (`u1`, UTF-8 for TEXT); `columns/<name>.null.npy` (`bool`) present only if any value is NULL.
  Every type, memory-mappable, no pickle. About 40 lines.
- **(b) INTEGER and REAL only** (plus the null mask); TEXT/BLOB columns refused in `save`. Simpler,
  covers numeric labels, but string labels ("cat", "dog") are common and would force users to
  map them to integers themselves.
- **(c) Fixed-width byte strings** (`S<max length>`) for TEXT/BLOB. One array, but a single long
  value makes every row that long.

*Recommendation:* (a).

### Q4. Which random number generator defines shuffle, split and sample?

*Background.* Stream order must be a pure function of its arguments (design.md 5.6), and resume
recomputes the order from the saved state. NumPy's `Generator` does not promise the same stream
across NumPy versions (NEP 19), so a job resumed after a NumPy upgrade could silently get a
different order, repeating some items and skipping others. Separately, an exact shuffle of 10^9
objects by materializing a permutation costs 8 GB and about 100 s per worker per epoch.

*Options.*
- **(a) NumPy `Generator(PCG64(seed))`**: least code; version risk above; materialized
  permutations.
- **(b) Our own counter-based functions**, written with NumPy integer ops: SplitMix64 to hash
  `(seed, epoch, purpose, value)` for splits and sampling, and a keyed Feistel permutation with
  cycle-walking for shuffles. The i-th element of a permutation of `[0, N)` is computed directly,
  so a worker computes only its own positions: exact shuffle at any scale in O(items it reads)
  memory, and resume is a jump rather than a skip. The output is fixed by our own code, so it is
  stable across NumPy and Python versions. Tests pin known outputs. About 60 lines.

*Recommendation:* (b). One caveat: a Feistel permutation is not a perfectly uniform random
permutation, but with 4+ rounds of a good round function it is statistically indistinguishable
for shuffling purposes. The test suite checks uniformity of positions and pairwise order.

### Q5. Reshuffling a subset (#40): now or later?

*Background.* #40 postponed `optimize(reshuffle=<Selection>)` to this milestone. Its use: one
batch was ingested in a correlated order (class by class) and the user wants to fix only that
batch without rewriting the whole store. Random placement within a batch (#24) already handles
this whenever the batch fits in the 256 open shards (about 512 GB), and `reshuffle=True` handles
the rest at the cost of a full rewrite.

*Options.* (a) Implement now: about 100 lines on top of the existing reshuffle code, plus crash
and property tests. (b) Defer until someone needs it; keep the stub's `reshuffle: bool`.

*Recommendation:* (b). Nothing in streaming depends on it, and the bulk case is covered. It stays
on the list of later features.

## 3. Smaller choices made without asking (flag any you disagree with)

- `Store.stream(selection)` requires `selection.snapshot == store.snapshot`, otherwise
  `ValueError` with the fix in the message.
- Sparse chunks: split where the gap between selected objects exceeds 1 MiB (design.md 5.6);
  objects larger than the chunk size are read on demand, never prefetched whole.
- `uneven="repeat"` pads a rank from the start of its own sequence; `"truncate"` cuts every rank
  to the smallest rank's count. Both apply per epoch.
- Prefetch uses 4 threads per stream by default (internal, not a public parameter until the
  benchmarks say it should be).
- `Item.read()` returns `bytes` (a copy out of the chunk buffer), as in the stub. A zero-copy
  `memoryview` variant waits for a measured need.
- `split` hashes each member's value with SplitMix64 of `(seed, value)`; for `by="digest"` the
  value is the first 8 bytes of the digest, for a column or key it is the SHA-256 of its
  canonical encoding (per value in Python, about 1 µs each: ~17 minutes at 10^9 rows,
  acceptable for a rare operation).

## 4. After implementation (2026-12-14)

Q1-Q4 accepted as recommended (#47-#50). Q5 (#51, defer subset reshuffle) was not asked
explicitly and is still proposed.

**Changes from the design found while building** (proposed as #52-#54):

- *Units are dealt to workers, and windows are formed per worker* (design.md said windows are
  dealt). Dealing 16-unit windows leaves most slots empty for small selections or many slots
  (a 10^6-object selection has ~100 windows for 256 slots), and truncation would then cut
  everything. Dealing units balances to within about one unit; mixing within a worker's window
  is unchanged.
- *A unit is "the selected objects of one chunk"*, and sparse gaps are skipped at read time,
  not by splitting units. The plan then depends only on which objects are selected, so a lazy
  `all()` (planned from the chunk table, no row array) and a saved copy of it stream the same
  order, and a resume can't silently diverge between the two. Objects stored in more than
  64 MiB are read when used (a fixed constant, not `prefetch_bytes`, so the order never depends
  on the memory setting).
- *Stream state* gains `shuffle`, `window`, `num_workers` and `uneven`: all of them change the
  order, so resuming with a different value must be refused. `worker=None` iterates a whole rank
  (its workers in turn, as a `DataLoader` delivers them); only that stream can report
  `state_dict`, while a single worker's stream can load a rank state and skip its share.
- *Selection parameters* are restricted to int, float, str and None, so the spec stays JSON and a
  loaded selection can re-run its query (bytes parameters would not round-trip).
- `Selection`'s helpers stayed private; the public surface is the stub's.

**Open question: window memory (the stub promised memory "at `prefetch_bytes`").** Mixing the
objects of `window` units means holding all of them: with 64 MiB chunks and `window=16`, about
1 GiB per worker plus `prefetch_bytes`, so ~10 GiB per node with 8 workers. Options:
(a) keep `window=16` and document ~1.3 GiB per worker; (b) default `window=4` (~256 MiB plus
prefetch; less mixing, still about 2,500 objects of 100 KB mixed from 4 shards); (c) cut chunks
into smaller read units (for example 16 MiB) for streaming, so 16 windows still fit in 256 MiB at
4x the requests. The default only affects order and memory, not the format, so it can also wait
for the IID-quality benchmark (B9). Recommendation: (b) now, revisit with B9.

*Resolved (user, 2026-12-14):* (b), `window=4`; it is user-controlled, so documenting the memory
cost is what matters (#55). #51-#54 accepted.
