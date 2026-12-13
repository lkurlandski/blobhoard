# Phase 1: re-evaluation of the brainstormed ideas (dev-only)

Legend: **Keep**, **Change**, **Replace**, **Defer**. "Reversibility" says how expensive it is
to change after users have data: *format* (needs a migration tool or reader support forever),
*API* (deprecation cycle), *internal* (free).

Core problems referenced as P1..P8 (see `phase1-competitive-analysis.md`).

---

## 1. Container: strict ZIP subset — **Keep, with changes.** Reversibility: format (highest).

Alternatives considered:

| Option | For | Against |
|--------|-----|---------|
| ZIP subset (brainstorm) | `unzip -l`, `7z l`, `zipfile`, `bsdtar` can list/extract; central directory at the end lets us rebuild our index by reading only the tail of each shard; method field records the codec; ZIP64 handles any size; stable 30-year spec | Local headers + CD cost ~250 B/object (<0.1% at 300 KB); CRC32 must be computed on write; ZIP64 rules are fiddly; padding must go in an extra field |
| tar (WebDataset-compatible) | Universal; could be read by WebDataset directly | No directory: rebuilding an index means reading the whole shard (TBs); no codec field; 512 B granularity only; sizes > 8 GiB need GNU/PAX extensions; no way to pad without dummy members |
| Custom format | Full control (alignment, index inside the file, checksums) | Zero tooling: a user with a broken store and no Python has nothing; we would own a spec forever; we lose the "open it with any tool" debugging story |
| Riegeli/ArrayRecord | Proven, fast | C++ dependency; records by ordinal; not inspectable with stock tools |

Why ZIP wins: it is the only option that is (a) inspectable with stock tools on every
cluster, (b) self-indexing from the tail so the sidecar index is rebuildable cheaply, and
(c) able to say "this member is zstd" in a field tools understand. The overhead is
negligible for our object sizes.

Changes vs. the brainstorm:

- **Compressed entries use ZIP method 93 (zstd, APPNOTE 6.3.7) instead of method 0 with
  pre-compressed bytes.** With method 0, `unzip` extracts the *compressed* bytes, CRC32 and
  "uncompressed size" describe the wrong thing, and the codec must live in a private field.
  With method 93, CRC32 and sizes describe the original object, the codec is in the standard
  method field, and tools that support zstd-in-zip (Python 3.14 `zipfile`, recent libarchive,
  recent 7-Zip; to verify) extract the original object. Tools that don't support 93 still
  list every entry and fail only on extraction, with a clear "unsupported method" message.
  Incompressible objects stay method 0 and extract everywhere. **Open question Q1.**
- **Alignment padding uses the Android alignment extra field (ID 0xD935)** that `zipalign`
  writes, instead of an ad-hoc padding blob. It is already understood by Android tooling and
  ignored by everything else; using a documented ID avoids inventing one. Its u16 alignment
  field caps alignment at 32 KiB, which is enough (see 4).
- **Deterministic headers**: fixed DOS timestamp (1980-01-01 00:00), no comments per entry,
  fixed attributes. Same inputs + parameters produce byte-identical shards.
- **The CD has no padding field, so CD records are a fixed 138 bytes** (46 + 64-byte name +
  28-byte ZIP64 extra). The brainstorm's reason for fixed width is weak now (we never parse
  the CD on the hot path), but it costs nothing and makes rebuild trivially vectorizable.
- Writer never uses data descriptors (flag bit 3): it writes a placeholder local header,
  streams the data, then patches CRC/sizes with `pwrite`. Shards are private files until the
  commit, so seeking back is safe. Data descriptors with STORED entries are badly supported by
  streaming readers.

## 2. Naming entries by SHA-256 of the original content — **Keep.** Reversibility: format.

Alternatives: BLAKE3 (2-5x faster, but a compiled dependency and less universal); BLAKE2b
(stdlib, ~1 GB/s, rarely used for content addressing outside a few tools); xxh3/xxh128
(not collision-resistant: unsuitable as identity); user keys as names (no dedup, unbounded
name length, breaks fixed-width CD); sequential ids (no dedup, no self-verification).

SHA-256 with SHA-NI runs ~1.5-2 GB/s/core via hashlib, which is below zstd level-3
compression cost, so hashing is not the ingest bottleneck. It matches `sha256sum`, OCI,
Hugging Face and many dataset manifests, so users can cross-check without our library. The
hash is of the *original* content, so recompressing never changes identity.

Change: keys (user names) are first-class in the catalog; the digest is the identity of
*content*, the key is the identity of a *record*. Every stored object must be referenced by
at least one record (a key-less put gets the hex digest as key). That makes GC well-defined.
**Open question Q5.**

## 3. Compressing each object separately (zstd), dictionaries per data type — **Change.**
Reversibility: format for the codec set; internal for the policy.

- Per-object compression: **Keep.** Per-chunk/per-shard compression (WebDataset `.tar.zst`,
  ArrayRecord group_size > 1) destroys random access; our objects are big enough that
  per-object compression loses almost nothing in ratio.
- zstd as the only codec in v1: **Keep.** It is in the stdlib from 3.14 (`compression.zstd`)
  and `backports.zstd` provides the identical API on 3.12/3.13 [w]. lz4/brotli/gzip add
  dependencies or speed/ratio points nobody needs here.
- **Change: zstd entries are written in the Zstandard Seekable Format** (independent frames
  of fixed decompressed size, default 2 MiB, plus the standard seek-table skippable frame at
  the end) [w]. This gives range reads inside compressed multi-GB objects (decompress at most
  one frame per boundary), parallel decompression later, and it is still an ordinary zstd
  stream for `zstd -d` and for zip tools (they skip skippable frames). Cost: ~30 bytes +
  8 bytes/frame and ~1-3% ratio loss from frame independence (to measure). We apply it to
  every zstd entry rather than only to "very large" ones: one code path, negligible cost.
- **Change: dictionaries deferred to "later".** Dictionaries pay off for objects of a few
  KB to tens of KB; beyond ~100 KB zstd's own window learns the context and dictionary gains
  vanish. Our workload is hundreds of KB and up. Dictionaries also add a versioned artifact
  that every reader must find, plus training tooling. The format reserves room (flags in the
  index, zstd's own Dictionary_ID field) so they can be added in a minor version without
  breaking v1 readers of v1 stores. **Open question Q3.**
- Incompressible detection: compress the first frame (or first 2 MiB); if it saves < 5%,
  store the object raw (method 0). Policy only; adjustable without format change.

## 4. Alignment via local-header padding — **Keep, change the rule.** Reversibility: low
(per-shard writer parameter; compaction can re-align).

Why align at all: page-aligned raw entries can be mmap'd and handed to NumPy/PyTorch
zero-copy with any dtype alignment; O_DIRECT and GPU direct-storage paths need 4 KiB aligned
offsets. Without alignment these must copy.

Alternatives: no alignment (saves ~2 KiB/object average); 64 B (dtype-safe only); 4 KiB
(page); 1 MiB (Lustre stripe). 1 MiB alignment would waste ~0.5 MiB/object: absurd at
300 KB. Stripe crossing costs at most one extra RPC per object, irrelevant for large objects.

Recommendation: alignment is a per-shard writer parameter recorded in the shard comment,
power of two up to 32 KiB, **default 4096**. Readers never assume alignment; they read the
data offset from the index. Overhead: ~2 KiB/object average = 0.7% at 300 KB median, 2% at
100 KB. **Open question Q2** (alternative default 64).

## 5. Hash-prefix sharding (000-fff) with slices — **Replace** with size-bounded,
append-order shards per batch. Reversibility: internal (readers follow the index).

What prefix sharding buys: locate an object's shard from its hash without an index;
writers can partition work by prefix. What it costs:
- **File explosion on small batches.** A batch of 1,000 objects lands in up to 4,096 prefixes:
  4,096 new tiny shards per batch. Every batch multiplies file count, which is exactly P1.
- **Destroys locality.** Objects ingested together (one dataset, one split, one source) are
  scattered across all shards, so streaming a subset touches every shard.
- **Splitting/rebalancing prefixes** is the complex part of the brainstorm and exists only to
  fix the problem prefix sharding creates.

With a digest index (6), lookup needs no hash-derived placement. So: a batch writes shards in
arrival order, rolling over at a target size (default 2 GiB, Q6); objects larger than the
target get their own shard. File count = data size / target size, independent of batch size
and object count. Users who want locality for subsets get it by ingesting related data
together (documented), and compaction can re-cluster later (e.g. by a metadata column).

## 6. Per-shard sidecar index — **Change** to a per-batch index covering all shards of the
batch, LSM-style. Reversibility: format (index layout), but rebuildable from shards.

Problems with one sidecar per shard: lookup by digest has to probe every shard's sidecar
unless placement is hash-derived (which we just dropped); it doubles the file count.

Alternatives: one global index rewritten each commit (O(total) write per batch); SQLite
B-tree for locations (4-5 small page reads per cold lookup, slow bulk scans for planning);
per-batch index files merged in the background (chosen; like git packfiles and LSM trees).

Chosen layout (git pack `.idx` v2 is the precedent): header, a fanout table on the top bits of
the digest, a sorted digest column (32 B/entry), a location column (32 B/entry: shard, method,
flags, data offset, stored size, original size), a shard table, and a SHA-256 trailer. Columnar
so a lookup touches the fanout page, ~1 digest page and 1 location page; a NumPy `memmap`
gives the whole table without parsing for stream planning. 64 B/object: 640 MB at 10^7
objects, mmap-shared by all workers on a node.

A snapshot lists its index files; readers search each (K binary searches, K small).
`compact --index-only` (or automatically when K > 16) merges index files without touching
shards. Every digest appears in exactly one index of a snapshot. The index is rebuildable from
the shards' central directories plus one local-header read per entry.

## 7. Immutable batch shards and compaction — **Keep.** Reversibility: internal.

Never modify a published file. A batch writes new shards, a new index, a new catalog, and a
new snapshot manifest. Deletes write a sorted "deleted digests" file referenced by the
snapshot (tombstones) and remove records from the catalog. Compaction rewrites shards with
many dead bytes (threshold, default 25%) and merges indexes; GC removes files no retained
snapshot references, after a retention period (default 24 h) so pinned readers keep working.

## 8. Metadata database and SQLite's role — **Keep SQLite, change how it is used.**
Reversibility: format (catalog schema), medium.

Brainstorm: SQLite for keys + metadata, single writer, read-only snapshots for jobs.

Alternatives: Parquet (pyarrow dependency, no point lookups without extra machinery); JSON
lines per batch (no queries, O(N) load); LMDB (same locking issues, no query); our own
binary key index (no queries, more format to own).

How we use SQLite so that it is safe on Lustre/GPFS regardless of mount options:
- **Published catalogs are immutable files**, one per snapshot (`catalog/<n>.sqlite`), opened
  by readers with `?immutable=1` (no locks, no journal, no change detection). Nothing ever
  takes a lock on the parallel FS.
- The **writer works on a private copy** (in the store's `tmp/`, opened with the `unix-none`
  VFS, `journal_mode=OFF`, `synchronous=OFF`); crash safety comes from the snapshot protocol,
  not from SQLite. On commit: `VACUUM INTO catalog/<n>.sqlite` (with 64 KiB pages for fewer
  RPCs), fsync, then publish the manifest.
- Cost: the catalog is copied in and out once per batch, O(catalog) ~ 100-300 B per record.
  At 10^7 records (~2 GB) that is seconds per commit; batches of large objects are hundreds of
  GB, so <2% overhead. If this bites, add per-batch catalog deltas (later). Risk R2.
- Readers that query a lot can load the catalog into memory (`Connection.deserialize`) or
  copy it to node-local disk; it is the only file read with small random I/O.
- **Small objects inline in the DB: Non-goal.** Not our workload; it would create a second
  storage path with different guarantees.
- User metadata is **declared columns** (INTEGER/REAL/TEXT/BLOB, nullable), so filters are
  indexable SQL; schema can gain columns later. Free-form JSON as a single extra column is a
  "later" convenience.

## 9. Read path: pread/mmap, skip CRC — **Keep, with specifics.** Reversibility: internal.

- Single reads: one `pread` of the whole stored entry (offset/size from the index). Raw
  entries: zero-copy `memoryview` into an mmap on request (`Store.view`). Compressed:
  decompress frame by frame into a caller buffer.
- CRC32: written (required for ZIP validity), never checked on read. SHA-256 verification is
  optional per call (`verify=True`) and in `verify`.
- File handles: per-process LRU cache of open shard fds (default 256), reopened after fork
  (pid check), so `Store` objects can be created before `DataLoader` forks.

## 10. Streaming: shards to workers, big sequential reads, shuffle buffer — **Change.**
Reversibility: API (sample order is user-visible through reproducibility).

Brainstorm: assign shards to workers/ranks, read large chunks, slice, shuffle with a buffer.

Problems: shard-level assignment gives uneven work with heavy-tailed sizes and coarse
shuffling; a data shuffle buffer costs buffer x object size memory (P3) and makes exact resume
depend on buffer contents.

Chosen: **shuffle the plan, not the data.**
1. Planning (vectorized over the index with NumPy): take the selected entries, sort by
   (shard, offset), and cut them into *read units*: runs of physically adjacent entries up to
   `read_size` (default 64 MiB) with gaps <= `max_gap` (default 1 MiB, read and discarded).
   A selected full store yields ~64 MiB sequential reads; a sparse subset degrades gracefully
   toward one read per object, which for >= 100 KB objects is still an efficient request.
2. Shuffle: permute read units with a seeded PRNG (seed, epoch); then group consecutive units
   into *windows* (default 16 units, ~1 GiB) and permute objects within each window. The
   resulting global order is a pure function of (selection, seed, epoch). Memory = prefetch
   depth, independent of object size. `read_size=0` gives an exact uniform shuffle (one read
   per object).
3. Partitioning: windows are dealt round-robin to the `world_size x num_workers` slots, then
   equalized so every rank yields the same count (truncate or repeat, user's choice) to avoid
   collective hangs.
4. Resume: state = (selection id, seed, epoch, samples yielded by this rank). The rank
   re-derives the plan and skips; with DataLoader's in-order round-robin over workers the
   per-worker offsets follow from the rank count (MDS does the same). Elastic resume to a
   different world size: later (Q11).
5. Prefetch: a small thread pool per worker issues the next units' preads ahead (I/O and zstd
   release the GIL), bounded by `prefetch_bytes`.

## Hardest to reverse, ranked

1. ZIP member encoding: method 93 + seekable zstd (Q1), naming by SHA-256 hex.
2. Index binary layout (rebuildable, but readers in the wild must read it).
3. Catalog schema (keys + declared columns, `records` table).
4. Snapshot manifest and commit protocol (link-based create-if-absent).
5. Public API names (Q10).

Everything else (shard size, alignment default, compression policy, shuffle parameters,
retention) is a writer or runtime parameter.
