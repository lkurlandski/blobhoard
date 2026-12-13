# Project kickoff brief (verbatim from the user, 2026-12-13)

This is the original brief. Phase 0 is complete; some Phase 0 specifics were changed later
by the user (see `status.md` and `../decisions.md`), which take precedence over this text.

---

# Project kickoff: a sharded, content-addressed blob store for Python

Working package name: **`blobhoard`** (rename everywhere if I choose a different name).

You are helping me build a fast, dependable Python library for storing, retrieving and streaming large collections of binary objects. It is meant for data that is a poor fit for a normal database. It should work for any kind of data: executables, images, video, audio, documents, archives, serialized tensors, model checkpoints and so on. **The defining trait of our workload is that individual objects tend to be large**: typically hundreds of KB to many MB, sometimes far more. Collections run to millions of objects and live on distributed HPC filesystems such as Lustre and GPFS. The main consumers are ML training and evaluation jobs, plus analysis tools that need fast access to individual objects.

Work in phases. **Stop at the end of each phase and wait for my review before starting the next.** Do not write library code until I approve the design from Phase 1.

---

## Background: ideas from an initial brainstorm

Everything in this section came out of an early brainstorming session. **None of it is a final decision.** These are candidate ideas and a reasonable starting point, but every one should be revisited in Phase 1 and either confirmed, changed or replaced. Weigh each idea against real alternatives, such as a custom container format, tar-based shards or other layouts. Treat "we already thought of this" as no evidence that it's right. Where you keep an idea, say why it beats the alternatives. Where you drop or change one, explain what was wrong with it.

**Container idea: a strict, documented subset of ZIP.** This idea was favored over a custom raw format mainly because standard tools can open the files for quick debugging and the ZIP spec is stable. A custom format could offer finer control (alignment, index design, built-in metadata), so this trade-off deserves a fresh look.
- Entries are stored without ZIP-level compression (method 0, STORED). ZIP64 is always on.
- Each entry's name is the hex SHA-256 of its *original, uncompressed* content. This makes central directory records fixed-width.
- Each object is compressed individually before it is stored, normally with zstd. Optional zstd dictionaries can be trained per data type. Objects that don't compress usefully are stored raw. The codec and dictionary ID are recorded for each entry.
- Alignment is controlled per entry by padding the *local header's* extra field, the way Android's `zipalign` does. This keeps central directory records fixed-width.
- Standard tools (`unzip -l`, `7z`) must still be able to open shards for quick debugging. They are not the supported interface; the library is.

**Layout ideas.**
- Shards are grouped by hash prefix (for example, `000`–`fff`). A prefix can be split into smaller slices or packs when shards get large.
- Writes happen in batches; heavy concurrent writing is a non-goal. A batch writes new shard files and never modifies old ones in place. Compaction rewrites shards to drop deleted entries.
- Each shard gets a sidecar index: a sorted, fixed-width binary table `(digest, data_offset, length, codec, dict_id, …)` that can be memory-mapped and binary-searched with no parsing. It must be possible to rebuild it from the ZIP itself.
- A metadata database holds keys and user metadata. Small objects may optionally be stored inline in the database, but large objects are the main focus. SQLite on parallel filesystems handles concurrent writers badly, so design for one writer, plus read-only snapshots that training jobs can load cheaply.

**Read-path ideas.**
- Single reads: `pread` or `mmap` at the offset from the index, rather than going through `zipfile`.
- Streaming: assign shards to workers (and ranks, for multi-node runs), read large sequential chunks, slice objects out by offset, and shuffle with a buffer. On HPC filesystems, the number of I/O calls matters more than CPU time per call.
- Integrity: skip CRC32 checks when reading. SHA-256 verification after decompression is optional.

---

## Phase 0: project setup for agent-driven development and an AI-free release

(Complete. See `status.md` for what was built and how it differs from the original request.)

---

## Phase 1: planning and design

The goal of the project is to be **more efficient, more convenient and simpler** than the alternatives. Every feature and API decision must trace back to a concrete problem we solve *better* than existing tools. If we can't show that we are better at something, we either cut it or document that we are only on par.

### 1. Problem statement and competitive analysis

Research (with web search where useful) and write a comparison of the realistic alternatives for storing and serving millions of large objects. Include at least:
- raw files in directories
- WebDataset (tar shards)
- LMDB
- SQLite blobs
- HDF5
- Parquet/Arrow with binary columns
- TFRecord
- MosaicML Streaming (MDS)
- Google ArrayRecord
- zarr
- object storage (S3-style)
- plain ZIP via `zipfile`

For each one, give concrete strengths and failure modes for *this* workload. Examples: inode and metadata-server load on Lustre, no random access, mmap and locking problems on network filesystems, write amplification, size limits or poor handling of large variable-size values, needing to load a whole object into memory, opaque formats, setup or dependency weight, multi-node data-loading ergonomics.

From this, produce:
- **The core problems**, stated sharply. Examples: millions of files overwhelming the filesystem's metadata servers; needing both random access and fast streaming; handling large objects without excessive memory or copying; deduplication; safe batch ingest; reproducible subsets and splits; multi-node loading.
- **Our "better than" claims.** Each one must be specific and testable: "X is better than Y at Z, measured by M." Every claim needs a benchmark or a demo in the plan that will show it once the implementation exists.

### 2. Re-evaluate the brainstormed ideas

Go through every idea in the Background section: the container format, naming by content hash, compressing each object separately, alignment, hash-prefix sharding, immutable batch shards and compaction, the sidecar index, the metadata database and SQLite's role, and the read and streaming strategy. For each one, list the realistic alternatives, compare them against the core problems and the competitive analysis, and recommend keeping, changing or replacing it. Flag the choices that are hardest to reverse (especially the on-disk format) and give those the most scrutiny.

### 3. Capabilities

Build on whatever design survives the re-evaluation. Classify each candidate as **core v1**, **later**, or **non-goal**, with a one-line justification tied to the core problems. Consider at least:
- **Large-object handling:** streaming writes and reads without holding whole objects in memory (file-like handles), zero-copy access where possible (`mmap`/`memoryview`), and range reads within an object. Also consider compression that doesn't block partial reads, such as seekable zstd frames for very large objects, alignment for `mmap` and direct I/O, and size limits.
- Keys: content hash as the primary key; optional user keys and aliases; behavior when the same content arrives under two keys (deduplication).
- Metadata: a per-object user metadata schema, queries/filters for selecting subsets, and named collections or views.
- Deterministic splits and sampling (by hash or by metadata).
- Batch ingest from directories, file lists, iterables, tar/WebDataset, ZIP, and existing stores, with resumable and idempotent ingest.
- Deletes via tombstones, compaction and garbage collection; store snapshots and versions (immutable shard sets as dataset versions).
- Compression policy: codec per entry, levels, automatically skipping incompressible data, training and versioning dictionaries.
- Integrity: `verify`/`fsck`, rebuilding indexes from shards, crash safety during ingest (atomic renames, write-then-publish).
- Streaming: framework-agnostic iterators; optional PyTorch `IterableDataset`/`Dataset` and JAX/grain adapters as extras; rank and worker sharding; a shuffle buffer; resumable iteration state for checkpointed training; fork safety for file handles.
- A CLI (`ls`, `get`, `put`, `ingest`, `stats`, `verify`, `compact`, `export`, `train-dict`…). Keep it thin over the Python API.
- Remote or object storage (for example, via fsspec). Probably "later," but make sure the design doesn't rule it out.
- Concurrency model: one writer, many readers. Define exactly what happens if this is violated.

### 4. Public API

Write the public API as typed Python stubs with docstrings and short usage examples for the main workflows:
- creating a store and ingesting a batch
- `get` by hash or key, including streaming a large object to a file or reading a byte range
- selecting a subset by metadata
- streaming a shuffled subset across 4 nodes × 8 workers
- resuming a stream from a checkpoint
- verifying and compacting a store

Aim for a small surface: the common cases should be one obvious call. Compare the ergonomics against the WebDataset and LMDB equivalents for the same tasks, side by side.

### 5. On-disk format specification

Write a short, precise public `FORMAT.md` that fully specifies:
- the ZIP subset used
- the entry naming scheme
- the codec and dictionary encoding
- alignment rules
- the sidecar index layout
- the directory structure
- store-level metadata and versioning, including a format version field

This is the contract that lets the format exist without ongoing maintenance, so make it precise.

### 6. Implementation strategy

Provide:
- Module layout and the responsibilities of each module.
- Dependencies, kept minimal and justified one by one. NumPy and zstd are probably acceptable; framework adapters go in optional extras.
- Milestone order, with each milestone independently testable.
- Testing strategy: property-based round-trip tests, format conformance against `zipfile`, `unzip` and `7z`; crash and interruption tests for ingest; corruption tests for `verify`; large-object tests that check memory stays bounded.

### 7. Benchmark plan

Design a reproducible benchmark suite (methodology only; we'll run it later in a controlled environment). It should compare us against the most relevant competitors (at least raw files, WebDataset, LMDB and SQLite) on:
- ingest throughput
- random-read latency
- streaming throughput (single process and multi-worker)
- peak memory when handling large objects
- open/startup time
- metadata operations (file count and inode use)
- storage overhead

Use synthetic data across several size distributions, weighted toward large objects (hundreds of KB to hundreds of MB, heavy-tailed). Note which measurements need a real parallel filesystem.

### Phase 1 deliverables

- Public: `docs/design.md`, `docs/FORMAT.md` and the API stubs.
- Private (in the agent area): the competitive analysis, the re-evaluation of each brainstormed idea with a recommendation, the capability classification, open questions for me, and a ranked list of the riskiest assumptions.

Then stop and wait for my review.

---

## Working rules for all phases

- Prefer simple, boring solutions. Every abstraction must justify the complexity it adds.
- Measure before optimizing. When benchmarks are eventually run, record the environment and the commit hash.
- When a decision is uncertain and expensive to reverse (format details, public API names, dependencies), ask me rather than guess. Record decisions in the decision log.
- Keep the public/private boundary intact at all times. Run the release guard before declaring any phase done.
