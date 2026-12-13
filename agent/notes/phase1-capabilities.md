# Phase 1: capability classification (dev-only)

Revised 2026-12-13 after review rounds 1-3 (see `phase1-review-*.md`, decisions #11-#27).

**core v1** = in the first release; **later** = designed for, not built; **non-goal** = we
say no. Each line names the core problem (P1..P8) it serves.

## Large-object handling
| Capability | Class | Why |
|---|---|---|
| Streaming writes from file/iterable without holding the object (`put(fileobj)`) | core v1 | P3: multi-GB objects must ingest in O(chunk) memory |
| File-like streaming reads (`Store.open`, seekable) | core v1 | P3 |
| `copy_to(ref, path)` (stream to file) | core v1 | P3: the common "extract this checkpoint" case |
| Range reads (`read(ref, offset, size)`) incl. inside compressed objects | core v1 | P2, P3: analysis tools read headers/slices of huge files |
| Zero-copy `memoryview` of raw (uncompressed) entries via mmap | core v1 | P3: hand tensors to NumPy/PyTorch without copies |
| Seekable zstd frames for all compressed entries | core v1 | P3: makes range reads of compressed objects O(frame) |
| 4 KiB alignment of entry data (writer default) | core v1 | enables zero-copy + direct I/O without rewrite |
| O_DIRECT / GPU direct-storage read paths | later | needs measurements and hardware; alignment keeps the door open |
| Parallel decompression of one huge object | later | frames make it possible; only worth it if a benchmark shows it |
| Size limits | core v1 | none below ZIP64 (2^64); frame size <= 1 GiB; documented |

## Keys and identity
| Capability | Class | Why |
|---|---|---|
| SHA-256 digest as content identity | core v1 | P7, integrity, cross-checkable with `sha256sum` |
| User keys (unique strings) mapping to digests | core v1 | P2: analysis tools look up by name |
| Many keys -> one content (dedup) | core v1 | P7 |
| Same key, different content on re-ingest: error / replace / skip policy | core v1 | P8: idempotent, safe ingest |
| Aliases as a separate concept | non-goal | two keys pointing at one digest already are aliases |
| Lookup by other hashes (MD5, SHA-1) | non-goal | users can store them as metadata columns |

## Metadata and selection
| Capability | Class | Why |
|---|---|---|
| Declared typed columns per record | core v1 | P6: indexable filters |
| Select by SQL WHERE fragment with bound params | core v1 | P6: no DSL to learn or maintain |
| Add columns later | core v1 | schemas evolve |
| Free-form JSON metadata column | later | convenience; JSON1 makes it cheap to add |
| Serializable selection spec (snapshot + where + split + sample) | core v1 | P6: reproducible subsets without re-sharding |
| Saved selections (rows + materialized columns, FORMAT §11): select once, stream many | core v1 | P4, P6: queries over 10^9 records are paid once |
| Columnar (Parquet) metadata export for heavy analysis | later | only if SQLite + indexes + saved selections prove insufficient |

## Splits and sampling
| Capability | Class | Why |
|---|---|---|
| Deterministic hash splits (by digest default, or by key or a column) | core v1 | P6, P7: digest splits keep duplicates on one side |
| Seeded sampling (n or fraction) | core v1 | P6 |
| Stratified splits | later | can be done by selecting per stratum |

## Ingest
| Capability | Class | Why |
|---|---|---|
| From iterables of (key, data/fileobj/path, meta) | core v1 | the primitive all others reduce to |
| From a directory tree / file list | core v1 | most common migration path (P1) |
| From tar / WebDataset shards | core v1 | main migration path from the main competitor |
| From ZIP files | later | easy, lower demand |
| From another blobhoard store (with selection) | core v1 | subsets/exports; also how compaction works internally |
| Resumable, idempotent ingest (skip present keys; commit every N bytes) | core v1 | P8: multi-hour ingests on shared clusters get killed |
| Parallel ingest (thread pool for hash + compress) | core v1 | ingest is CPU-bound with zstd; GIL released |
| Parallel multi-writer ingest | non-goal (v1) | single writer by design; parallelism is within the writer |

## Lifecycle
| Capability | Class | Why |
|---|---|---|
| Snapshots (immutable, numbered); open any retained snapshot | core v1 | P6, P8: reproducibility, safe reads during writes |
| Deletes via tombstones | core v1 | P8 |
| Compaction (shard rewrite by dead ratio; index merge) | core v1 | otherwise deletes never free space |
| GC with retention period | core v1 | |
| Automatic geometric merging of index and catalog files at commit | core v1 | keeps file count ~log N (P1, P4) |
| `optimize` (one index, one catalog, compact, merge small shards) | core v1 | static, read-heavy stores (#26) |
| Random placement within a batch + `reshuffle` across batches | core v1 | fast near-IID streaming (#24) |
| Snapshot tags/names | later | numbers suffice for v1 |

## Compression policy
| Capability | Class | Why |
|---|---|---|
| zstd level per writer, auto-skip incompressible | core v1 | storage + throughput |
| Per-object codec override (`compress=False`) | core v1 | users know their payloads |
| Dictionaries (train, version, store) | later | no gain above ~100 KB objects |
| Other codecs | non-goal | |

## Integrity
| Capability | Class | Why |
|---|---|---|
| `verify` levels: quick (files, sizes, index hashes), structure (CD vs index), full (SHA-256 of every object) | core v1 | |
| Rebuild index from shards | core v1 | the point of using a self-describing container |
| Crash-safe commit (write, fsync, link manifest) | core v1 | P8 |
| Optional SHA-256 check on read | core v1 | cheap insurance for analysis tools |
| Repair (salvage objects from damaged shards) | later | rebuild + re-ingest covers most cases |

## Streaming
| Capability | Class | Why |
|---|---|---|
| Framework-agnostic iterator with rank/worker partitioning | core v1 | P2 |
| Chunk shuffle (index chunks permuted, 16-chunk windows) as default; exact shuffle option | core v1 | P3, near-IID at sequential speed |
| Exact resume (same world size) | core v1 | P6 |
| Elastic resume (different world size) | later | MDS has it; needs a world-size-independent order. Q11 |
| PyTorch `IterableDataset` adapter (extra) | core v1 | dominant consumer |
| Map-style `Dataset` adapter (random access by index) | core v1 | trivial on top of `get`; uses existing samplers |
| JAX/Grain adapter (extra) | later | Grain's RandomAccessDataSource maps onto `get` directly |
| Fork safety | core v1 | DataLoader forks |
| Epoch-equalized counts across ranks | core v1 | avoids collective hangs |

## CLI
| Command | Class |
|---|---|
| `ls`, `stat`, `get`, `put`, `ingest`, `select`, `verify`, `optimize`, `gc`, `snapshots`, `export` | core v1 (thin over API) |
| Alternative container to ZIP | later | only if ZIP overhead > ~2% of ingest time is measured |
| `train-dict` | later (with dictionaries) |
| `query` (raw SQL over the catalog) | later (users can open the SQLite file read-only) |

## Remote storage
| Capability | Class | Why |
|---|---|---|
| fsspec / S3 backend | later | needs only immutable files, range reads, and create-if-absent for the manifest (S3 If-None-Match) |
| Local caching of remote shards | later | MDS's niche; not needed on a shared FS |

## Concurrency model
- One writer (advisory `LOCK` file, O_EXCL), any number of readers, readers never lock.
- Reader during a commit: sees the snapshot it opened; `refresh()` moves to the newest.
- Two writers (lock broken or ignored): both can write shards; exactly one `link()` of
  `snapshots/<n>.json` succeeds; the loser gets `ConcurrentCommitError`, its files are garbage
  for GC. No corruption, no lost committed data.
- Reader older than retention while GC runs: may get `FileNotFoundError` wrapped as
  `SnapshotExpiredError` telling it to reopen.
- Writer crash: lock file remains; `writer(break_stale_lock=True)` after checking host/pid.
