# Status

- **Phase 0 (setup): done and approved, 2026-12-13.**
- **Phase 1 (design): complete pending the user's final look at the revised documents
  (2026-12-13).** Three review rounds (`agent/notes/phase1-review-{1,2,3}.md`); all open
  questions resolved (`agent/notes/phase1-questions-and-risks.md`).
  - Design (dev-only per #23): `agent/design/design.md`, `agent/design/FORMAT.md`,
    `agent/design/api/blobhoard/{__init__,torch}.pyi`.
  - Analysis: `agent/notes/phase1-competitive-analysis.md`, `phase1-reevaluation.md`
    (pre-review recommendations; superseded where decisions say so), `phase1-capabilities.md`,
    `zip-tool-probe.{md,py}`.
  - Decisions #11-#27 accepted by the user (2026-12-13).
- **Phase 1 committed** on `dev` (99c0919), not pushed.
- **Milestone 1 (format core): done and approved, committed on `dev` 2026-12-14** (not pushed).
  - `src/blobhoard/_errors.py`, `_zip.py` (ZIP subset encode/decode, NumPy directory parser),
    `_zstd.py` (seekable compressor, seek table, frame-level range reads), `_shard.py`
    (`ShardWriter` with an explicit compress switch, rollback and header patching;
    pread readers; `ShardFiles` LRU fd cache, fork-safe), `_index.py` (write, mmap reader,
    lookup, greedy chunking, verify, merge, rebuild, deletion lists).
  - Tests: `tests/test_{zip,zstd,shard,index}.py`, 72 new tests (hypothesis round trips,
    corruption cases, flat-memory check for 12 vs 48 MiB objects, a >4 GiB ZIP64 test behind
    `--run-slow`, conformance with `zipfile`, `unzip`, `7z`, `bsdtar`, `zstd -d`). The suite
    passes on 3.12, 3.13 and 3.14; `/check` and the guard are clean.
  - Decisions #28 (dependency bounds), #29 (code style from the user's cmpool reference) and
    #30 (optional, tunable compression; zstd needed only for compressed objects) and #31
    (no automatic compression mode; writer default `compress=False`) accepted.
    #30's writer options are in the API stub; the code half (lazy zstd) is in `_zstd.py`.
  - Directory parser vs `zipfile.infolist()`: measured 5.5x faster (0.64 vs 3.6 us/entry,
    py3.13, Xeon Gold 6544Y, at b3999bd + working tree); matters only for full-store rebuild
    or structure verification. Script and results: `agent/notes/dir-parse-bench.py`.
  - FORMAT.md clarified: the index trailer is 64-byte aligned too; shard paths may not have
    empty, `.` or `\` components.
  - Upstream report drafted, not filed: `agent/notes/cpython-zipfile-zstd-report.md`.
  - Deferred to later milestones: index writing and merging hold all rows in memory (fine
    up to ~10^8 objects; scale work is Milestone 3); `Index` has no explicit close.
- **Milestone 2 (store): done and approved, committed on `dev` 2026-12-14** (not pushed).
  - `src/blobhoard/_snapshot.py` (descriptor, manifests, `link(2)` publish, lock with stale
    breaking, fault hook), `_catalog.py` (working catalog in `tmp/` with `unix-none`, publish by
    `VACUUM INTO`, newest-wins reader, fork-safe), `store.py` (`Digest`, `Store`, `ObjectReader`,
    `Writer`, `create`, `open`); public names exported from `__init__.py`; errors `LockedError`,
    `ConcurrentCommitError`, `SnapshotExpiredError` added.
  - Writer: random placement over P open shards (seeded), roll-over at `shard_size`, dedup by
    rollback (within a batch and against the base snapshot), revival of deleted content without
    rewriting, deletes via `deleted_keys` + deletion list, `commit_every`, `abort`/`close`,
    incremental manifest stats.
  - Tests: `tests/test_{snapshot,catalog,store}.py`, 111 new (215 total pass, 3 skipped):
    hypothesis round trips of every read method and of newest-wins catalogs vs a dict model;
    crash injection at 10 points (subprocess + `os._exit`); broken-lock double writer; fork;
    flat memory for 16 vs 48 MiB objects (put, copy_to, open/read); corruption with
    `verify_reads`; expired snapshot.
  - Small Milestone 1 changes: `_shard.DuplicateError` (a `ValueError` carrying the digest),
    `entry_reader` made public, `OpenShard.__del__` fixed for a failed open (latent bug),
    `_index.check_path` public, `_index.contains_digest`.
  - Measured (local SSD, py3.13, at f7f664e + working tree): put ~196 us per 100 KB object,
    get by key ~43 us warm.
  - Decisions #32-#36 accepted. #36 made manifest `stats` normative: `len(store)` reads
    `stats.records`; a property test recounts objects, records and stored bytes from the files.
  - Deferred: parallel `put_many`/`threads` (Milestone 5), merge policy, `optimize`, GC,
    `verify` (Milestone 3); garbage left by crashes is collected by GC then.
- **Milestone 3 (maintenance and integrity): done and approved 2026-12-14.**
  - Decisions #37-#40 accepted by the user (index may omit dead entries; `min_dead_fraction`
    default 0.10; `Writer.repair()`; `reshuffle: bool` only). #41-#46 accepted after review
    (merge policy kept inside commit with no size cap; GC defaults kept, docstring warns
    against GC under long fixed-snapshot readers).
  - New modules: `_view.py` (snapshot view, moved from `store.py`, tolerates damaged files),
    `_maintain.py` (geometric merge at commit, `optimize` with compaction/undersized-shard
    merging/reshuffle, `gc`), `_verify.py` (`verify` at three levels, `plan_repair`).
  - `_index.py`: one streaming section writer; `merge_indexes` with dropped rows and shards in
    bounded memory (range-by-range k-way merge of lookup columns, prefix ties resolved by full
    digest); `find_many` (vectorized lookups); blockwise `Index.verify`; `check_unique`;
    `rebuild_index(keep=...)`. `write_index` now leaves out empty shards.
  - `_catalog.py`: `WorkingCatalog.absorb`, `merge` (newest-wins, tombstones kept unless the run
    starts at the oldest file), deferred index creation, 256 MiB cache, `Catalogs.iter_live`.
    Fixed a late-binding bug in `iter_live` found by the property test.
  - `_shard.ShardWriter.copy` (byte-for-byte entry copy). Public: `Store.verify`,
    `Writer.optimize/gc/repair`, `Problem`, `VerifyReport`, `GcReport`.
  - A reader whose catalog file was collected now gets `SnapshotExpiredError` (was a raw
    sqlite3 error).
  - FORMAT.md 7, 7.6, 7.8, 8, 10.3, 12 updated for #37 and the catalog-merge rule; stub and
    design.md updated.
  - Tests: `tests/test_{maintain,verify,scale}.py` plus additions to `test_index.py` and
    `test_catalog.py` (264 pass, 3.12-3.14): dict-model property test through
    optimize/reshuffle/gc; crash injection while optimizing (6 points); corruption of shards,
    directories, index files (trailer, header, lost file), deletion list, manifest stats, catalog
    records and catalog files, each verified and repaired where possible; bounded memory for
    merge/verify vs row count and for optimize vs object size.
  - Scale runs (`tests/test_scale.py --run-slow`, 7846132 plus the M3 working tree, Python
    3.13.9, x86_64, local NVMe, warm page cache):
    - index, 10^9 rows (80.1 GB): write 8 inputs 361 s; merge 8 -> 1 187 s, peak 706 MB;
      verify 113 s, peak 1185 MB (the per-row "seen" array is 1 byte per row); find 8.4 µs
      warm; find_many 1.4 µs per digest.
    - catalog, 10^8 rows (13.9 GB): write two halves 3008 s (row-by-row inserts through the
      writer, about 30 µs per row; a bulk-load path is a later optimization); merge 2 -> 1
      177 s; lookup 22 µs warm.
  - Known limits (documented in decisions): commit holds the new batch's locations and the
    deletion list as a Python set in memory; full reshuffle keeps 16 bytes per object; repair
    keeps the referenced digests (32 bytes per object); catalog merges insert later files' keys
    into a b-tree (random inserts for interleaved keys).
- **Milestone 4 (selection and streaming): done and approved, committed on `dev`
  2026-12-14 (9fafa80, not pushed). Scope and questions: `agent/notes/m4-scope-and-questions.md` (section 4: what
  changed while building, one open question on window memory). Decisions #47-#55 accepted
  (#55: default `window=4`).
  - New modules: `_random.py` (SplitMix64, keyed Feistel permutation; pinned outputs),
    `select.py` (`Selection`: query, split, sample, save/load with digests and typed columns,
    remap), `stream.py` (planner over chunk units, round-robin dealing, windows, exact shuffle,
    truncate/repeat balancing, prefetching reader, `Item`, `StreamState`, resume).
  - `_catalog.Catalogs.query` (newest-wins `WHERE` over several files, read-only, temp key
    tables); `_view.View` global-row helpers; `Store.select/all/stream`.
  - FORMAT.md 11 rewritten (digests, column encoding, alignment, remapping); design.md 5.5/5.6
    and the API stub updated.
  - Tests: `tests/test_{random,select,stream}.py` + planning tests in `test_scale.py` (336 pass,
    3.13): model-based query test across commits, shared content, every column type and NULL,
    aligned plain ZIP, remap after optimize, damaged files; every shuffle mode covers the
    selection once, determinism, disjoint slots, truncate/repeat, resume at every cut for rank
    and worker streams, fresh interpreter and fork agree, large/sparse/compressed reads, flat
    memory vs object size, planning memory flat vs rows.
  - Measured (synthetic 10^8-row index, py3.13, local NVMe, at 5a5901a + working tree): plan
    all 0.02 s / 19 MB; a 10^7-object selection 0.2 s / 28 MB; exact shuffle 0.15 us/position.
  - Deferred: DataLoader wiring and batch-granularity worker interleaving (Milestone 5); a
    bulk-load path for catalog writes; subset reshuffle (#51).
- **Next: Milestone 5 (adapters and ingest).** Carry over: batch-granularity worker interleaving
  for `DataLoader` resume; parallel `put_many`/`threads`.
- **Streaming spike on a real parallel filesystem: deprioritized** (user, 2026-12-13). Chunk
  size is user-tunable, so the 64 MiB default is not a design risk; measure it later in the
  benchmark milestone. Not part of Milestone 1.
- Nothing is pushed yet; `git push` always needs the user's approval.

## Where Phase 0 differs from the kickoff brief (user decisions)

- One public repo with two branches instead of a private repo + export: `dev` (all work,
  visible) and `main` (squashed allowlisted release commits). See `../release-process.md`.
  "Private" in the brief now means "dev-only, never on main".
- Type checker: ty (not pyright/mypy). Python >= 3.12. License BSD-3-Clause.
- `git push` and `release/publish.py` are allowed only after asking the user each time.
- PyPI trusted publishing via `.github/workflows/publish.yml` on `v*` tags; the pending
  publisher and the `pypi` environment are configured.

## Notes for Phase 1 review

- `agent/design/api/blobhoard/torch.pyi` imports torch, so `ty check` can only check
  `agent/design/api/blobhoard/__init__.pyi` (passes) until torch is a dev dependency.
- Some competitor facts are from memory, not yet measured; the analysis marks web-checked
  ones with [w]. Public claims in design.md §4 are all tied to benchmarks/tests.
