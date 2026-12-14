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
- **Next session: Milestone 3, maintenance and integrity** (design.md section 8.3): geometric
  merge policy for index and catalog files, `optimize`, compaction, `reshuffle`, GC with
  retention, `verify` (quick/structure/full, including the #36 stats check), index rebuild;
  scale tests at 10^9 synthetic entries. Start by reading design.md 5.4, 5.5 and 5.7 and
  FORMAT.md 7.8, 8, 10.3 and 12; stop for review at the end.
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
