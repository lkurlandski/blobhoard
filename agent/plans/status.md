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
- **Next session: Milestone 2, store** (design.md section 8.3): snapshots, catalog files,
  `create`/`open`/`Writer`/`get`/`read`/`open`/`view`/`copy_to`, random placement, lock and
  commit protocol, dedup, deletes, crash-injection tests. Writer options per #30/#31
  (`compress=False` default, `compression_level`, `frame_size`). Start by reading design.md
  sections 5.5, 5.7, 5.8 and FORMAT.md sections 4, 8-10; stop for review at the end.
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
