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
- **Next session: Milestone 1, format core** (agreed 2026-12-13; see design.md §8.3):
  1. Add `numpy` and `backports.zstd; python_version < "3.14"` (#21); `uv lock`; decision entry.
  2. `_zip.py`, `_zstd.py` (seekable frames, range decode), `_shard.py` (streaming writer with
     dedup roll-back and header patching; pread/mmap reader), `_index.py` (lookup, chunk
     table, merge, rebuild from shards). Property-based round trips; bounded-memory tests.
  3. Conformance tests from `agent/notes/zip-tool-probe.py` against `zipfile`, `unzip`, `7z`,
     `bsdtar` (skip tools that are missing); expectations per FORMAT.md §5.7.
  4. Optional: draft an upstream CPython report on `zipfile` reading only the first frame of
     multi-frame zstd members.
  5. `/check` and `/guard`, then stop for review.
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
