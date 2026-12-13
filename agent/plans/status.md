# Status

- **Phase 0 (setup): done and approved, 2026-12-13.**
- **Phase 1 (design): next.** Follow `kickoff.md` sections "Background" and "Phase 1".
  Deliverables: public `docs/design.md`, `docs/FORMAT.md`, API stubs; dev-only analysis in
  `agent/` (competitive analysis, re-evaluation of brainstormed ideas, capability
  classification, open questions, ranked riskiest assumptions). Then stop for review.

## Where Phase 0 differs from the kickoff brief (user decisions)

- One public repo with two branches instead of a private repo + export: `dev` (all work,
  visible) and `main` (squashed allowlisted release commits). See `../release-process.md`.
  "Private" in the brief now means "dev-only, never on main".
- Type checker: ty (not pyright/mypy). Python >= 3.12. License BSD-3-Clause.
- `git push` and `release/publish.py` are allowed only after asking the user each time.
- PyPI trusted publishing via `.github/workflows/publish.yml` on `v*` tags; the pending
  publisher and the `pypi` environment are configured.

## Open items going into Phase 1

- zstd: recommended as a required dependency (default codec, readers must support it) but to
  be argued with measurements in the design; not added yet.
- NumPy: expected, not added yet.
- No release has been cut; `main` does not exist yet, and `publish.py` has not run end to end.
