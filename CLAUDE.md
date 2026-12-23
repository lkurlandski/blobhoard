# blobhoard: agent guide

A Python library for storing, retrieving and streaming millions of **large** binary objects
(hundreds of KB to many GB) on parallel filesystems (Lustre, GPFS). Main consumers: ML
training/eval jobs (streaming, multi-node) and analysis tools (fast random access).
Goal: be measurably more efficient, more convenient and simpler than the alternatives. Every
feature must trace back to a concrete problem we solve better; otherwise cut it or document parity.

## Phase workflow

Work proceeds in phases (0: setup, 1: design, then implementation milestones).
**Stop at the end of each phase and wait for the user's review.** No library code until the
Phase 1 design is approved. Current phase: `agent/plans/status.md`; the full brief: `agent/plans/kickoff.md`. Decisions: `agent/decisions.md`.

## Public/private boundary (most important rule)

One repository, two branches with **unrelated histories**:
- `dev` (where you work): everything, including agent material and full history. It is
  pushed to the public remote, so it is visible; using AI is not a secret.
- `main`: only squashed release commits made by `release/publish.py` from an explicit
  allowlist (`release/public-paths.txt`). Everything not listed stays dev-only by default.
  Never commit to, merge into, or rebase `main` by hand. Details: `agent/release-process.md`.

- Dev-only: `CLAUDE.md`, `.claude/`, `agent/`, `release/`, `.github/workflows/release-guard.yml`.
- Exported files (src, tests, README, docs, benchmarks, pyproject, CI) must contain **no** mention of AI
  assistants, agents, prompts, plans, or this file. Write comments, docstrings and docs for
  human maintainers: explain *why* in terms of the code and the problem, never "as discussed"
  or "per the plan".
  One exception, wanted by the user: the README's section "Use of Generative AI" (#101). Keep its
  wording; change it only when the user asks.
- A PostToolUse hook scans exported files after each edit; fix findings immediately.
- Never add a path to `public-paths.txt` or an `[[allow]]` entry to `release/guard.toml`
  without asking. `git push origin dev` is allowed. Any other push (`main`, tags, with
  options) and `release/publish.py` need the user's explicit approval each time (they are `ask`
  rules in `.claude/settings.json`); ask before running them.
- Run the guard (`/guard`) before declaring any phase or milestone done.

## Commands

```console
uv sync                                  # set up
uv run pytest                            # public tests (--run-slow for large-object tests)
uv run pytest release/tests              # release tooling tests
uv run ruff format . && uv run ruff check .
uv run ty check && uv run ty check --config-file release/ty.toml
uv run --group docs sphinx-build -W docs docs/_build   # documentation site
uv run python release/guard.py           # export + build + scan + test the export
```
`/check` runs everything; `/guard` explains guard findings; `/decision` logs a decision.

## Coding standards

- Python >= 3.12 (decided), `src/` layout, ty (all rules as errors), ruff (config in `pyproject.toml`). No
  `type: ignore` or `noqa` without a reason in the same comment.
- Prefer simple, boring solutions; every abstraction must justify its complexity.
- Minimal runtime dependencies. Adding one needs the user's approval and a decision-log entry.
- Large objects: never require a whole object in memory when a stream or `memoryview` works.
- I/O on parallel filesystems: count syscalls and metadata operations (open/stat/readdir),
  not just bytes. Avoid per-object files and per-object opens on hot paths.

## Testing and benchmarking

- pytest + hypothesis. Property-based round-trip tests for anything that encodes/decodes.
- Test data is synthetic only: `tests/synthetic.py` (seeded, lazily generated, weighted toward
  large objects). **Never commit real datasets**; real-data runs are opt-in via
  `BLOBHOARD_REAL_DATA=<path>` and the `real_data` marker.
- Large-object tests must assert bounded memory (tracemalloc), not just correctness.
- Measure before optimizing. Benchmark results record the environment and commit hash.

## Stop and ask when

- a decision is uncertain and expensive to reverse: on-disk format details, public API names,
  new dependencies, minimum Python version, license;
- a check would have to be weakened to pass;
- anything would cross the public/private boundary;
- the phase's deliverable is complete (stop for review).

Record every decision in `agent/decisions.md`; mark it accepted only after user approval.
