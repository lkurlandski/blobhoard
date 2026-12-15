---
description: Run every check (format, lint, types, tests, release guard) and report failures
---
Run these from the repository root, in order, and report each result. Do not stop at the first
failure; collect them all, then summarize what failed and the likely cause.

1. `uv run ruff format --check .`
2. `uv run ruff check .`
3. `uv run ty check` and `uv run ty check --config-file release/ty.toml`
4. `uv run pytest` and `uv run pytest release/tests`
5. `uv run --group benchmarks ty check --config-file benchmarks/ty.toml` and
   `uv run --group benchmarks pytest benchmarks`
6. `uv run python release/guard.py`

Do not "fix" a failure by weakening a check (skipping tests, adding ignores, loosening the
guard). If that seems necessary, stop and ask.
