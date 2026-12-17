# Milestone 10: scope and open questions (dev-only)

2026-12-17. Documentation for the first release. Nothing is written before Q1-Q3 are answered.

## 1. Defaults (conventional; listed so that they can be vetoed)

- Plain Markdown, readable on GitHub. No site generator, no new dependency.
- The API reference is the docstrings, the CLI reference is `--help`; the guide does not repeat them.
- `tests/test_docs.py` runs the Python examples of the README and the guide, so they cannot go stale.
  It skips where the documents are missing (the sdist has tests but no `docs/`).
- Claims: C1, C2, C4, C6, C8 with their measured numbers and the machine they come from. C7 and C9-C14
  only after checking, one by one, that a test or a count shows them as worded. C3 is a calculation and
  is worded as one. C5 (mixing) has one small run with an older harness: explained, not claimed.
- Nothing is said about speed on Lustre or GPFS. The store is "designed for" them; the benchmark page
  says that the results are from one local NVMe disk. The cluster's results get their own section later.
- Comparisons name only the four systems that were measured. The wider competitor analysis stays
  dev-only, because part of it is from memory.
- The format is called a draft that is frozen with the first release.
- `docs/index.md` is deleted: the README links to the documents.

## 2. Questions

### Q1. Which documents

(a) Four plus a results page: `README.md` (what, when not to use it, install, short example, main
    numbers); `docs/guide.md` (ingest, read, select, stream and resume with PyTorch, maintain, run on a
    cluster, the settings that matter); `docs/how-it-works.md` (required by #23); `docs/FORMAT.md` (Q2);
    `docs/benchmarks.md` (Q3).
(b) README and how-it-works only; usage is left to docstrings. Least to maintain, but nothing explains
    the order of the steps or the cluster rules (one writer, when `gc` is safe).
(c) (a) plus a website with a generated API reference. New tools and a deployment to maintain.

Recommendation: (a). (c) can be added later without rewriting.

### Q2. FORMAT.md

(a) Move it to `docs/FORMAT.md`, the only copy. Anyone can then write a reader without our code.
    Six places in `src/` already cite its sections, and in a release those point to nothing.
(b) Keep it dev-only: visible on `dev`, missing from releases; the citations in `src/` must go.

Recommendation: (a). `docs/` is already exported, so the allowlist does not change. The format stays
changeable until the release either way.

### Q3. Benchmarks

Results:
(a) `docs/benchmarks.md`: method, machine, three figures (streaming by object size; streaming by number
    of workers; cold random reads), and a table of the cases where another system wins, ingest included.
(b) Numbers in the README only.

Code (`benchmarks/`, 2,824 lines; visible on `dev` in any case):
(c) Publish it without `units.py`, a tuning tool for a question that is settled. Readers can check the
    numbers and the competitors' settings. Cost: it must be kept working and clean for the export, and it
    needs `benchmarks/` files on the allowlist. It stays out of the packages on PyPI.
(d) Keep it dev-only; the results page describes the settings. Then the `benchmarks` dependency group in
    the exported `pyproject.toml` belongs to nothing.

Recommendation: (a) and (c), with no change to what the code measures, so that the cluster run stays
comparable.

## 3. Order of work after the answers

1. FORMAT.md moved, title and status adapted. 2. how-it-works. 3. Guide with its test. 4. Benchmarks page
and figures from the existing result file. 5. README last. 6. `/check`, guard, stop for review.
