# Milestone 9, fourth round: exhaustive bug hunt (2026-12-22)

Scope: all of `src/blobhoard` (every module read in full), every public feature, and the command line.
Not covered: `benchmarks/` and `release/` (only their tests and type checks were run), the text of the
documentation site (it builds without warnings), macOS, and two nodes (settled in `m9-two-nodes.py`).

## Fixed (each with a test that fails on the code before, unless noted)

1. **Data loss, unusual conditions.** Parallel `put_many` with `on_conflict="skip"`: an item without a key
   whose digest is already the key of *other* content was undone, although another item in flight with the
   same content relied on it. That record was committed without its content (9 of 30 tries).
2. **A store opened by a relative path broke when the program changed its directory.** Reads said the
   snapshot had been garbage-collected; a writer lost its changes and left the lock behind. The path is
   now made absolute on opening, so `Store.path` is absolute (#104).
3. `put` of stored content with a value for a column added since raised `KeyError`.
4. `optimize` rewrote small stores on every call (21 of 102 random small stores never settled): the
   estimated size left out part of the first entry's alignment and the shard descriptor.
5. `verify` with one damaged index file also reported every record of its objects as dangling.
6. `verify` raised instead of reporting when a shard could not be looked up (other than missing).
7. `verify("full")` built a set of all deleted rows for every shard: quadratic. 2,353 shards and 20,000
   deleted objects: 2.7 -> 1.4 s (one run each; no test of the speed).
8. `Selection.sample` and `split` with NumPy numbers: a count gave a selection that could not be saved or
   checkpointed; shares and seeds failed.
9. `Selection.load(missing=...)` took any unknown value for "drop".
10. Glob character classes: `[!]a]` was misread, `[z-a]` raised `re.error` (a traceback in the CLI),
    a range over `/` such as `[+-9]` matched the separator, `[[]` gave a `FutureWarning`.
11. A key that is not valid Unicode (an undecodable file name) raised an encoding error in `in`, `get`
    and `delete` instead of being missing; ingest now names the file's key.
12. `view` of an object in an emptied shard raised "cannot mmap an empty file", now `FormatError`.

## Checked

| Module | Features | How, besides reading and the test suite |
|---|---|---|
| `_errors`, `_fork`, `_random`, `__init__`, `__main__` | error types, fork-safe locks, permutations | reading; streams in the model runs |
| `_zip`, `_shard` | shards, alignment 1 to 32768, copy, rollback, file cache, maps | model runs, damage, slow tests (> 4 GiB) |
| `_zstd` | frames, seek tables, ranges | model runs with frames of 100 B to 1 MiB, damage |
| `_index` | write, lookup, merge, rebuild, deletion lists | model runs, damage, scale tests at 2 x 10^7 rows |
| `_catalog` | newest wins, new columns, prefixes, queries, merges | model runs, damage, prefix edge cases (surrogates, U+10FFFF) |
| `_snapshot` | commit, lock, manifests | kills at random steps, damage |
| `_view`, `_maintain` | global rows, merge policy, optimize, reshuffle, gc | model runs, repeated optimize, symlinked store, empty store |
| `_verify` | three levels, repair | model runs, damage, bytes no level notices |
| `store` | create, open, all reads, put, put_many, update_meta, delete, add_column, commit, abort, dedup, odd buffers and paths | model runs, reader threads against a writer |
| `select` | where, params, keys, split, sample, save, load, remap, pickling | model runs |
| `stream` | three shuffles, ranks, workers, uneven, resume, columns | model runs |
| `torch` | `StreamDataset`, resume, persistent workers, `steps_per_epoch`; `MapDataset` by reading and tests | random loaders |
| `ingest` | directory, files, tar, store; threads | 8 kinds of tar (sparse, pax, ustar, v7, gz, xz, zstd) x 1 and 4 threads, globs |
| `cli` | every command | reading; bad arguments to create, put, ingest, ls, get, select, verify, optimize, gc |

Random runs (scripts not kept), all sound after the fixes:

- 1,033 histories of one store against a model: put, put_many (threads), delete, update_meta, add_column,
  abort, commit, commit_every, optimize, reshuffle, gc, repair; then `verify("full")`, all reads, streams and
  a copy into another store.
- 2,446 histories of selections: queries, split, columns, save, load, pickle, remap, resume at a random cut.
- 4,296 writer sessions, 2,988 of them killed at a random step: every store verified in full.
- 2,721 damaged files (one byte, or cut off): only the library's own errors, except those above. `verify("full")`
  misses damage only in shard padding, timestamps, "version made by" and attributes, which nothing reads.
- 744 `DataLoader` setups (0-3 workers, resume at a random step, persistent workers).
- Six reader threads against about 50 commits with optimize and gc: 77,000 and 67,000 reads, no error.

## Known and not changed

- `break_stale_lock` refuses a lock whose process number exists on this host. In a container that restarts
  with the same host name and number, that is the new process itself; the file `LOCK` must then be deleted by hand.
- `--json` prints an infinite float as `Infinity`, which is not strict JSON.
- One damaged manifest makes `snapshots()` raise, also when it is an old one.
- `put` needs contiguous memory: a strided or Fortran-ordered array raises `TypeError`.
