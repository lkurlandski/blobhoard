# Milestone 6 (CLI and user documentation): scope and open questions (dev-only)

Written 2026-12-15, before any Milestone 6 code. The design says little about this milestone
(design.md 7: a list of commands; 8.1: `cli.py`, "`argparse` front end over the public API"; 8.3:
"CLI and user documentation. First release"). This note lists what will be built and the
decisions left open. Proposed decisions #68-#73 in `decisions.md` match the recommendations.

Found while preparing it:
- The public API cannot list keys, so `ls` cannot be built on it (Q1).
- The design's command list has no way to create a store (Q2).
- "First release" comes before the benchmarks, but the release freezes the on-disk format, and
  design.md 4 forbids unmeasured claims in a release (Q6).
- `origin/dev` is still at Phase 0 (16725a5). CI has never run on any library code, including
  the macOS job. All test results so far are from one Linux machine.

## 1. Scope

**CLI**: `src/blobhoard/cli.py`, installed as `blobhoard` (`[project.scripts]`) and run by
`python -m blobhoard`. `argparse`, no new dependency. Commands in Q2.

**Public documentation**: README, `docs/` (Q5). Python examples are executed by a test, so they
cannot go stale. Also stale today: the README says "no usable API yet", and `pyproject.toml`
says "Development Status :: 1 - Planning".

**Proposed defaults** (conventional; listed so that they can be vetoed)
- Form: `blobhoard COMMAND STORE [ARGS]`. No environment variable for the store.
- A positional name is always a key, as in the API; `--digest HEX` looks up by content.
- Filters: `--where "label = 3 AND source = 'web'"`, the same SQL fragment as `Store.select`.
  Literals are fine here: it is the user's own shell, and catalogs are opened read-only.
- Output: readable text; `--json` prints one JSON object per line. Sizes are exact bytes unless
  `--human` is given.
- Exit status: 0 success; 1 failure (missing key, `verify` found problems, locked store);
  2 wrong usage. The library's errors print as one line on stderr, without a traceback.
- No confirmation prompts: these commands run in batch jobs. `rm` can be undone by opening an
  older snapshot until `gc` removes it; `gc` keeps the API's retention (newest 2, or < 24 h).
- `ingest` commits every 100 GiB unless `--commit-every` says otherwise. The API default is one
  commit at the end, so a killed job would lose everything, and a shell user has no hint of it.
- `ingest` ends by suggesting `optimize` (agreed in Phase 1 review 3); it never runs it.

**Not in this milestone:** raw SQL over the catalog, editing metadata or columns from the shell,
shell completion, a documentation website, benchmarks (M7).

## 2. Questions

### Q1. A public way to list records

*Background.* A record is one key with its digest, size and metadata. Today a user can look up a
key they know, or select *objects* (#47), but cannot ask "which keys are there?". The only route
is select -> digests -> `keys(digest)` -> `stat(key)`: three lookups per record, in physical
order, and it also returns keys that did not match the filter but share content with one that
did. Measured (200,000 small records, one catalog file, warm cache, local disk, py3.13.9,
2a6d68a): 36 us per record that way, 0.9 us with one catalog query. Extrapolated to 10^8
records: about an hour against about a minute and a half. This is a gap in the library, not
just in the CLI: "list what is in the store" is a basic operation.

*Options.*
- (a) **`Store.records(where=None, params=(), *, prefix=None)`**, an iterator of
  `RecordInfo(key, digest, size, meta)` in key order, streaming with bounded memory. One new
  method and one small public class. Key order makes output stable and diffable. It costs a
  merge across catalog files (the existing `iter_live` does this, at about 0.5 us per record)
  and, for a filter on an indexed column, a sort of the matches inside SQLite.
- (b) The CLI uses the private catalog query. No API growth, but the CLI stops being a thin
  layer, and Python users still cannot list keys.
- (c) No `ls`. Users open the SQLite files themselves, and must reimplement newest-wins.

*Recommendation:* (a).

### Q2. Which commands

*Background.* The design lists `ls`, `stat`, `get`, `put`, `ingest`, `select`, `verify`,
`optimize`, `gc`, `snapshots`, `export`. Without `create`, a shell user cannot start. `delete`
and `repair` exist in the API but not in the list; `verify` without `repair` reports damage that
the shell then cannot fix.

*Proposal:* the design's list plus three.

| Command | Does | API |
|---|---|---|
| `create STORE [--column label:int] [--index label]` | new store with a schema | `create` |
| `ls STORE [PREFIX] [--where] [-l]` | list keys; `-l` adds size, digest, metadata | Q1 |
| `stat STORE KEY` | sizes, digest, compression, metadata, other keys | `stat`, `keys` |
| `get STORE KEY [-o FILE] [--range OFF:LEN]` | content to stdout or a file | `copy_to`, `open` |
| `put STORE FILE [--key] [--meta c=v]` | one object; `-` reads stdin | `put` |
| `ingest STORE (--dir \| --files-from \| --tar \| --from-store) ...` | bulk load | `ingest` |
| `rm STORE KEY...` | delete records | `delete` |
| `select STORE --where ... -o FILE [--columns]` | save a selection for a job | `select().save` |
| `export STORE DEST [--where]` | objects back to files or tar (Q4) | Q1, `copy_to` |
| `snapshots STORE` | list snapshots | `snapshots` |
| `verify`, `repair`, `optimize`, `gc` | maintenance | same names |

`ingest` takes the kind of source explicitly: a `.tar` file could be meant as an archive to
unpack or as an object to store, and guessing wrong is silent.

*Alternative:* a read-only CLI (`ls`, `stat`, `get`, `verify`, `snapshots`), with all writing
from Python. About half the code, but ingest and maintenance are the typical batch-job steps,
where a shell line is most convenient.

*Recommendation:* the full table.

### Q3. Metadata when ingesting from the shell

*Background.* In Python, `meta_fn=` computes metadata from the key. A shell user cannot pass a
function. Without any replacement, stores built from the shell have empty metadata columns, so
`--where` can filter them only by name and size.

*Options.*
- (a) **A pattern over the key**: `--meta-from-key '(?P<split>[^/]+)/(?P<label>\d+)/.*'`. Named
  groups are column names; values are converted to the column's type. Covers labels in paths,
  the usual case. A key that does not match is an error, since silently empty labels are worse.
- (b) **Constants**: `--meta source=web`, the same for every object of this call. Very cheap.
- (c) **A CSV or JSON Lines file** keyed by name. The most general, but it needs either the
  whole table in memory (several GB at 10^7 rows) or a sorted join, plus rules for quoting,
  NULLs and missing rows. In Python it is a dict and a one-line `meta_fn`.
- (d) **`--meta-fn module:function`**: full power, but whoever can write that can write the
  four-line Python script instead.

*Recommendation:* (a) and (b). The documentation shows (c) as a short Python script.

### Q4. What `export` produces

*Background.* `export` is in the design without a definition. Its purpose is to leave: hand data
to a tool that wants files, or stop using blobhoard. Keys are arbitrary strings, so turning them
into paths needs rules: `../../x` or `/etc/x` would write outside the destination, and the keys
`a` and `a/b` cannot both be files.

*Options.*
- (a) **A directory**: one file per key. Simple, but recreates the many-small-files problem on a
  parallel filesystem when the selection is large.
- (b) **A tar file** (`--tar`, `-` for stdout): one sequential file that every tool reads, and
  that WebDataset reads if keys are `<sample>.<ext>`.
- (c) Both, with one shared rule: keys that are absolute, contain `..` or collide with
  another key's directory are refused by name; an existing file is never overwritten.

Objects are written with bounded memory in each case. Metadata is not exported with the files;
`ls --json` writes it.

*Recommendation:* (c). It stays in the CLI (no `Store.export`): with Q1 it is a short loop over
`records` and `open`/`copy_to`.

### Q5. Public documentation

*Background.* #23 keeps the design and the format specification dev-only until implementation is
finished, and asks for a simplified public explanation before the first release. Implementation
of the library is finished with M5. `docs/` is already on the export allowlist, so no allowlist
change is needed, but this does move material across the public/private boundary.

*Proposal.* Plain Markdown, readable on GitHub, no site generator:
- `README.md`: what problem it solves, when *not* to use it, install, a short example in Python
  and in the shell.
- `docs/guide.md`: the tasks from start to finish (ingest, read, select, stream with PyTorch and
  resume, maintain), and running on a cluster (one writer, snapshots, when `gc` is safe).
- `docs/how-it-works.md`: the simplified explanation of #23.
- `docs/FORMAT.md`: the specification. It contains no decision numbers or internal references
  today; only its title and status paragraph need to change.
- Not published: `design.md`, the analysis, the stubs (the code has the docstrings now).

*Why publish FORMAT.md:* it is the promise that data outlives the library: anyone can write a
reader from it. *Alternative:* keep it dev-only, where it is still visible on the `dev` branch but
missing from releases.

*Recommendation:* as proposed. `docs/FORMAT.md` would then be the only copy (moved, not
duplicated), so that the two cannot diverge.

### Q6. Release now, or after the benchmarks?

*Background.* The design puts the first release in M6 and the benchmarks in M7. Two things pull
against that order:
- FORMAT.md says the format is **frozen as 1.0 with the first release**. From then on, every
  reader must support it, or users must rewrite their stores. The benchmarks are the first
  measurement on a parallel filesystem, and they are what would reveal a reason to change
  the format (Phase 1 keeps an alternative to ZIP open if its overhead exceeds about 2% of
  ingest time).
- Design.md 4 says claims without a measurement are removed before release. None of the
  performance comparisons has been measured, so the README could say what the library does but
  not that it is faster than anything.

A PyPI release cannot be taken back in practice: a version number cannot be reused, and stores
written with it stay around.

*Options.*
- (a) **Benchmarks first.** M6 ends with the CLI and documentation on `dev`; M7 runs; then 0.1.0
  is released with a frozen format and measured claims. The cluster installs from the `dev`
  branch, so M7 needs no release. Costs: the release comes later, and the name on PyPI stays
  unclaimed until then (a pending publisher does not reserve a name).
- (b) **Release 0.1.0 at the end of M6, format frozen.** Earliest usable release. If a benchmark
  then argues for a format change, it becomes format 2.0 with two readers to maintain.
- (c) **Release an alpha (0.1.0a1) at the end of M6** that says the format may still change. Claims
  the name. But its stores would be marked version 1.0 like the final ones, so this needs a
  separate pre-release version number in the files, and anyone who stores real data in the
  alpha may have to ingest again.

*Recommendation:* (a). If holding the PyPI name matters, (c) is the way to do it.

## 3. Order of work

1. `Store.records` and `RecordInfo` (Q1), tested against a dict model over several commits, like
   the existing query tests.
2. `cli.py`: reading commands, then writing and maintenance commands. Tests call
   `main([...])` directly and check output, exit status and store contents; a few run the
   installed command in a subprocess (pipes, closed stdout, binary output).
3. `export` (Q4), with tests for hostile keys and flat memory on large objects.
4. Documentation (Q5), with the test that runs its examples.
5. API stub and design.md updates; `/check` and the guard. Stop for review.

## 4. Resolutions (user, 2026-12-15)

- Q1, Q2, Q4: approved as recommended (#68, #69, #71).
- Q3: no metadata options for `ingest` (#70). "In general, it's okay if the CLI has less
  capability."
- Q5: documentation becomes its own milestone (#72); step 4 of section 3 is dropped from M6.
- Q6: benchmarks first, then light optimization, bug hunting and polishing, documentation,
  publishing (#73).
