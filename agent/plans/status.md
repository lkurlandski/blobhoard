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
- **Milestone 5 (adapters and ingest): done and approved, committed on `dev` 2026-12-14
  (not pushed).** Questions resolved, #56-#67 accepted. Scope, questions and resolutions:
  `agent/notes/m5-scope-and-questions.md`. Work done (sessions of 2026-12-14):
  - Step 1 done: `pyproject.toml` has the `torch` extra (`torch>=2.4`), a `torch` dependency
    group in `default-groups`, and the `pytorch-cpu` index for Linux (#62); `uv.lock` has torch
    2.15.0+cpu; CI needs no change. `DataLoader` behaviour pinned by tests in
    `tests/test_torch.py` (whole batches from workers in turn, skipping finished ones; persistent
    workers keep their dataset copy, shared-memory tensors reach them under fork, spawn and
    forkserver). Probe datasets live in `tests/loader_probes.py` because pytest's importlib mode
    makes test-module classes unimportable in spawned workers.
  - Steps 2-3 done (session of 2026-12-14, second half):
    - `stream.py`: private `Stream._start` (a worker's start in its own sequence, one
      iteration) and `_worker_lengths()`; `_item_at` (one object by selection position, for
      `MapDataset`). No public `Stream` API change.
    - `select.py`: `Selection.__reduce__`; a selection loaded unchanged from a file pickles by
      path (workers map the file; refused if the file changed since), others pickle rows and
      columns; the selection's snapshot is kept.
    - `torch.py`: `StreamDataset(batch_size=, num_workers=)` (#56, #64), shared-memory state
      (#58), state counts items and `load_state_dict` maps them back to loader steps (detects
      most `batch_size` mismatches). Found while testing: the loader always asks worker 0
      first, so a resumed pass rotates the work (loader worker k plays the k-th worker whose
      turn comes next). `MapDataset` per #63.
    - Tests: 33 in `test_torch.py` (incl. resume at every kind of cut under fork and spawn,
      persistent workers, a two-rank gloo job via `torch.multiprocessing.spawn`), 3 pickling
      tests in `test_select.py`, 1 start-position test in `test_stream.py`. Full suite 375
      passed; ruff, ty (both configs) and the guard are clean.
    - Stub `torch.pyi` updated (batch_size, num_workers, window=4, uneven "allow", step
      semantics, MapDataset order).
  - `StreamDataset.steps_per_epoch()` added (#65, user): `len(loader)` undercounts by up to
    `num_workers - 1` batches; quirks documented (per-epoch variation, `drop_last=False`).
  - Step 4 done: parallel `put_many(threads=1)` (#60; details #66 accepted). `put` split
    into key checks, `_store_object` (thread-safe: per-slot locks + a state lock) and `_record`
    (calling thread, input order); `_after_put(may_commit=False)` in the parallel path, commits
    wait until all in-flight objects are recorded; `threads` capped at open shards. Tests (12,
    stable over 10 runs): equal records/counts vs sequential for replace and skip, equal shard
    placement for distinct content, conflict and errors part-way, in-call duplicate keys,
    `commit_every`, thread use, and a subprocess crash at object 70 + resumed ingest equal to a
    clean one (`verify("full")`). Throughput numbers in #66; the script is
    `agent/scratch/put_many_threads.py` (dev-only).
  - Full suite 388 passed; ruff, ty (both configs), release tests and the guard are clean.
  - Possible later optimization: `_record` repeats the key lookup done at submit (two SQLite
    queries per item); it limits small-object throughput.
  - Step 5 done (session of 2026-12-14, third part): `ingest.py` with
    `IngestSource.directory/files/tar/store(meta_fn=)`, `Writer.ingest(source,
    skip_existing_keys=True, threads=1)`. Internally `put_many`/`ingest` share `_put_items`,
    which also takes copied entries (`_Copy`: digest known, skipped without reading, CRC read
    lazily) and sequential sources (`_Sequential`: tar members, read before the iterator
    advances). `Catalogs.records_for`, `_zstd.reader`. Details and one deviation from #61 (tar
    read on the calling thread, not one thread per file) in #67 (accepted by the user: low cost).
    - Tests: `tests/test_ingest.py`, 54 (walk order, links, glob table, files/root, tar in five
      compressions x threads 1/4, WebDataset-style shards, damaged tar, skipped plain-tar
      members not read (`/proc/self/io` rchar), store copy byte for byte incl. compressed
      entries, selections of older snapshots, stored content not read (source shards zeroed),
      column checks, flat memory 16 vs 48 MiB for directory and tar at 1 and 4 threads,
      crash at object 70 + resume equal to a clean ingest for directory and tar). Stable over
      6 runs; 3.12/3.13/3.14 pass.
  - Step 6 (docs) done: stub (`IngestSource`, `Writer.ingest(threads=)`), design.md 5.7.
    FORMAT.md needs nothing. Full suite 442 passed.
  - **Milestone 5 complete and approved (2026-12-14); committed on `dev` (not pushed).**
- **Milestone 6 (CLI): done and approved, committed on `dev` 2026-12-15.** Scope, questions and
  answers: `agent/notes/m6-scope-and-questions.md`. Decisions #68-#73 accepted (#70: no metadata
  options for shell `ingest`).
  - `Store.records` / `RecordInfo`; `_catalog.Catalogs.query(prefix=, ordered=)`.
  - `cli.py`, `__main__.py`, `[project.scripts]`: `create`, `put`, `ingest`, `rm`, `ls`, `stat`,
    `get`, `select`, `export`, `snapshots`, `verify`, `repair`, `optimize`, `gc`.
  - Fixed on the way: `select` and `keys` on a collected snapshot raised `FileNotFoundError`, now
    `SnapshotExpiredError` like `get`; a catalog page damaged below the header raised a raw
    sqlite3 error in queries, now `FormatError`.
  - Tests: `tests/test_cli.py` (83), 7 new in `test_select.py`. The program is also run as a
    process: pipes, closed pipes, a pseudo-terminal, SIGTERM/SIGINT during an ingest.
  - Not done: no progress output during long ingests.
  - First CI run of the library (ec975f2) failed; fixed in ec02cd2: the CLI could leave the lock
    behind when a signal arrived while a writing command started, PyTorch's warning about more
    workers than CPUs, ty needs Python 3.12 in CI, and a `bsdtar` that cannot read zstd entries.
    At ec02cd2 the guard, lint, build and Linux 3.12-3.14 pass. **To check: the macOS job** of CI
    run 49566516876 (`gh run view 49566516876`) never got a runner (GitHub had no macOS capacity;
    seen 2026-12-15), so it has to run again. It tests the `bsdtar` fix, which
    assumes that macOS's `bsdtar` is built without zstd; if it passes, say so in FORMAT.md 5.7.
- **Milestone 7 (benchmarks): in progress; updated 2026-12-17.** Scope: `agent/notes/m7-scope-and-questions.md`.
  - **Final benchmark run on the workstation, 2026-12-16** (complete, no errors):
    `agent/notes/m7-final-results.md`. Reviewed on 2026-12-17: the
    reasons for the losses to WebDataset (32 workers) and at ingest are in the same note;
    `read_size` and `prefetch_threads` added (#88), no claim of ingest parity (#89).
  - **Next (handoff of 2026-12-17):** the cluster was under maintenance that day; check that it is back.
    Every job needs the user's approval: look around with light read-only commands, then show the job script.
    1. `read_size` None against 128 KiB on the parallel filesystem, which decides its default (#88):
       `run.py --suite stream --system blobhoard --set blobhoard.read_size=None,131072`. Include few
       workers (0 and 8): small reads are slower without workers on NVMe, and the hints of #80 mattered
       with 0 and 1 workers on CephFS.
    2. Settle the default with the user, before the full benchmark, so that it measures the final library.
    3. The full benchmark there, on a whole node for exclusive use (steps below). Still open from ingest:
       flushing shards in parallel at commit, dropped without a clear gain (#82).
    4. If the default changes, the workstation's blobhoard streams are out of date: repeat the streams of
       all systems there when the machine is quiet.
    5. Then close Milestone 7: results against the claims of design.md section 4 (C2 for 10^8 objects, #86;
       C4 with 32 workers), and the user's review.
  - **How to run it on another machine:**
    The benchmark is defined in `agent/notes/m7-final-plan.md` (#83-#86) and implemented in
    `benchmarks/`. It is the same on every machine: do not adapt cases, sizes or settings to the
    hardware. Steps:
    1. Clone, switch to `dev`, `uv sync --group benchmarks`, install `strace`. Run
       `(cd benchmarks && uv run --group benchmarks pytest -q .)`. Choose a `<root>` directory on the
       disk to measure: at most 750 GB are in use at a time.
    2. As root, in a terminal of its own: `python3 -I benchmarks/metadata_cache.py serve <root>` (see
       its docstring; start it with sudo). Then `python benchmarks/metadata_cache.py check <root>`.
       It has never been run as root. Without it, loose files are favoured in cold runs.
    3. A pass at 1%: `uv run --group benchmarks python benchmarks/run.py --root <root> --scale 0.01
       --warm-up 0 --repetitions 1`.
    4. Warm-up check: `agent/notes/m7-warmup.py <root>`. Throughput must stop rising before 10 s.
       Show the user the table.
    5. Tuning pilot: done on 2026-12-16 (section 5 of the plan); the settings stay as they are
       (#87). Not to be repeated on other machines.
    6. Commit, so that the tree is clean. Then `run.py --root <root> --out <file>` without other
       options runs everything. The same command continues an interrupted run.
       On a shared machine, run `agent/notes/m7-load-monitor.py` next to it (as root) and compare its
       log with the results before trusting them. The log names other users: never commit it.
    7. `report.py <file>` and `figures.py --out <directory> <file>`. Cases where another system wins
       come first. Stop for the user's review.
    Afterwards the same on the cluster, on a whole node requested for exclusive use and not in an
    interactive session. Jobs need the user's approval. The storage there is shared, so the spread
    matters more.
  - **If the report says streams were too short** (above about 6,900 MiB/s; #84): repeat those cases for
    all systems with the same `--out` file, for example `run.py --root <root> --out <file> --suite stream
    --dataset 2m --only workers=32 --warm-up 5`. The report and the figures then use only the new runs.
    Still too short (above about 10,300): a dataset of 256 GiB (`--scale 2.3`), in a file of its own,
    because the report does not tell sizes apart.
  - **The user's direction:** priorities are streaming >> random access >> batched writes >>
    single writes. Ingest is measured too (user, later the same day). Short preliminary runs and optimization come
    first (so M7 and M8 overlap), then a long overnight run.
  - **Optimization targets**, from `agent/notes/m7-preliminary-results.md`:
    1. Streaming: profiled and improved on 2026-12-15 (`agent/notes/m7-streaming-profile.md`; #79
       accepted for now). 2 MiB objects with 8 workers: 4.7 -> 3.3 GB
       peak, half the CPU, about 19% faster. The rest (4.7 GB peak
       with 100 KB objects, 0.4-0.5 s to the first item) is not worth added complexity (user).
       **Checked on a cluster (CephFS) on 2026-12-15** (`agent/notes/m7-cluster-results.md`):
       the rule of #79 was slow there with one worker, so objects are now announced to the kernel
       first (#80). Merged into `dev` (user).
       **The NVMe check of #80 failed** (2026-12-15): 8-14% slower with 0 and 1 workers. Fixed by
       one hint per contiguous run (#81): no loss on NVMe, also
       with sparse selections. Confirmed on CephFS the same day: about twice as fast as
       no hints with 0 and 1 workers, no difference shown with 8.
    2. Random reads: improved on 2026-12-15 (`agent/notes/m7-random-reads.md`). Warm
       4 KiB range 26 -> 12 us (loose files 4); cold 100 KB objects 0.39 -> 0.35 ms (loose files
       0.28), part of the rest is outside the library.
    3. Ingest: measured on 2026-12-15 (`agent/notes/m7-ingest.md`). More threads slow 100 KB
       objects down; grouping them into larger tasks is rejected as too much code for the gain
       (#82). **Still open:** flushing shards in parallel at commit, to be tried on the cluster
       and dropped without a clear gain.
    4. CPU time of streaming with 8 workers: explained on 2026-12-15
       (`agent/notes/m7-streaming-cpu.md`). It is kernel time that bare reads with as many readers
       cost too, on this machine; no change to the library. On 21 GB, blobhoard is 7-9% faster
       than loose files (5 runs).
    5. WebDataset's lead with 32 workers: explained on 2026-12-17 by the size of the disk requests
       (`agent/notes/m7-final-results.md`); `read_size` (#88) closes it with 2 MiB objects and halves it
       with 256 KiB.
  - The notes of 2026-12-15 (`agent/notes/m7-*.md`) used an older harness (datasets `large` and
    `lognormal_100k`, suites `startup`, `mixing` and `parts`); it is in the history at a2473ed.
  - Do not edit `benchmarks/*.py` while a run is going: every measurement starts a fresh process.
- **Milestone order after M6 (user, #73):** M7 benchmarks, M8 light optimization, M9 bug hunting
  and polishing, M10 documentation, M11 publishing.
- **Streaming spike on a real parallel filesystem: deprioritized** (user, 2026-12-13). Chunk
  size is user-tunable, so the 64 MiB default is not a design risk; measure it later in the
  benchmark milestone. Not part of Milestone 1.
- `dev` was first pushed with library code on 2026-12-15 (through Milestone 6), with the user's
  approval. Every further `git push` needs approval again.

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
