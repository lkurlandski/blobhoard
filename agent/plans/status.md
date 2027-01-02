# Status

**0.2.1 is released (2026-12-29)**, built from dev at 945e289: on PyPI, tag `v0.2.1`, site published; an installation from PyPI
was tested on Python 3.12 to 3.14. It fixes two bugs in `_catalog.py` (see `CHANGELOG.md`) and brings the README's figure with the
results of cluster B (#124). Between releases, `publish.py --update` brings changes of the documentation to `main` (#125).
The two benchmark pages show the results of clusters A and B (#126), made with `report.py` and `figures.py`; published on `main` on
2026-12-31 (5f7b755), without a release. The workstation's old results are gone from them until it is measured again.

## Start here (handoff of 2026-12-31)

**If the user just says "Continue": do step 1.**

1. **Threads in `get_many` and `MapDataset` (#129)**: finished and merged into `dev` (User, 2026-12-31); measured on cluster B
   (`agent/notes/weak-spots.md`, last section). All public tests passed on a compute node; of the guard only the scan was run.
   - **Next: update the benchmark numbers on `dev`** (User): measure again only what changed, and keep all other results. Then update
     tables, figures and text of the two pages, and say there which results are newer. Single reads did not change, so they show whether
     the storage is comparable. Do not mix in the numbers of `threads.py`: another method. Figures need the results of both clusters.
     - **Cluster B: finished on 2026-12-31** (job 313044, 57 min, no errors, no search). Nothing is running there. `get_many` is 2.2 to 3.4
       times as fast (`2m`: 1518 -> 5209), and the storage was comparable: cold single reads, unchanged, reach 0.92 to 1.07 of the old speeds
       (`agent/notes/weak-spots.md`, end). Added to the copy for the other machines: `~/blobhoard-cluster/transfer/bench-data/cluster-b`
       (`results/get-many.jsonl`, checksums renewed). The user copies it, since logging in there needs Duo.
     - **Cluster A: finished on 2026-12-31** (job 1488949, 2 h 11 min, no errors, no search). Nothing is running there. Copied to
       `bench-data/cluster-a` in the clone there (`results/get-many.jsonl`, checksums added); the workstation's clone does not have it yet.
       Random tenths are faster (`256k`: 809 -> 1698), but the storage was slower: single reads, unchanged, reach 0.72 to 0.93 of the old
       speeds. So the lower `get_many` (`2m`: 630 -> 408) is not a regression: in turns, hints and threads are equally fast there
       (`agent/notes/weak-spots.md`, end).
     - **Open, for the user:** which `get_many` numbers the pages show for CephFS. Proposal: keep the old ones and say that
       threads made no difference there; take only the new random tenths.
     - **Then:** update the pages where the results of both clusters are, since the figures show both. Cluster A's are not on cluster B.
   - The job script is `~/blobhoard-cluster/jobs/threads.sh` (not in git: account and paths).
   - Not measured: local disks. On the workstation #115 found threads slow for small objects.
   - Nothing intense on the head node: no test suite, no guard, no benchmark. The account has 2 CPUs and 8 GB there, page cache and the
     session included (cgroup). The user's limit is 4 CPUs and about 32 GB. `uv` there is older than the project requires: use `.venv/bin/python`.
2. **The benchmark on the workstation and the server**: postponed (User, 2026-12-31), the shared server is too busy; wait until the user
   has another system online. The pages say nothing about local disks until then.

**Cluster A: measuring `get_many` (#129) and random tenths of small objects (#127) again** (done, a record)

Pull `dev`, and run in a job like the one of the last benchmark (one node to itself, 64 GB, requeue; its script is in `bench-data/cluster-a`).
`<old>` is the result file of job 1484901, `<new>` a new file in the home directory, `<main>` and `<mds>` the environments.

1. `UV_PROJECT_ENVIRONMENT=<main> uv sync --frozen --python 3.12 --group benchmarks`. Check that `<main>` imports blobhoard from the pulled
   clone and that `Store.get_many` has `prefetch_threads`.
2. Once, before the first start: copy the old search for the best settings, so that the subsets use them and nothing is searched again:
   `grep '"suite": "search", "system": "blobhoard"' <old> > <new>`
3. In the job, first both commands with `--scale 0.01 --repetitions 1`, another `--root` and another `--out`, without the copied search:

   ```console
   <main>/bin/python benchmarks/run.py --root <root> --out <new> --mds-python <mds>/bin/python \
       --system blobhoard --suite random subset --dataset 32k 256k mixed
   <main>/bin/python benchmarks/run.py --root <root> --out <new> --mds-python <mds>/bin/python \
       --system blobhoard --suite random --dataset 2m 16m
   ```

   A dry run with cluster B's results showed 100 measurements in all (and one deletion per dataset) and no search. If lines with "search" appear in the full run, stop: the
   copied lines do not match.
4. Copy `<new>` to where the results of both clusters are. When merging, leave out its copied search lines.

**Not checked:** #127 on the workstation, whose read-ahead of 128 KiB differs from the node it was measured on.

**Working on a compute node of cluster A:**
- GitHub over SSH is blocked there: fetch and push through the login node (`ssh <login node> 'cd <clone> && git push origin dev'`).
- `/tmp` is small and shared. Run the tests and the guard with `TMPDIR` in `/dev/shm`, and delete the directory afterwards.
- With the node's Python 3.14 the guard and `ty` fail: `backports.zstd` is only installed for older versions. Use `UV_PYTHON=3.12`; for `ty`, a 3.12
  environment with all extras and the groups `docs` and `benchmarks`.

## The second benchmark (2026-12-23)

**Cluster A: finished on 2026-12-30** (job 1484901, 32 h, at 1b847a7 with blobhoard 0.2.0). Nothing is running there. The user has seen a
summary of the results.
- Copies of the results of both clusters, with reports, logs, job scripts and handoffs: `bench-data/cluster-a` and `bench-data/cluster-b`, in the
  clones on the workstation and on cluster A (ignored by git; `sha256sum -c SHA256SUMS` checks them).
- 1897 measurements, no errors, nothing ran out of memory. No final stream failed, so the fallback of #123 is still only tested with
  simulated failures. 8 measurements were still disturbed when repeated.
- Shuffled streams: of the approximate group blobhoard is fastest at every size except `128m`, where MDS is (28995 against 19571 MiB/s); at `16m`
  the ranges of the two overlap. Of the exact group, raw files are ahead or level everywhere except `128m`, where HDF5 is.
- Weak: subsets of small objects (`256k`: 809 MiB/s, raw files 3452, full streams 12812), `get_many` (`2m`: 630, raw files with hints 1106; but
  single reads 55, so unlike on cluster B it does help), and writing (slowest of all systems, with 1 and with 8 workers).
- The "storage" line is below what streams reach, as on cluster B.
- Cached metadata could not be dropped, which favours raw files; the results must say so.
- Before results are shared: remove `kernel_command_line` from the environment lines, and the storage servers' addresses from the log.
- `/scratch` there is wiped on 2027-01-05, with the environments; the results are in the home directory.

**Cluster B: finished on 2026-12-25** (job 298048, 20.5 h). Read `~/blobhoard-cluster/HANDOFF.md` there first; results and report are in
`~/blobhoard-cluster/results`. Nothing is running there. The user has seen the results.
- A copy for the workstation: `bench-data/cluster-b` in the clone there (ignored by git; the user copies it). It has the results, the
  report, the logs, the job scripts and the handoff; `sha256sum -c SHA256SUMS` checks it.
- WebDataset with small shards at `128m` had 1 of 5 streams, because its fastest setting needs more than 64 GB. The harness now falls back
  to the next fastest setting, and subsets have one definition of speed (#123). Make reports with the new `report.py`, also of old results.
- The other machines run the new version, as cluster A did.
- The "storage" line is below what streams reach.
- Later, not now (User, 2026-12-28): `get_many` is about 5 times slower there than raw files read with threads (`2m`: 1518 against
  7828 MiB/s) and no faster than single reads. Probably because it relies on `WILLNEED`, which did nothing there.
- At `2m` blobhoard's default stream is slower than MDS (29831 against 36919 MiB/s).
- WebDataset's streams of `128m` were measured again with 96 GB (User, 2026-12-28): small shards reach 25732 MiB/s, all 5 streams worked. For
  reports use `benchmark-2.jsonl` and `webdataset-128m-96g-small-shards.jsonl`; the results must say that this entry had 96 GB.
- Disturbed measurements differ little from clean ones: 20 have a clean repeat (median of first/repeat 0.99, most within 5%), and
  leaving all disturbed ones out changes 6 of 247 medians by more than 5%, at most by 13%. Keep them and publish this comparison.
- Checked before: the harness tests in both environments, and all of the benchmark at 1% (859 measurements, no errors). Running out
  of memory ends only the attempt; Slurm may still call the finished job OUT_OF_MEMORY. `benchmark-2.finished` says whether it finished.
- The job is free but can be preempted. It is then requeued and continues with the same `--out`.
- Data on scratch is purged after 30 days without access; results and environments are in the home directory.
- Default striping for all systems. A file's part beyond 64 GiB is on another flash pool, 20-25% slower in large reads than the
  8 stripes before it. That concerns LMDB, SQLite and HDF5, not sharded stores; the results must say so.
- `posix_fadvise(WILLNEED)` loaded nothing there, so hints probably have no effect. Cached metadata cannot be dropped.
- Before results are shared: remove `kernel_command_line` from the environment lines; there it holds network addresses of the node.

**Next:** the workstation and the server
with the current `dev`: 1% first, since the new fallback was only tested with simulated failures.

**The harness is finished and rehearsed.** The user approved starting them (2026-12-24) and opens a
fresh session on each machine. The plan is `agent/plans/benchmark-2.md` (#118 to #122). To run it on a machine:

1. Follow `benchmarks/README.md` ("Running Them"): two environments, the harness tests in both, then the one command for all
   datasets. The suite is the same everywhere; do not adapt it. Results record the commit, so run from a clean clone of `dev`.
2. Look at `df` first: about 650 GB must be free, and other people use these disks. Keep `--out` where it is not wiped.
3. On the workstation, the user starts the metadata helper (`sudo`), and no backup should be running. On the clusters, get the
   user's approval before submitting a job; check first that running out of memory fails only the attempt, not the job.
4. A killed run continues with the same command. Expect about 33 h plus storing and deleting per machine (`2m` alone took
   5.5 h in the rehearsal, with many repeats), so a job with a time limit may need several submissions.
5. Afterwards show the user the results (`report.py`); how to analyze and present them is decided then.

From the rehearsal of `2m` on the workstation (`/scratch/lk3591/blobhoard-bench2`: `full/results.jsonl`, `full/report.md`, and the
environments `env-main` and `env-mds`):
- Chosen by a short comparison (2 runs each): HDF5 as one byte array (faster at `2m`; at `32k` with 32 workers a dataset per object
  was 15% faster), MDS with its default shards of 64 MiB.
- Seen in the rehearsal: from its first streams on, the workstation's disk was slower (reference 2200-3900 instead of about 4300
  MiB/s), so many measurements are repeated. Not the memory limit and not a full page cache (both tested). A backup was
  reading the same SSD, and the run had written over 1 TB; which of them it was is not known. blobhoard streams `2m` at
  2500-3100 MiB/s with much kernel CPU time, limit or not: probably the effect in `notes/m7-streaming-cpu.md`.
- The rehearsal was killed at 17:28 on 2026-12-23: 64 WebDataset workers with 1 GiB shuffle buffers exceed 64 GB, and
  systemd 252 stops a whole scope then. Now started as a service with `OOMPolicy=continue` (tested; `benchmarks/README.md`).
  On cluster A running out of memory fails only the attempt, not the job (tested); still to check on cluster B.
- **The rehearsal finished at 20:33 on 2026-12-23** (one failed attempt, the one above; its large files are deleted). Results
  and report: `full/results.jsonl` and `full/report.md` in the rehearsal's directory. Speeds are provisional: the disk was
  uneven and cached metadata was not cleared. Next: the user looks at it and decides about the real runs.
- After the rehearsal (2026-12-24): approximate shuffles are matched by quality (#122, `benchmark-2.md`, "Shuffling"). The rehearsal's
  streams of WebDataset and MDS (approximate) are therefore out of date. The check for it filled the workstation's `/scratch` for
  about 90 seconds (four copies of 256 GiB): never keep more than the source and two stores there, and look at `df` first.
- Settled by the user: equal physical hardware with light tuning (fewer workers than CPUs can be faster); CPU and memory use
  are not results; no multi-node runs; SQLite stays, MDS and HDF5 are added; the range of sizes is not narrowed; one system at a
  time, not alternating; an Arm node on cluster B is fine.
- MDS works on Python 3.12 on the workstation and on Arm (cluster A). Not checked: on cluster B, whether the compute nodes
  mount Lustre, the quota, the charging and the memory limit. The numbers under "Time" are calculated, not measured.
- Job 1467929 on cluster A completed on 2026-12-23 (22 h); its results were not looked at yet. Its repeat, 1470939, was
  cancelled on 2026-12-24. `/scratch` there is wiped on 2027-01-05.

## Two features after 0.1.0 (2026-12-23)

While the cluster job runs, the user chose elastic resume and batched random reads. Both are built, reviewed and merged
into `dev` (2026-12-23): `agent/design/elastic-resume.md` (#114), `agent/design/batched-reads.md` (#115).
Reviewed by the user, who had the guide's text on both cut to a few sentences.
**0.2.0 is released (2026-12-23)**, built from dev at fcfb2e4: on PyPI, tag `v0.2.0`, site published; an installation from
PyPI was tested. Next: the cluster benchmarks, step 5 below.
`CHANGELOG.md` is new and public (#116).

- Checked beyond the suite: 808 random stores for batched reads; 4,464 random epochs with 2,269 changes of setup for
  resume (written from the design alone); stream orders equal to 0.1.0 in 288 configurations.
- Not measured: `get_many` on the cluster's file system. A candidate for the next visit.
- Known, from 0.1.0, not changed: `store.stream(worker=0, num_workers=1).state_dict()` always reports position 0.

## The way to 0.1.0 (handoff of 2026-12-22)

The user decided (#105): 0.1.0 does not wait for the cluster results. The format and the documentation come first, then the
release, then the benchmarks. Format before documentation is the agent's recommendation, because a change of the
format changes the documentation too; the user left that order open. Bug hunting is finished: no sixth general round.
Stop for the user's review after each step.

**0.1.0 is released (2026-12-22)**, built from dev at 216b06b: on PyPI, tag `v0.1.0`, site published, `main` is the default
branch; an installation from PyPI was tested. Steps 1 to 4 are done.
**Start here: step 5, the benchmarks.** First look at job 1467929 when it has ended (see the deadline below).

Before the release: step 3 was done (2026-12-22): version 0.1.0 in `pyproject.toml`,
`CITATION.cff` and `uv.lock`; all checks, the documentation build and the guard pass. macOS is dropped
(#113). On GitHub the `pypi` environment exists now (only `v*` tags) and `github-pages` allows `main`. The pending
publisher on PyPI is confirmed by the user; it names `workflow.yml`, so our `publish.yml` was renamed to that. Step 2 is done (#109 to #112): the user went through the documentation in several
rounds and had it committed on 2026-12-22. They have not commented on the last version of the guide (longer, on their
request) or on the benchmark pages, so ask briefly whether anything is left.
The unfinished cluster section of the benchmarks is in `agent/notes/m11-cluster-section.md`; its results go into
`docs/benchmarks.md` and `docs/benchmark-details.md`. Step 1 is done and approved by the user (2026-12-22): #106 to #108,
`agent/notes/m11-format-review.md`. The format is 1.0, no longer a draft; `docs/specification.md` section 3.1 has the rules for
versions. `tests/data/format-1.0.zip` is never regenerated.
The cluster's clone must not get these changes before its job has ended.

**Pages of the site (#112, 2026-12-22):** `docs/guide.md`, `benchmarks.md` with `benchmark-details.md`,
`api.md`, `specification.md` (was `format.md`). `benchmarks/README.md` only says how to run the benchmark; the cluster
results go into the two pages in `docs/`. Figures: `figures.py --out docs/figures` on `final.jsonl`
(`/scratch/lk3591/blobhoard-final/results` on the workstation).

**README figure (user, 2026-12-22):** `docs/figures/performance.svg`, drawn by `benchmarks/figures.py`: plain bars at 2 MiB, both
panels in MiB/s (#111). Look at it again with the cluster results: the user would like a comparison that shows the
advantage over raw files, if the results support one. Proposal then: 8 processes in both panels (random access now uses 1).
On the workstation raw files lead random access by median up to 16 MiB; blobhoard clearly leads streaming at 32 and 256 KiB.

**Step 1: review the on-disk format.** After 0.1.0 people have data in it, so this is the last cheap moment to change it.
- Input: `docs/format.md` (13 sections), `agent/design/design.md`, the format decisions in `agent/decisions.md`.
- Compare every statement with the code, in both directions: does the code write exactly this, does the reader check it,
  is anything the code relies on missing from the text? Modules: `_zip`, `_zstd`, `_shard`, `_index`, `_catalog`,
  `_snapshot`, `select` (saved selections).
- Best test of the text: a small reader written only from `docs/format.md`, without importing `blobhoard`, run on stores
  with every feature (compressed, several commits, deletions, added columns, optimized, selections).
- Then ask what we would regret: how a later version adds something (section 3.1; versions are in the store descriptor,
  manifests, shard descriptor, catalogs and selections; do index files need more?), what an old reader does with
  unknown fields or a newer minor version, fields without a use, limits, alignment, checksums, names of files.
- Settled decisions are not reopened without a concrete problem.
- Deliverable: a list of findings, each with background, options, trade-offs and a recommendation, for the user to
  decide. Changes to the format need their approval. After that remove "draft" (`docs/format.md`, title and status;
  `docs/limitations.md`, first list), worded for the release.

**Step 2: review the README and the documentation in detail.** The user finds them "a tad messy" and has not reviewed the
site's text in detail.
- Files: `README.md` (614 words), `docs/guide.md` (1890), `how-it-works.md`, `limitations.md`, `api.md` and the docstrings
  behind it, `index.md`, `benchmarks/README.md` (7783).
- First an analysis (order, repetition, gaps, wrong or untested claims, what a new user needs first), agreed with the user;
  then rewrite section by section. The README's opening line and shape are the user's; "Use of Generative AI" is not
  touched (#101). Only measured claims (#73).
- `benchmarks/README.md` contains the unfinished section "On a parallel file system" (pending results). It must not be
  released like that. Proposal: take it out of the file and keep it in `agent/notes/` until the results are in. The
  README's sentence that no results for a shared file system are published yet stays true.

**Step 3: release setup.**
- GitHub: earlier notes say the `pypi` environment is configured, but on 2026-12-22 the API listed only `github-pages`.
  The user must check it, and the pending publisher on PyPI (not visible to us). No project `blobhoard` on PyPI yet.
- Allow `main` in the `github-pages` environment (only `dev` is allowed).
- `version` 0.1.0 in `pyproject.toml` and `CITATION.cff`, then `uv lock`. The classifier "3 - Alpha" can stay.

**Step 4: release** (`agent/release-process.md`): guard, `release/publish.py --version 0.1.0`, review of `main`, push with the
tag, which uploads to PyPI. `publish.py` and the push need the user's approval. Then make `main` the default branch, and
check the site and an installation from PyPI.

**Step 5: the benchmarks**, at least another week of work (user). See the next section.

**A deadline that does not wait for step 5:** `/scratch` on the cluster is wiped on 2027-01-05. The results are in the home
directory and safe, but repeats need `/scratch`. So when job 1467929 has ended (limit 48 h, so by 2026-12-24), look at it
briefly, whatever step is under way: errors in the log, number of disturbed measurements, `m9-cold-order.py`. Then ask
the user whether to submit repeats.

**Pushed:** `dev` up to 216b06b, `main` and `v0.1.0`; all workflows pass. Ruff's cache can hide import-order errors that
CI finds: use `ruff check --no-cache` before a push.

## The cluster job and what was done before (2026-12-22)

**The final job 1465493 ran 52 min and did only half its work.** Its first part (stream, random, calls at scale 2.3)
stopped at once: LMDB's map was full while it stored `32k` (`MDB_MAP_FULL`), so there are no stream, random or calls
measurements. The second part (ingest, open) finished: 78 measurements, no errors, `oom_kill` 0, `memory.max`
68719476736 (the limit was reached 510261 times, which is page cache). Disturbed: 9 of 78, 14 to repeat with all
systems (not set aside yet).

Cause, measured on the node (5% scale): LMDB's page here is 32 KiB (the OS page of 64 KiB, capped by LMDB 0.9), not
the 4 KiB the map size assumed. `32k` needs 1.38x its payload, `256k` 1.06x, `2m` 1.01x. At scale 2.3, `32k` needs
about 355 GiB against a map of 314 GiB; `256k` and `2m` would have failed as well. The rehearsal at 1% fitted into the
1 GiB of slack. Second finding: CephFS does not track sparse files, so LMDB's `allocated_bytes` there is its map size,
not its use (the lmdb ingest lines of job 1465493 report exactly the old map).

Fix in b0e5e32 (`benchmarks/systems.py`, `LMDB.ingest`): read LMDB's page size after opening and size the map to
the exact bound, the pages each value takes plus 64 bytes per object plus 1 GiB. Checked at 5%: all three datasets
fit, file = use + about 1.2 GiB. ruff, ty (both configs) and the benchmark tests pass. The guard's test step cannot
run here: the cluster's `uv` is 0.12.5, the project needs >= 0.13.15 (its scan passed).

**Waiting for:** job 1467929 (`3-benchmark.sh` again, approved by the user on 2026-12-22): part 1 in full, plus the
14 disturbed ingest measurements, which were set aside (`benchmark.jsonl.set-aside`; the file before that is
`benchmark.jsonl.before-set-aside`). Finished measurements are skipped. Its log is `bh-benchmark-1467929.log`. The
lmdb ingest lines kept from 1465493 report the old map as `allocated_bytes`; say so in the results, or use
`disk_write_bytes`. Keep this clone clean until the job has ended. Then continue with "Next, in order" below.

**README (approved by the user, 2026-12-22):** rewritten from the outline of 80c7d91; `tests/test_docs.py` creates its
example data (video clips). This also repairs CI: since 80c7d91 the README had no Python examples, which was the only test
failure on Linux and in the guard. The macOS job of that run got no machine from GitHub (not our code). Do not pull into
the cluster's clone before the job has ended. Later: cluster results into the README's Performance section.

**Other work while the job runs (user, 2026-12-22):** done: PyPI preparation (full URLs in the README, description), the
generative-AI statement (#101), the documentation site (#102, #103; https://lukekurlandski.com/blobhoard/). The README is
only a front page now; everything else, also the format specification (`docs/format.md`), is in `docs/`. The site is
published on a push to `main`, or by starting `docs.yml` by hand, not on pushes to `dev`. Before the first release, allow
`main` in the `github-pages` environment (it allows only `dev`). The user has not reviewed the site's text in detail.
The raw result file is not published. The `zipfile` report is not filed.

**Fourth round of bug hunting: done (2026-12-22), commits e4dc741 and later, pushed.** Every module and
public feature; what was checked and found is in `agent/notes/m9-round4.md`. Twelve fixes, one of them data loss
under unusual conditions. #104 (`Store.path` is now absolute) is accepted, the push approved. The cluster's
clone does not have these fixes and must not get them before its job has ended.

**Fifth round of bug hunting: done (2026-12-22), pushed.** Two fixes, `agent/notes/m9-round5.md`: parallel `put_many`
with items without a key, and `gc` with a retention time of NaN. The cluster's clone must not get them before its job
has ended. When it has, run `agent/notes/m9-cold-order.py` on the results before using the cold random reads, and
correct the sentence about them in `benchmarks/README.md` ("Cold reads"); the reason is in the same notes.

## Before that (2026-12-21)

**Done:** the cluster analysis, the test suite, the two-node check (`agent/notes/m9-two-nodes.py`; R6 settled for
CephFS), the trial with 64 GB (passed; last section of `agent/notes/m9-cluster-analysis.md`), and #99, accepted by the
user: 64 GB for all systems and all runs. The public text about the warm-up (README, `WARM_UP`) now says that 4 s
holds for the workstation. The data is on `/scratch` (user), Python 3.13.

The two commands of the final job were rehearsed together at about 1% (interactive node, no memory limit, reference
of 0.5 GiB, 2 repetitions): 433 measurements in 26 min, no errors, no duplicates; `report.py`, `figures.py` and the
`report` and `set-aside` of `m9-with-reference.py` work on the common file. Its speeds mean nothing.

**Waiting for:** the final job `bh-benchmark`, approved by the user and submitted on 2026-12-21 (`squeue --me`, or
`sacct --name=bh-benchmark -S 2026-12-21`). Script, log (`bh-benchmark-<job>.log`) and results (`benchmark.jsonl`,
`benchmark.jsonl.reference`) are in `~/blobhoard-cluster`, outside the repository, because the files there name the site.
**Keep this clone clean and its code unchanged until the job has ended:** it refuses to start with uncommitted changes,
and every measurement loads the code anew. Estimates: 13-17 h for the original sizes including the reference, plus
several hours for the larger stores; job limit 48 h; about 1.7 TB on `/scratch` at a time.

**Next, in order:**
1. Read the log: `memory: max=` must be 68719476736; `oom_kill` 0; no `PART FAILED`; no errors in `benchmark.jsonl`.
   Timed ingest is the one part never tried under the limit. If the job was cut off, the same script continues it
   (finished measurements are skipped); submitting it again needs the user's approval.
2. `m9-with-reference.py report <file>`: how many measurements were disturbed (threshold 25%, #100). One disturbed
   measurement repeats that case and repetition for all systems, so show the user the count before `set-aside` and
   ask before submitting the repeats. In the rehearsal, whose small reference was noisy, it was 404 of 433.
3. Streams measured for less than 5 s give no number; blobhoard with 32 workers is expected to have about 9-11 s.

**Then:** results into `benchmarks/README.md`, stating both setups: workstation 120 GB, 10 s, no limit (504 GiB of
memory); cluster 256 GiB, 5 s, 64 GB, because real datasets usually do not fit in memory. Do not compare absolute
numbers between the machines. Then stop for the user's review.

**Deadline:** `/scratch` is wiped on 2027-01-05. Afterwards remove the benchmark's directory and environment there.
Every push needs the user's approval.

## The cluster session: the user's instructions (2026-12-18)

The session runs on the cluster itself, in an interactive allocation with ample CPUs, from a fresh
clone of `dev`. It does the tests and the benchmark there, which closes Milestone 9.

**1. First, analyze the system, before running any test or benchmark.** Find out how best to execute
them, above all where the data should be stored: for example `/scratch`, `/home` or `/shared/rc`. For
each candidate: file system type and mount options, free space and quota, purge policy, whether other
nodes see it, and a small measurement of throughput and metadata cost. Also: the CPUs and memory the
allocation really has, the scheduler's partitions and limits, what the node's local disk is, whether
root is available (probably not), and whether `strace` and `uv` are installed. The benchmark needs up
to 750 GB at a time.

**2. Test freely inside the interactive session.** The user allows this without asking each time: the
test suite, trial runs, and the 1% benchmark pass.

**3. Stop before the real benchmark.** Give the user the plan and wait for their approval before
submitting the real experiments. The plan says: where the data goes and why; the jobs (node, CPUs,
memory, exclusive or not, time limit, expected duration); the exact commands; how cold reads are made
cold; what could distort the results; and what is cleaned up afterwards.

(Progress: "The cluster job and what was done before"; then: "The way to 0.1.0".)

Rules that still hold:
- Nothing intense on the head node, including the test suite. Any job submitted from the session (also
  one for a second node) needs the user's approval. So does every `git push`.
- This repository is public: no host, login, site or user names in it, and none in result files that are
  committed.
- The benchmark is the same on every machine: choose where and how it runs, but do not adapt its cases,
  sizes or settings to the hardware. It runs once. Only a correctness bug or a severe slowdown leads to
  changes; settled decisions and tuning are not reopened (#90). One exception is proposed, for how streams are
  timed and how much memory there is (#99).
- Report measurements, not guesses, and give a conclusion only when its data is complete.

Work to do there, in order: the test suite; two nodes on one store (checks listed under Milestone 9,
"Two nodes"; no script yet); the benchmark (steps under Milestones 7 and 8, "How to run it on another
machine", but step 1 above comes first, and its step 6 only after approval); then a section with the
results in `benchmarks/README.md`, which says today that the benchmark has not been run on a parallel
file system.

Known from the short trial of 2026-12-15 (`agent/notes/m7-cluster-results.md`; check that it still holds,
the cluster has had maintenance since and the node may differ):
- The file system was CephFS, not Lustre or GPFS, so the results say nothing certain about those two.
  The node was ARM with 64 KiB pages. The suite passed (537 passed, 9 skipped).
- Data read before comes from the servers' cache, even with this node's cache empty: 4 KiB reads took
  0.63 ms the first time and 0.21-0.24 ms after that. The five repetitions read the same data, so the
  plan must say how to deal with this.
- `/proc/self/io` counted no CephFS reads, so the "disk / asked" columns are useless there.
- Dropping cached metadata needs root. Without it, loose files are favoured in cold runs.
- One of the file systems was full at the time.

Open for the user, not blocking: a generative-AI statement and a `CITATION.cff` in the public README;
whether to publish the raw result file. Milestone 10 is committed; its documents may still get comments.

## History and details

- **Phase 0 (setup): done and approved, 2026-12-13.**
- **Phase 1 (design): complete pending the user's final look at the revised documents
  (2026-12-13).** Three review rounds (`agent/notes/phase1-review-{1,2,3}.md`); all open
  questions resolved (`agent/notes/phase1-questions-and-risks.md`).
  - Design (dev-only per #23): `agent/design/design.md`, `FORMAT.md` (moved to the top level in M10, #97),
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
  - CI on macOS passes (run 49662207585, 2026-12-15).
  - First CI run of the library (ec975f2) failed; fixed in ec02cd2: the CLI could leave the lock
    behind when a signal arrived while a writing command started, PyTorch's warning about more
    workers than CPUs, ty needs Python 3.12 in CI, and a `bsdtar` that cannot read zstd entries.
    At ec02cd2 the guard, lint, build and Linux 3.12-3.14 pass.
- **Milestones 7 (benchmarks) and 8 (light optimization): closed by the user, 2026-12-17 (#90).**
  Results: `agent/notes/m7-final-results.md`. No more tuning or workstation benchmarks.
  - **Left for the cluster, one visit, before the format is frozen; does not hold up Milestone 9.**
    It was under maintenance on 2026-12-17; every job and the push it needs require the user's
    approval. In this order: test suite; two nodes on one store (locking, links, reading a commit
    made on the other node; never tested, R6); the final benchmark once. Only a correctness bug or a
    severe slowdown leads to changes.
  - Caveats there: streams read the same data repeatedly, so the servers may cache it; dropping cached
    metadata needs root, and without it loose files are favoured.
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
    Afterwards the same on the cluster: the plan for it comes first, see the top of this file. The
    earlier idea was a whole node requested for exclusive use and not in an interactive session. The storage there is shared, so the spread
    matters more.
  - **If the report says streams were too short** (above about 6,900 MiB/s; #84): repeat those cases for
    all systems with the same `--out` file, for example `run.py --root <root> --out <file> --suite stream
    --dataset 2m --only workers=32 --warm-up 5`. The report and the figures then use only the new runs.
    Still too short (above about 10,300): a dataset of 256 GiB (`--scale 2.3`), in a file of its own,
    because the report does not tell sizes apart.
  - **The user's direction:** priorities are streaming >> random access >> batched writes >>
    single writes. Ingest is measured too (user, later the same day). Short preliminary runs and optimization come
    first (so M7 and M8 overlap), then a long overnight run.
  - The notes of 2026-12-15 (`agent/notes/m7-*.md`) used an older harness (datasets `large` and
    `lognormal_100k`, suites `startup`, `mixing` and `parts`); it is in the history at a2473ed.
  - Do not edit `benchmarks/*.py` while a run is going: every measurement starts a fresh process.
- **Milestone 9 (bug hunting and polishing): pending on the cluster visit only, since 2026-12-17.** Order: writer, crash
  recovery and maintenance first, because bugs there can lose data.
  - Done (2026-12-17), writer: failures the program survives (a full disk) could lose data in three
    ways: an error just after publishing deleted the new snapshot's shards; a shard that could not be
    closed was skipped by the next commit; a failed header write left bytes behind a shard. Fixed,
    with tests that fail each step once (`tests/test_store.py`, last section; #91 accepted). Also:
    metadata SQLite cannot hold is refused before anything changes; `create` syncs the parent directory.
  - Done (2026-12-17), `verify`/`repair`, streaming resume, CLI: a writer that could not write its lock
    left it behind; `repair` trusted the shard table of a damaged index file and could lose objects;
    `Stream` repeated data after some resumes (#92); the CLI showed a traceback when SQLite
    reported a full disk. Random failures are now a test (`tests/test_failures.py`). One damaged byte in
    an index, shard, deletion list or manifest never gave wrong object data unnoticed in about 2,800 trials, and every
    damaged index file was repaired.
  - Done (2026-12-17): catalog checksums in the manifest (#93). Stores written before need to be written
    again (only a leftover benchmark store in `/scratch` is affected).
  - Done (2026-12-17): `ingest`, `select`, `_zstd`, PyTorch adapter reviewed. Damaged and truncated tar
    files could lose or change objects silently (#94). `Selection.sample` took a NumPy float32
    for a count of 0.
  - Done (2026-12-17), second round: read what the first left out (`_index`, `_zip`, `_view`, `_random`,
    `_catalog`, the readers in `_shard`, the reading half of `store`). All fixed, with tests:
    - A child forked while another thread read by key blocked for ever (#95).
    - With a deletion list, every random read copied or recomputed an array as long as the list. With
      100,000 deleted objects, warm: `get` 267 -> 18 us, `MapDataset` 106 -> 9 us,
      `shuffle="exact"` 414 -> 171 us per item (one run each).
    - `view` of an object in a truncated shard returned fewer bytes without an error.
    - `copy_to` an unbuffered file or pipe that takes part of a write lost the rest.
    - A store at a path starting with `//` could be created but not used.
    - `verify` raised instead of reporting for a shard replaced by an empty one and for index rows with
      unknown flags; streams ignored such flags.
    - Damaged text in a catalog, and index rows out of range, raise `FormatError`. `Item.key`, `Item.meta`
      and `Selection.save` raise `SnapshotExpiredError` after `gc`, as other reads do.
    - `put` of an empty array with several dimensions failed.
    - Cleanup: code used only by tests removed (`Catalogs.__len__` and others); one place each for missing
      files, decoding locations, writing entry headers, checking a selection's store, building columns.
    - New: `tests/test_concurrency.py` (readers against a writer that commits, reshuffles and collects).
    - Run: 3.12, 3.13, 3.14; the slow tests with `BLOBHOARD_SCALE_ROWS=2e7` (not at 10^9).
    - Known and not changed: a NaN in a float column is stored as NULL (now documented at `put`); merging
      index or catalog files does not check its inputs (#93); opening does not verify index files, so
      a damaged one can give wrong data unless `verify` or `verify_reads` is used; a damaged chunk
      table can raise `IndexError` in a stream.
    - Two nodes on one store: never tested (cluster, see above).
  - Done (2026-12-17), third round, items 1-3 of the list below. Fixed, each with a test unless noted:
    - `gc` deleted the snapshot that running jobs read if the store had not changed for a day (#96,
      accepted).
    - `optimize` took time quadratic in the number of shards in stores with many deletions: 22,223
      shards, 200,000 deleted objects: 142 -> 22 s; twice that: 45 s (no test; one run each).
    - `get` of objects above 2 GiB copied everything read so far for each further 2 GiB: 12 GiB object,
      warm: peak 24 -> 14 GiB, 0.8 -> 1.9 GiB/s (`readinto`: 3.5).
    - A garbage collection during `fork` that freed an abandoned store blocked for ever (shown by
      forcing the collection; never seen in practice).
    - `Item.key`, and a commit after deleting one of an object's keys, looked up every key of the object:
      100,000 keys, 400 -> 55 ms. Parallel `put_many` kept every key of the call in memory (no test).
    - Found sound: random reads, streaming and commits with 50% deleted (400,000 objects) and after 1,000
      commits; `DataLoader` with fork and spawn, persistent workers, about 20 resumes per epoch, a
      writer that commits, optimizes and runs `gc` meanwhile, loaders started inside a running stream.
    - Known and not changed: a commit costs about 0.6 us per entry of the deletion list (130 ms at
      200,000); `optimize` empties the list.
    - Cleanup: conditions in `Writer._put_parallel` simplified; `cli`, `ingest`, `torch` and the rest of
      `_maintain` read again and left as they are.
  - Done (2026-12-17), found by the macOS CI run of 8ce37a7: `get`, `read`, `readinto`, `copy_to` and
    `Item.read` did not keep the shard open while reading it. With several threads and more shards than
    the cache holds (256), the cache could close it first: `Bad file descriptor`, or in principle data
    of another shard if the number was reused (not observed). There since Milestone 2. Prefetching in
    streams was not affected. Test: every one of these reads with an eviction before each system call.
  - **Pending: the cluster visit (user, 2026-12-17). Milestone 9 closes once its steps have run; there
    is no fourth round.** The cluster is under maintenance, so Milestone 10 goes first; the user says
    when the cluster is back. Run the session there from a fresh clone of `dev`. **Instructions: top of
    this file (user, 2026-12-18); where they differ from the list below, they win.**
    - The steps, in order, are under Milestones 7 and 8, "Left for the cluster": test suite, two
      nodes on one store, the final benchmark once ("How to run it on another machine").
    - Rules from the user: approval before submitting any job; nothing intense on the head node (also not
      the test suite); no host names, logins or other users' names in this repository, which is public.
    - First find out, with light read-only commands: the file system, the scheduler, quotas, node limits.
    - Two nodes: there is no script yet. Put the store on the shared file system and check at least: a
      second writer is refused while the other node holds the lock; with the lock broken, only one commit
      of the same snapshot number wins; a commit is visible after `refresh` on the other node and reads
      back correctly; a reader survives `optimize` and the default `gc` run on the other node.
  - Done (2026-12-22), fourth round, exhaustive: `agent/notes/m9-round4.md`.
  - **Third round as agreed (user, 2026-12-17).** Targeted, not another read-through: every
    module has been read once, and the two serious bugs of the second round needed unusual
    conditions (threads plus `fork`; a store with many deletions), not closer reading.
    1. Speed in unusual stores: reads, streaming and commits with many deletions, many small commits,
       many keys per object, very large and tiny objects. Look for cost per read or per item that grows
       with the store; the benchmarks use clean stores and cannot show it.
    2. Realistic training: `DataLoader` with fork and spawn, persistent workers, resuming in mid-epoch,
       also while a writer commits and runs `gc`.
    3. Cleanup of `ingest`, `cli`, `_maintain` and `torch` (so far read only for bugs), and of
       overly long functions such as `Writer._put_parallel`, only where the result is clearer.
    4. Two nodes on one store: part of the single cluster visit (#90); jobs need the user's approval.
- **Milestone 10 (documentation): in progress since 2026-12-17.** Milestone 9 stays pending meanwhile.
  - Answers (user): README with nearly everything, `benchmarks/README.md`, top-level `FORMAT.md` (#97);
    allowlist change approved. Class attributes in `Attributes:` blocks (#98): done for src, tests,
    benchmarks and release.
  - Done and committed (2026-12-17 and 18): FORMAT.md at the top level;
    `benchmarks/README.md` with three figures (`benchmarks/figures/*.svg`, from the final result
    file); README rewritten; `tests/test_docs.py` runs the README's Python examples; a test that a
    range of a compressed object decompresses only its frames (backs the README's claim);
    classifier "3 - Alpha"; allowlist changed (#97). Guard clean, all suites pass.
  - Both READMEs rewritten again (user, 2026-12-18): the cmpool README is inspiration only, its format
    must not be copied. The main README follows a dataset's life (fill, look up, pick a subset, train,
    maintain), with pitfalls next to the feature they concern; the benchmark README gives the answers
    per workload first, then the setup, then every number.
  - Before a release: PyPI does not resolve the README's relative links and figure.
  - Open for the user: publish the raw result file (4 MB, 1.1 MB gzipped) so the figures can be
    rebuilt? Side finding, not pursued: blobhoard makes 2 `getpid` calls per random read (fork checks).
  - The simplified public explanation of how the system works (#23) goes into the README.
  - Claims: only measured ones (#73). C1-C14 are in `agent/design/design.md` section 4, the results in
    `agent/notes/m7-final-results.md`, including the cases where another system wins. They are from the
    workstation; nothing may be claimed for Lustre or GPFS from them. Leave a place for the cluster's
    results, and do not call the format final: it is frozen with the first release, after the cluster visit.
  - Out of date today: `README.md` ("design phase, no usable API yet"), `pyproject.toml` ("Planning").
  - Boundary: README, FORMAT.md and `benchmarks/` are exported, so no decision numbers or references
    to `agent/`.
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
- PyPI trusted publishing via `.github/workflows/workflow.yml` on `v*` tags; the pending
  publisher and the `pypi` environment are configured.

## Notes for Phase 1 review

- `agent/design/api/blobhoard/torch.pyi` imports torch, so `ty check` can only check
  `agent/design/api/blobhoard/__init__.pyi` (passes) until torch is a dev dependency.
- Some competitor facts are from memory, not yet measured; the analysis marks web-checked
  ones with [w]. Public claims in design.md §4 are all tied to benchmarks/tests.
