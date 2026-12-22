# Review of the README and the documentation (step 2, 2026-12-22)

Status: approved by the user and carried out (#109, #110). The findings describe the text before the changes.
Read: `README.md`, all of `docs/` (`format.md` only to section 4), the docstrings, `benchmarks/README.md` up to
"Every number". The shell examples of the guide were run by hand; no test runs them.

## Wrong or misleading

1. **Sorted input streams skewed, and the text says otherwise.** `directory` walks in sorted order. Objects are spread
   at random over the open shards, but appended, so a chunk holds objects that arrived at about the same time.
   Measured on a scaled model of 1 TiB (1 KiB objects standing for 4 MiB, 10 classes in sorted order, after
   `optimize`), batches of 64:

   | Input | Classes per batch | Share of the largest class |
   |---|---|---|
   | sorted, one commit | 5.8 of 10 | 34% |
   | sorted, `commit_every` 100 GiB | 5.8 | 33% |
   | sorted, then `optimize(reshuffle=True)` | 10.0 | 16% |
   | random order | 10.0 | 16% |

   False therefore: "Every chunk is a random sample of its batch" (`how-it-works.md`), "This is what keeps shuffled
   streams well mixed" (guide, Size), and the warnings that name only *separate* or *several* ingests (guide, `limitations.md`).
   The examples of the README and guide ingest `clips/<activity>/...` in just this way, without a reshuffle.
   Not a design problem (reshuffle is the supported fix); only the text has to say it.
2. **The guide's large-ingest example causes a complete rewrite.** `commit_every=100 GiB` with `expected_bytes=20 TiB`
   opens 256 shards and closes them at every commit, about 0.4 GiB each. The model: mean fill 23%, `optimize` rewrote
   100% of the data (3% without `expected_bytes`; 10% with a commit every 512 GiB).
3. **The CLI example creates columns that stay empty.** `ingest` sets no metadata (the text below says so), so `activity`
   and `video` are NULL for all 96 test clips, and `select --columns activity` saves NULLs.
4. `limitations.md` says filling is slower than raw files, tar and LMDB; the README and the measurements say also SQLite.
5. Docstring of `blobhoard.open`: `verify_reads` covers `get` and `copy_to`; `Item.read` checks as well.

## Gaps

6. API page: `get(ref)` and the other read methods do not say what `ref` may be. `Ref`, `Source`, `ColumnType` and
   `MetaValue` are exported but not on the page. `Digest.hex`, `Selection.snapshot`, `Store.store_id`, `VerifyReport.ok`,
   `ObjectReader.digest` and `.size` have no description. `Selection.save` refers to the private `_member_values`.
7. The guide uses "record" and "object" without explaining that `len(store)` counts keys and `len(selection)` contents.
8. `optimize` is in the first example but explained only under Maintenance. `--break-lock` is not mentioned.

## Order and repetition

9. The guide goes writing, ingest, reading, selections, streaming: the main use comes sixth of eight.
10. The site's front page is the README, so it has a "Documentation" section that links to the site itself.
11. Repeated: the 24 hours of `gc` (guide, limitations), `steps_per_epoch` (guide, limitations, API), one writer
    (guide, limitations). The limitations list opens with version compatibility, which matters least there.
12. Mixed words: "raw files" / "loose files", "filesystem" / "file system"; "2 GB" for shards of 2 GiB.
13. `benchmarks/README.md`: the unfinished cluster section, and two references to it in the introduction.

## Proposal

Order of work: (a) the errors 1-5, (b) the guide in the order store, reading, streaming, selections, writing and large
ingests, tuning, maintenance, command line, (c) how-it-works and limitations, (d) docstrings and API page,
(e) benchmarks: move the cluster section to `agent/notes/`. The README keeps its approved text; only its example
changes (finding 1). Add a test that runs the guide's shell block.

Decision for finding 2: cap the open shards by `commit_every / shard_size` in `Writer` (recommended), or only change
the example to `commit_every=500 << 30`, the value in the design.
