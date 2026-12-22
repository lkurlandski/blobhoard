# Review of the on-disk format before 0.1.0 (2026-12-22)

Step 1 of `agent/plans/status.md`. The user accepted all recommendations (F1 A, F2 A, F3 to F5) on 2026-12-22; done, see
#106 to #108. The text below describes the state before the changes.

## What was checked

- `docs/format.md` read against `_zip`, `_zstd`, `_shard`, `_index`, `_catalog`, `_snapshot`, `_view`, `_verify`,
  `_maintain`, `select` (files) and the commit path of `store`.
- A reader written from the document alone (no import of `blobhoard`), which also checks the document's rules. It
  read 26 snapshots of 4 stores and 7 saved selections and got the expected contents: alignments 1, 4096 and 32768,
  frames of 1000 bytes to 2 MiB, deletions, added columns, NULLs, up to 3 index and 3 catalog files with deleted
  keys, optimized snapshots. So the document is complete enough to read a store.
- What this version does to a store that a later 1.x version wrote to (files edited by hand).

## Findings

**F1. An older writer damages what a newer 1.x version wrote.** Section 3.1 has rules for readers only. The code checks
only the major version and then writes and collects garbage as usual. Reproduced:
- `gc` deleted a file in `index/` that a 1.1 manifest named in a new member;
- the next commit wrote a 1.0 manifest without that member;
- a catalog merge (part of a normal commit) dropped an extra table of a 1.1 catalog file;
- an index merge copied a row's unknown flag into a file marked 1.0.
It cannot be repaired later: the released 0.1.0 is the old version that does it.
- A (recommended): a newer minor version may be read but not written. A writer refuses (also `optimize`, `gc`, `repair`)
  if the descriptor or any manifest has a higher minor version than it knows. A manifest's version is at least that of
  every file it uses, so checking manifests is enough. Writers record the lowest version that describes the snapshot.
- B: feature lists in the manifest ("needed to read", "needed to write"), as ext4 has. More precise, more to specify.
- C: leave it; every addition that holds data is then a major version, which also locks out old readers.

**F2. Reserved fields of index files: the text contradicts itself, and the code takes the strict side.** Section 3.1 says to
ignore reserved fields and flag bits that are not understood, and also to refuse values other than the required 0. The code
refuses. So no minor version could ever use the 24 reserved header bytes, not even for something optional.
- A (recommended): readers ignore reserved header bytes (index and deletion list); they still refuse unknown row flags
  and methods, which change how data is read. A later version may add sections between shard table and trailer.
  Damage there is still found by the SHA-256 at the end.
- B: keep refusing, correct 3.1; extending an index file is then always a major version.

**F3. The version in catalog files is written but never read.** A catalog of major version 2 was read without an error, also
by `verify`. With F1 A the manifest covers it; `verify` should check it as well. Not checked at open: extra reads per file.

**F4. No test pins the format.** All tests write and read with the same code, so a change made to both sides goes unnoticed.
Proposal: a small synthetic store written by 0.1.0 in `tests/`, and the independent reader as a test.

**F5. Corrections of the text (the code is right):**
- 12: files may be deleted "only when no writer holds the lock", but `gc` holds the lock itself. Meant: only by the holder.
- 4.3: `n` is never said to be the newest number plus 1; syncing the directories of new files is missing.
- Creating a store is not described (snapshot 1 first, the descriptor last; there is always a snapshot).
- 2: `<seq>` has "6 digits"; from the millionth shard of a batch on, the code writes 7. At least 6.
- 10: missing: values have the column's type or are NULL, NaN is stored as NULL, text is UTF-8, no WAL mode.
- 11: the padding block has the ID of 5.3 but not its alignment value.
- Two docstrings call the CRC-32 that "of the stored bytes"; it is that of the original (`_shard.py:101`, `_zip.py:431`).

## Looked at, no change proposed

- Limits: 2^32 shards per index, 2^32 rows per chunk, 64 KiB paths, frames up to 1 GiB, everything else 64-bit.
- SHA-256 only: another hash would be a new major version. zstd dictionaries fit in later as a row flag.
- Manifests have no checksum. Paths, checksums and counts are checked against the files by `verify`; the rest
  (`message`, `created`) is informational, except that `gc` uses `created` for the retention time.

F1 to F5 change no byte that is written today: existing stores and the running cluster job are not affected.
