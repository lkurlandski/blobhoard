# Changelog

## 0.3.0 (2027-01-02)

- Streaming a small part of a store's small objects is faster, above all on network file systems: the reads between
  which much is skipped no longer wait for one another.
- `Store.get_many` and `MapDataset` read ahead with threads, `prefetch_threads=4` by default. On Lustre, which ignores
  hints to read ahead, one process reads about 3 times as fast. What is read ahead, about `prefetch_bytes`, is now held
  in the memory of the process. Batches of objects that are in memory already take about 1 ms longer.

## 0.2.1 (2026-12-29)

- Fixed: with Python 3.13 and later, a store that was not closed could cause a `ResourceWarning` about an unclosed
  database.
- Fixed: reading from a snapshot at the moment its files were garbage-collected could raise SQLite's `OperationalError`
  instead of `SnapshotExpiredError`.

## 0.2.0 (2026-12-23)

- `Store.get_many` reads many objects, or the same range of each, faster than one `get` or `read` after another.
  `MapDataset` reads the batches of a `DataLoader` the same way.
- A stream can be resumed with another number of processes or workers or another batch size, in the middle of an epoch.
  The objects that are left are shuffled again and dealt to the new setup. States saved by 0.1.0 still load, with the
  number of processes and workers they were saved with.
- Fixed: a state loaded with another batch size than it was saved with could repeat some objects and skip others without
  an error.

## 0.1.0 (2026-12-22)

First release.
