# Limitations

- Writing is slower than with raw files, tar archives, LMDB or SQLite.
- A store has one writer at a time. Every commit writes and syncs several files, so many tiny commits are
  slow.
- Deleting objects does not free space right away. That takes an `optimize`, and a `gc` at least 24 hours
  later.
- An open store does not see new data until `refresh()`.
- A job that reads the same snapshot for more than 24 hours after it was replaced can lose it to `gc`. Its
  reads then raise `SnapshotExpiredError`.
- Filters on columns without an index scan the whole catalog.
- A store that uses features of a newer version of `blobhoard` can be read by an older one, but not changed.

## Mistakes That Raise No Error

- Streaming data that was written in sorted order, such as one class after another, without
  `optimize(reshuffle=True)`. The batches will be skewed.
- Giving a `StreamDataset` a different `batch_size` than its loader, or using a loader with
  `drop_last=True` or `in_order=False`. Streaming works, but resuming starts at the wrong place.
- Using `len(loader)` with a `StreamDataset`. It can be a few steps short; use `steps_per_epoch()`.
- Breaking the lock of a writer that is still running on another machine. Only one of the two can commit,
  and the other loses its work.
- Reading damaged files. Reads do not check content by default. Run `verify("full")` after copying a store,
  or open it with `verify_reads=True`.
