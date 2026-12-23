# Changelog

## Unreleased

- `Store.get_many` reads many objects, or the same range of each, faster than one `get` or `read` after another.
  `MapDataset` reads the batches of a `DataLoader` the same way.

## 0.1.0 (2026-12-22)

First release.
