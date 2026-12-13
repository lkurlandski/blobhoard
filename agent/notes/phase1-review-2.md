# Phase 1, review round 2 (2026-12-13)

## User feedback
- Change 1: approves most; asks whether the sequential reader hops between shards (part of one,
  part of another) rather than draining one shard at a time.
- Change 2: wants name-based access (not forced to use hashes); thought ZIP removes the need for
  sidecars; leans to a single index but open.
- Q1: understands 93 = tools decompress on extract, objects still compressed individually; asks
  for strengths/weaknesses of 0 vs 93 behind the recommendation.
- Q2: default 4096 (accepted, #14). Q8: chunked shuffle with random layout (accepted, #19).
  Q9: NumPy required (accepted, #21).
- Q7: target 10^9 objects / 100 TB, room to grow (accepted, #25).

## Answers given (summary; full text in the conversation reply)
- Reader: yes, hops between shards in 64 MiB chunks; costs ~one seek per chunk (~3% on HDD,
  ~0 on flash); reshuffles across epochs; better load balance; chunk = shard size gives
  drain-whole-shard behaviour.
- Names are the primary interface. Path: name -> catalog -> content hash -> index -> location.
  The hash hop gives dedup and lets compaction/reshuffle move objects without rewriting the
  catalog. ZIP's central directory indexes one shard; it cannot say which of ~50,000 shards holds
  a name. ZIP's role: container, debug access, rebuild source, codec label.
- At 10^9, a single index (64 GB) rewritten per commit is untenable: per-commit files with
  geometric merging (~log N files) for both index and catalog.
- Q1 trade-off table; recommendation 93 stands, called a close call; key weakness: stock Info-ZIP
  `unzip` 6.0 and Python < 3.14 `zipfile` cannot extract method 93 entries.
- Q7: 100 TB / 10^9 = 100 KB average (low end of "large": 4096 alignment ~2%). Workers must not
  load whole structures; "select once, stream many" (materialized selections). SQLite scans of an
  unindexed column at 10^9 take minutes; options SQLite+indexes+materialized selections (rec.) or
  Parquet/DuckDB extra.

## Open questions after round 2
- Size distribution at 10^9 (median? share below 64 KB?).
- Metadata query patterns (columns, selectivity, frequency).
- Commit pattern (frequent small batches vs occasional large ones).
- Q1 final call; confirm #24.
