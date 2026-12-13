# Phase 1, review round 3 (2026-12-13)

## User feedback
- Change 1 (random layout, #24) and change 2 (names first, ZIP as container/backup index): approved.
- ZIP approved; asks whether ZIP could be optional.
- Index per-commit files approved; asks to support/recommend merging/balancing (#27).
- 0 vs 93: ~60% for 93; asked for one more round; "if still leaning 93, go with it".
- Alignment is user-controlled, 4096 default; size statistics don't matter unless other parts
  depend on them strongly.
- Metadata queries: unclear why we provide them (Q7 third point + Q2).
- Usage: static-ish, created once, read thousands of times (#26).

## Done this round
- Tool probe (`zip-tool-probe.md`): 7-Zip 26 and libarchive 3.8 extract method 93 including
  multi-frame; CPython zipfile only single-frame; Info-ZIP unzip none. Still 93 -> #12 accepted.

## Answered in the reply
- ZIP optional: recommend no for v1 (second container = second format forever; reader cost of
  ZIP is zero since hot path uses index offsets; write cost = headers ~0.3% + CRC-32). Revisit if
  benchmarks show ZIP overhead > ~2% of ingest time.
- Merging: automatic geometric merge at commit + `optimize` (single index + catalog) recommended
  after big ingests; CLI suggests it.
- Metadata: explained origin (kickoff brief: "selecting a subset by metadata" workflow) and
  offered three levels; awaiting user choice.
