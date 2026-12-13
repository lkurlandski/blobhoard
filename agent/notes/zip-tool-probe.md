# ZIP tool probe (2026-12-13)

`zip-tool-probe.py` (run with Python 3.14) builds one-entry shards following draft FORMAT.md §5
(ZIP64 always, 0xD935 padding to 4096, saturated EOCD, JSON comment) and checks stock tools.
"ok" = extracted bytes hash to the entry name. Frame size 64 KiB in the probe so a ~290 KB
object has 5 frames.

| Case | py3.14.0/3.14.11 zipfile | unzip 6.00 -l | unzip 6.00 -p | 7-Zip 26.02 t / x | bsdtar 3.8.2 (libarchive, libzstd 1.5.7) |
|---|---|---|---|---|---|
| method 93, multi-frame + seek table | **Bad CRC-32** (stops after frame 1) | ok | refused | ok / ok | ok |
| method 93, multi-frame, no seek table | **Bad CRC-32** | ok | refused | ok / ok | ok |
| method 93, single frame + seek table | ok | ok | refused | ok / ok | ok |
| method 93, single frame, no table | ok | ok | refused | ok / ok | ok |
| method 0, raw object | ok | ok | ok | ok / ok | ok |
| method 0, holding zstd bytes | compressed bytes | ok | compressed bytes | "Everything is Ok" / compressed bytes | compressed bytes |

Findings:
- Our ZIP64-always + 0xD935 padding + saturated EOCD layout is accepted by all four tools.
- Skippable seek-table frame is handled by every zstd-aware reader.
- CPython `zipfile` (3.14.0 and 3.14.11) treats a method-93 member as a single zstd frame
  (`ZstdDecompressor` stops at the first frame end), so multi-frame members fail the CRC check.
  Single-frame members (objects <= frame size, 2 MiB default) work. Worth an upstream report.
- Info-ZIP unzip 6.00 lists everything, extracts no method-93 entries.
