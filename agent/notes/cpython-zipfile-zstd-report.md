# Draft upstream report: `zipfile` reads only the first frame of multi-frame zstd members

Status: draft for the user to review and file (dev-only). Not filed. Reproduced with Python
3.14.11 on 2026-12-13 against a shard written by `_shard.ShardWriter`.

---

**Title:** zipfile: ZIP_ZSTANDARD members made of several zstd frames fail with "Bad CRC-32"

**Body:**

`zipfile` (3.14) decompresses a method-93 (Zstandard) member with a single
`ZstdDecompressor`, which stops at the end of the first frame. A member whose data is
several concatenated zstd frames, which RFC 8878 section 3.1 says is a valid zstd stream and
which `zstd -d`, libarchive and 7-Zip all decode, therefore comes out truncated and fails the
CRC check:

```python
# fmt: off
import io, zipfile, zlib, struct
from compression import zstd

data = b"x" * 100_000
frames = zstd.compress(data[:50_000]) + zstd.compress(data[50_000:])
name = b"member"
crc = zlib.crc32(data)
local = struct.pack("<IHHHHHIIIHH", 0x04034B50, 63, 0, 93, 0, 0x21, crc,
                    len(frames), len(data), len(name), 0) + name
cd = struct.pack("<IHHHHHHIIIHHHHHII", 0x02014B50, 0x033F, 63, 0, 93, 0, 0x21, crc,
                 len(frames), len(data), len(name), 0, 0, 0, 0, 0x81A40000, 0) + name
body = local + frames
end = struct.pack("<IHHHHIIH", 0x06054B50, 0, 0, 1, 1, len(cd), len(body), 0)
z = zipfile.ZipFile(io.BytesIO(body + cd + end))
z.read("member")  # zipfile.BadZipFile: Bad CRC-32 for file 'member'
# fmt: on
```

Multi-frame members are what seekable zstd writers (the Zstandard project's
`contrib/seekable_format`) and multi-threaded zstd produce, and other ZIP readers accept them.

**Suggested fix:** in `zipfile._ZstdDecompressor` (or wherever the decompressor is created),
when a frame ends (`decompressor.eof`) and input remains, start a new `ZstdDecompressor` on
`unused_data`, as `compression.zstd.decompress()` and `ZstdFile` already do for multi-frame
input.

---

Before filing: check the CPython issue tracker for an existing report, run the snippet on the
newest 3.14 and 3.15 builds, remove the `# fmt` lines (they only keep this repo's formatter
off the snippet), and confirm the internal class name in `Lib/zipfile/__init__.py`.
