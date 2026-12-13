"""Throwaway probe: build shards per the draft format and see what stock tools do with them."""

import hashlib
import os
import struct
import sys
import zlib
from pathlib import Path

from compression import zstd

FRAME = 64 * 1024
ALIGN = 4096


def seekable(data: bytes, with_table: bool = True) -> bytes:
    frames, entries = [], []
    for i in range(0, len(data), FRAME):
        chunk = data[i : i + FRAME]
        f = zstd.compress(chunk, level=3)
        frames.append(f)
        entries.append(struct.pack("<II", len(f), len(chunk)))
    out = b"".join(frames)
    if with_table:
        body = b"".join(entries) + struct.pack("<IBI", len(entries), 0, 0x8F92EAB1)
        out += struct.pack("<II", 0x184D2A5E, len(body)) + body
    return out


def build(path: str, objects: list[tuple[bytes, int, bytes]]) -> None:
    """objects: (original, method, stored bytes)."""
    buf = bytearray()
    cd = bytearray()
    for orig, method, stored in objects:
        name = hashlib.sha256(orig).hexdigest().encode()
        crc = zlib.crc32(orig) if method == 93 else zlib.crc32(stored)
        usize = len(orig) if method == 93 else len(stored)
        h = len(buf)
        p = (-(h + 120)) % ALIGN
        need = 63 if method == 93 else 45
        extra = struct.pack("<HHQQ", 1, 16, usize, len(stored))
        extra += struct.pack("<HHH", 0xD935, 2 + p, ALIGN) + b"\0" * p
        buf += struct.pack(
            "<IHHHHHIIIHH",
            0x04034B50,
            need,
            0,
            method,
            0,
            0x21,
            crc,
            0xFFFFFFFF,
            0xFFFFFFFF,
            64,
            len(extra),
        )
        buf += name + extra
        assert len(buf) % ALIGN == 0
        buf += stored
        cd += struct.pack(
            "<IHHHHHHIIIHHHHHII",
            0x02014B50,
            0x033F,
            need,
            0,
            method,
            0,
            0x21,
            crc,
            0xFFFFFFFF,
            0xFFFFFFFF,
            64,
            28,
            0,
            0,
            0,
            0x81A40000,
            0xFFFFFFFF,
        )
        cd += name + struct.pack("<HHQQQ", 1, 24, usize, len(stored), h)
    cd_off = len(buf)
    buf += cd
    z64 = len(buf)
    n = len(objects)
    buf += struct.pack("<IQHHIIQQQQ", 0x06064B50, 44, 0x033F, 45, 0, 0, n, n, len(cd), cd_off)
    buf += struct.pack("<IIQI", 0x07064B50, 0, z64, 1)
    comment = b'{"blobhoard_shard":[1,0],"alignment":4096}'
    buf += struct.pack(
        "<IHHHHIIH", 0x06054B50, 0, 0, 0xFFFF, 0xFFFF, 0xFFFFFFFF, 0xFFFFFFFF, len(comment)
    )
    buf += comment
    Path(path).write_bytes(buf)


def main() -> None:
    out = sys.argv[1]
    rnd = os.urandom(10_000)
    text = b"".join(b"line %07d of some text payload\n" % i for i in range(9000))  # ~290 KB
    small = b"".join(b"short %05d\n" % i for i in range(3000))  # ~36 KB, one frame
    Path(out).mkdir(parents=True, exist_ok=True)
    cases = {
        "m93_multi_table": [(text, 93, seekable(text))],
        "m93_multi_notable": [(text, 93, seekable(text, with_table=False))],
        "m93_single_table": [(small, 93, seekable(small))],
        "m93_single_notable": [(small, 93, seekable(small, with_table=False))],
        "m0_raw": [(rnd, 0, rnd)],
        "m0_precompressed": [(text, 0, seekable(text))],
    }
    for name, objs in cases.items():
        build(f"{out}/{name}.zip", objs)
        print(name, hashlib.sha256(objs[0][0]).hexdigest())


main()
