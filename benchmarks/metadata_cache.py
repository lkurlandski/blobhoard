"""
Empties the cache of file metadata between cold measurements, which needs root.

A process can drop its own files from the page cache, but not directory entries and inodes. While
those stay in memory, opening a file costs no disk access, which favors systems with many files.

Start this once, in a terminal of its own, and stop it with Ctrl-C:

    sudo python3 -I benchmarks/metadata_cache.py serve /scratch

It waits on a socket that only the user who called sudo can open. Each connection makes it do two
fixed things, whatever is sent: drop unused directory entries and inodes, and drop the cached
metadata blocks of the file system given on the command line. Cached file contents are left alone,
because emptying the whole page cache would slow down everyone else on the machine.

The benchmarks use it when it is running. To see whether it works (no root needed):

    python benchmarks/metadata_cache.py check <a directory on that file system>
"""

from __future__ import annotations

import fcntl
import os
import socket
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

SOCKET = Path("/run/blobhoard-benchmarks.sock")
BLKFLSBUF = 0x1261  # <linux/fs.h>: write back and drop a block device's own cached blocks
CHECK_FILES = 5000

################################################################################
# As root
################################################################################


def drop_metadata(path: Path) -> None:
    """
    Drop cached directory entries and inodes, then the metadata blocks they were read from.
    """
    Path("/proc/sys/vm/drop_caches").write_text("2\n")
    device = path.stat().st_dev
    fd = os.open(f"/dev/block/{os.major(device)}:{os.minor(device)}", os.O_RDONLY)
    try:
        fcntl.ioctl(fd, BLKFLSBUF)
    finally:
        os.close(fd)


def serve(address: Path, owner: int, drop: Callable[[], None]) -> None:
    """
    Call `drop` for every connection to `address`, then answer "ok". Only `owner` can connect.
    """
    address.unlink(missing_ok=True)
    with socket.socket(socket.AF_UNIX) as server:
        previous = os.umask(0o177)
        try:
            server.bind(str(address))
        finally:
            os.umask(previous)
        os.chown(address, owner, -1)
        server.listen()
        try:
            while True:
                connection, _ = server.accept()
                with connection:
                    drop()
                    try:
                        connection.sendall(b"ok")
                    except OSError:
                        print("A client left before it was answered.", flush=True)
        finally:
            address.unlink(missing_ok=True)


################################################################################
# As a user
################################################################################


def request(address: Path = SOCKET) -> bool:
    """
    Have the metadata cache emptied. Returns False if the helper is not running.
    """
    with socket.socket(socket.AF_UNIX) as client:
        try:
            client.connect(str(address))
        except (FileNotFoundError, ConnectionRefusedError):
            return False
        if client.recv(2) != b"ok":
            raise RuntimeError("The metadata cache helper failed; see its terminal.")
    return True


def check(directory: Path) -> bool:
    """
    Print how much has to be read from disk to look up new files, before and after a request.
    """

    def lookup_bytes(files: list[Path]) -> int:
        before = _bytes_read()
        for file in files:
            file.stat()
        return _bytes_read() - before

    with tempfile.TemporaryDirectory(dir=directory) as name:
        files = [Path(name, f"{i // 100:03d}", f"{i:06d}") for i in range(CHECK_FILES)]
        for file in files:
            file.parent.mkdir(exist_ok=True)
            file.touch()
        os.sync()
        cached = lookup_bytes(files)
        if not request():
            print(f"The helper is not running (no {SOCKET}).")
            return False
        dropped = lookup_bytes(files)
    print(f"Read from disk to look up {CHECK_FILES} files: {cached} bytes cached, {dropped} after.")
    print("It works." if dropped > cached else "It does NOT work: the metadata stayed cached.")
    return dropped > cached


def _bytes_read() -> int:
    for line in Path("/proc/self/io").read_text().splitlines():
        if line.startswith("read_bytes:"):
            return int(line.split()[1])
    raise RuntimeError("/proc/self/io has no read_bytes.")


def main() -> int:
    match sys.argv[1:]:
        case ["check", directory]:
            return 0 if check(Path(directory)) else 1
        case ["serve", directory]:
            user = os.environ.get("SUDO_UID")
            if os.geteuid() != 0 or user is None:
                print("Start this with sudo, from your own account.")
                return 1
            path = Path(directory).resolve(strict=True)
            print(f"Ready to drop cached metadata of {path}. Stop with Ctrl-C.", flush=True)
            try:
                serve(SOCKET, int(user), lambda: drop_metadata(path))
            except KeyboardInterrupt:
                print("Stopped.")
            return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main())
