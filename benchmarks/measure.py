"""
What a run records besides its own numbers: the machine, and the cost of a piece of work in time,
CPU, disk traffic and memory. Linux only.
"""

from __future__ import annotations

import contextlib
import ctypes
import itertools
import os
import platform
import resource
import sqlite3
import subprocess
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from pathlib import Path
from typing import Self

import lmdb

import metadata_cache

type Json = bool | int | float | str | list[Json] | dict[str, Json] | None

REPOSITORY = Path(__file__).resolve().parent.parent

#: Mount options of network file systems that name the site, the user or a key.
IDENTIFYING_OPTIONS = ("name", "secret", "fsid", "mds_namespace", "addr", "clientaddr", "mountaddr")

################################################################################
# The machine
################################################################################


def environment(target: Path) -> dict[str, Json]:
    """
    Commit, versions, hardware and file system of a run that stores its data under `target`.

    Host name, user name and paths are left out: results are meant to be shared.
    """
    lscpu = dict(line.split(":", 1) for line in _run("lscpu"))
    meminfo = Path("/proc/meminfo").read_text().split()
    device, fstype, options = _mount(target)
    packages: dict[str, Json] = {
        p: version(p) for p in ("blobhoard", "h5py", "lmdb", "numpy", "torch", "webdataset", "wids")
    }
    return {
        "commit": "".join(_run("git", "rev-parse", "HEAD")),
        "uncommitted_changes": bool(_run("git", "status", "--porcelain")),
        "python": platform.python_version(),
        "packages": packages,
        "lmdb_engine": ".".join(map(str, lmdb.version())),
        "sqlite": sqlite3.sqlite_version,
        "kernel": platform.release(),
        "cpu": lscpu["Model name"].strip(),  # /proc/cpuinfo does not name ARM processors
        "cpus": os.cpu_count(),
        "cpus_allowed": len(os.sched_getaffinity(0)),  # a batch job may get a part of a node
        "memory_gib": round(int(meminfo[1]) / 2**20),
        "memory_limit_bytes": memory_limit(),
        "file_system": fstype,
        "mount_options": ",".join(
            o for o in options.split(",") if o.split("=")[0] not in IDENTIFYING_OPTIONS
        ),
        "kernel_command_line": _read("/proc/cmdline", hide=("root", "resume")),
        "governor": _read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "cpu_mhz": [
            _read(f"/sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_{end}_freq")[:-3]
            for end in ("min", "max")
        ],
        "numa_nodes": len(list(Path("/sys/devices/system/node").glob("node[0-9]*"))),
        "iommu_groups": len(list(Path("/sys/kernel/iommu_groups").glob("*"))),
        "block_devices": _block_devices(target),
        "disks": [" ".join(d.split()) for d in _run("lsblk", "-sno", "TYPE,MODEL,SIZE", device)],
    }


def memory_limit() -> int | None:
    """
    The smallest limit of the control groups (version 2) this process is in, page cache included.
    """
    name = Path("/proc/self/cgroup").read_text().strip().rpartition("::")[2]
    group = Path("/sys/fs/cgroup", name.lstrip("/"))
    limits = []
    while group != Path("/sys/fs"):
        text = _read(str(group / "memory.max"))
        if text.isdigit():
            limits.append(int(text))
        group = group.parent
    return min(limits, default=None)


def _read(path: str, *, hide: tuple[str, ...] = ()) -> str:
    """
    A one-line system file, or "" if this machine does not have it.
    """
    try:
        words = Path(path).read_text().split()
    except OSError:
        return ""
    return " ".join(w for w in words if w.split("=")[0] not in hide)


def _block_devices(path: Path) -> list[Json]:
    """
    Read-ahead, scheduler and kind of every disk below the file system of `path`.
    """
    device = path.stat().st_dev
    pending = [Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}")]
    found: list[Json] = []
    while pending:
        current = pending.pop().resolve()
        below = list(current.glob("slaves/*"))
        pending += below
        if not (current / "queue").exists():
            current = current.parent  # a partition: its disk has the settings
        queue = current / "queue"
        if not below and queue.exists():
            names = ("rotational", "scheduler", "read_ahead_kb", "max_sectors_kb", "nr_requests")
            found.append({name: _read(str(queue / name)) for name in names})
    return found


def _run(*command: str) -> list[str]:
    done = subprocess.run(command, cwd=REPOSITORY, capture_output=True, text=True, check=False)
    return [line for line in done.stdout.splitlines() if line.strip()]


def _mount(path: Path) -> tuple[str, str, str]:
    """
    (device, type, options) of the file system that holds `path`.
    """
    best = ("", "", "", "")
    for line in Path("/proc/self/mounts").read_text().splitlines():
        device, point, fstype, options = line.split()[:4]
        if path.resolve().is_relative_to(point) and len(point) >= len(best[0]):
            best = (point, device, fstype, options)
    return best[1:]


################################################################################
# Caches and disk space
################################################################################


def files_of(path: Path) -> Iterator[Path]:
    if path.is_file():
        yield path
        return
    for directory, _, names in os.walk(path):
        for name in names:
            yield Path(directory, name)


def flush(path: Path) -> None:
    """
    Write everything the file system of `path` still holds in memory to disk (`syncfs`).

    Every ingest ends with this inside the timed part, whatever the system did by itself.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    fd = os.open(path, os.O_RDONLY)
    try:
        if libc.syncfs(fd) != 0:
            raise OSError(ctypes.get_errno(), "syncfs failed")
    finally:
        os.close(fd)


def drop_cache(path: Path, *, metadata: bool = True) -> bool:
    """
    Remove the files under `path` from the page cache (they must be flushed and not mapped).

    With `metadata`, directory entries and inodes are dropped too if the helper in metadata_cache.py
    is running, which the return value says. Otherwise they stay cached, which favors systems with
    many files.
    """

    def drop(files: tuple[Path, ...]) -> None:
        for file in files:
            fd = os.open(file, os.O_RDONLY)
            try:
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)

    with ThreadPoolExecutor(16) as pool:  # opening millions of files one by one takes minutes
        for _ in pool.map(drop, itertools.batched(files_of(path), 1000)):
            pass
    return metadata and metadata_cache.request()


def disk_usage(path: Path) -> dict[str, Json]:
    """
    Files, directories and allocated bytes under `path` (allocated, because files can be sparse).
    """
    files = allocated = 0
    directories = sum(len(subdirectories) for _, subdirectories, _ in os.walk(path))
    for file in files_of(path):
        files += 1
        allocated += file.stat().st_blocks * 512
    return {"files": files, "directories": directories, "allocated_bytes": allocated}


################################################################################
# The cost of a piece of work
################################################################################


class Cost:
    """
    Context manager that measures the work inside it, including finished child processes.

    Peak memory counts anonymous memory of this process and its descendants, sampled while the
    work runs. Resident memory would be misleading: pages of a memory-mapped database count as
    resident although they are the kernel's cache and can be dropped at any time.

    Attributes:
        seconds: Wall-clock time of the work, set on exit.
        result: The measurements, filled on exit.
    """

    SAMPLE_SECONDS = 0.05

    def __init__(self) -> None:
        self.seconds = 0.0
        self.result: dict[str, Json] = {}
        self._peak = 0
        self._done = threading.Event()
        self._sampler = threading.Thread(target=self._sample, daemon=True)

    def __enter__(self) -> Self:
        self._baseline = _anonymous_bytes()
        self._peak = self._baseline
        self._sampler.start()
        self._cpu = _cpu_seconds()
        self._io = disk_bytes()
        self._start = time.perf_counter()
        return self

    def __exit__(self, *exc: object) -> None:
        self.seconds = time.perf_counter() - self._start
        cpu, io = _cpu_seconds(), disk_bytes()
        self._done.set()
        self._sampler.join()
        self.result = {
            "seconds": self.seconds,
            "cpu_seconds": cpu - self._cpu,
            "disk_read_bytes": io[0] - self._io[0],
            "disk_write_bytes": io[1] - self._io[1],
            "peak_memory_bytes": self._peak - self._baseline,
        }

    def _sample(self) -> None:
        while not self._done.wait(self.SAMPLE_SECONDS):
            self._peak = max(self._peak, _anonymous_bytes())


def _cpu_seconds() -> float:
    usages = (resource.getrusage(w) for w in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN))
    return sum(u.ru_utime + u.ru_stime for u in usages)


def disk_bytes() -> tuple[int, int]:
    """
    Bytes this process and its finished children caused to be read from and written to disk.
    """
    fields = dict(line.split(": ") for line in Path("/proc/self/io").read_text().splitlines())
    return int(fields["read_bytes"]), int(fields["write_bytes"])


def running_cpu_seconds() -> float:
    """
    CPU time so far of this process and the descendants that are still running.
    """
    ticks = 0
    for pid in _process_tree():
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
            ticks += int(fields[11]) + int(fields[12])
    return ticks / os.sysconf("SC_CLK_TCK")


def _process_tree() -> Iterator[int]:
    pending = [os.getpid()]
    while pending:
        pid = pending.pop()
        yield pid
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            for task in Path(f"/proc/{pid}/task").iterdir():
                pending += map(int, (task / "children").read_text().split())


def _anonymous_bytes() -> int:
    total = 0
    for pid in _process_tree():
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            for line in Path(f"/proc/{pid}/status").read_text().splitlines():
                if line.startswith("RssAnon:"):
                    total += int(line.split()[1]) * 1024
    return total
