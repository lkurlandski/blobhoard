"""
Records what everything except the benchmark does to the machine while the benchmark runs.

    sudo python3 -I agent/notes/m7-load-monitor.py <log file> [seconds between samples, default 2]

Start it in a terminal of its own and stop it with Ctrl-C. It also works without sudo, but then the
disk traffic of other users is unknown: only root may read another user's /proc/<pid>/io.

Each sample is one JSON line:

    time        seconds since the epoch, at the end of the sample
    seconds     length of the sample
    case        what the benchmark was measuring (the argument of `run.py --case`), or null. This is
                how samples are matched to results, which carry no times.
    groups      per user; "benchmark" for run.py and m7-warmup.py with all their descendants; and
                "kernel" for kernel threads, which mostly write back files, also the benchmark's.
                CPUs in use, MiB/s read from disk and written (to memory first; the kernel writes
                it back later), memory in GiB (shared pages count for every process). Disk numbers
                cover the processes that may be looked at, and are null if there are none.
    busy_cpus   CPUs in use on the whole machine. Processes that start and end within one sample are
                only counted here.
    disks       per physical disk: MiB/s read and written, the benchmark's share included
    top         the busiest processes of the users: user, program name, CPUs, disk MiB/s

Only program names are recorded, never the arguments of other users' processes. The log names
other users: keep it out of the repository.
"""

import contextlib
import json
import os
import pwd
import sys
import time
from pathlib import Path

TICKS = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")
MIB = 1 << 20
ROOTS = ("run.py", "m7-warmup.py")
"""Scripts whose processes, and everything they start, are the benchmark."""
BUSY_CPUS = 1.0
BUSY_DISK = 50.0
"""From here on a sample is marked in the terminal. The log has every sample, marked or not."""
PRINT_EVERY = 60.0


class Process:
    """
    One process and its totals at a sample.
    """

    def __init__(self, pid: int) -> None:
        directory = f"/proc/{pid}"
        text = Path(directory, "stat").read_text()
        # The name is in parentheses and may contain spaces and parentheses itself.
        self.name = text[text.index("(") + 1 : text.rindex(")")]
        fields = text[text.rindex(")") + 2 :].split()
        self.pid = pid
        self.parent = int(fields[1])
        self.cpu = (int(fields[11]) + int(fields[12])) / TICKS
        self.memory = int(fields[21]) * PAGE
        self.id = (pid, int(fields[19]))  # with the start time, because numbers are used again
        self.user = Path(directory).stat().st_uid
        self.kernel = 2 in (pid, self.parent)  # kthreadd and its children
        self.arguments = Path(directory, "cmdline").read_bytes().decode(errors="replace")
        self.disk: tuple[int, int] | None = None
        with contextlib.suppress(PermissionError):
            lines = Path(directory, "io").read_text().splitlines()
            values = {k: int(v) for k, v in (line.split(": ") for line in lines)}
            self.disk = (values["read_bytes"], values["write_bytes"])


def processes() -> dict[tuple[int, int], Process]:
    found = {}
    for directory in Path("/proc").iterdir():
        if directory.name.isdigit():
            # A process may end while it is being looked at.
            with contextlib.suppress(FileNotFoundError, ProcessLookupError):
                process = Process(int(directory.name))
                found[process.id] = process
    return found


def benchmark(current: dict[tuple[int, int], Process]) -> tuple[set[int], object]:
    """
    The process numbers that belong to the benchmark, and the case it is measuring.
    """
    children: dict[int, list[Process]] = {}
    for process in current.values():
        children.setdefault(process.parent, []).append(process)
    members: set[int] = set()
    case = None
    waiting = []
    for process in current.values():
        arguments = process.arguments.split("\0")
        python = Path(arguments[0]).name.startswith("python")
        if python and any(Path(a).name in ROOTS for a in arguments[1:3]):
            waiting.append(process)
            if "--case" in arguments[:-1]:
                with contextlib.suppress(ValueError):
                    case = json.loads(arguments[arguments.index("--case") + 1])
    while waiting:
        process = waiting.pop()
        if process.pid not in members:
            members.add(process.pid)
            waiting += children.get(process.pid, [])
    return members, case


def busy_seconds() -> float:
    with Path("/proc/stat").open() as f:
        user, nice, system, _, _, irq, softirq, *_ = map(int, f.readline().split()[1:])
    return (user + nice + system + irq + softirq) / TICKS


def disk_bytes() -> dict[str, tuple[int, int]]:
    """
    Bytes read and written so far by each physical disk.
    """
    result = {}
    for line in Path("/proc/diskstats").read_text().splitlines():
        fields = line.split()
        if Path("/sys/block", fields[2], "device").exists():
            result[fields[2]] = (int(fields[5]) * 512, int(fields[9]) * 512)
    return result


def user_name(uid: int, names: dict[int, str]) -> str:
    if uid not in names:
        try:
            names[uid] = pwd.getpwuid(uid).pw_name
        except KeyError:
            names[uid] = str(uid)
    return names[uid]


def inherited(
    before: dict[tuple[int, int], Process], after: dict[tuple[int, int], Process]
) -> dict[tuple[int, int], tuple[int, int]]:
    """
    Disk traffic that earlier samples already counted and that has now moved to another process.

    When a process ends, Linux adds its totals to those of the parent that waits for it. Without
    this, a shell would seem to repeat in one moment all that its command read in an hour.
    """
    by_pid = {process.pid: process for process in before.values()}
    result: dict[tuple[int, int], tuple[int, int]] = {}
    for key, process in before.items():
        if key in after or process.disk is None:
            continue
        heir = by_pid.get(process.parent)
        while heir is not None and heir.id not in after:
            heir = by_pid.get(heir.parent)
        if heir is not None:
            read, written = result.get(heir.id, (0, 0))
            result[heir.id] = (read + process.disk[0], written + process.disk[1])
    return result


def compare(
    before: dict[tuple[int, int], Process],
    after: dict[tuple[int, int], Process],
    seconds: float,
    names: dict[int, str],
) -> dict[str, object]:
    """
    The part of a sample that is about processes.
    """
    members, case = benchmark(after)
    moved = inherited(before, after)
    groups: dict[str, dict[str, float | None]] = {}
    top = []
    for process in after.values():
        old = before.get(process.id)
        cpus = (process.cpu - (old.cpu if old else 0.0)) / seconds
        traffic: list[float | None] = [None, None]
        if process.disk is not None:
            start = old.disk if old and old.disk else (0, 0)
            known = moved.get(process.id, (0, 0))
            traffic = [
                max(0, b - a - k) / seconds / MIB
                for a, b, k in zip(start, process.disk, known, strict=True)
            ]
        mine = process.pid in members
        user = "kernel" if process.kernel else user_name(process.user, names)
        group = groups.setdefault(
            "benchmark" if mine else user,
            {"cpus": 0.0, "read": None, "written": None, "memory": 0.0},
        )
        group["cpus"] += cpus
        group["memory"] += process.memory / (1 << 30)
        for field, value in zip(("read", "written"), traffic, strict=True):
            if value is not None:
                group[field] = (group[field] or 0.0) + value
        load = sum(v or 0.0 for v in traffic)
        if not mine and not process.kernel and (cpus >= 0.1 or load >= 1):
            top.append((user, process.name, round(cpus, 2), round(load, 1)))
    top.sort(key=lambda row: row[2] + row[3] / BUSY_DISK, reverse=True)
    rounded = {
        name: {k: None if v is None else round(v, 2) for k, v in group.items()}
        for name, group in groups.items()
        if group["cpus"] >= 0.005 or group["read"] or group["written"] or group["memory"] >= 1
    }
    return {"case": case, "groups": rounded, "top": top[:8]}


def describe(sample: dict) -> str:
    """
    One line for the terminal.
    """
    others = {k: g for k, g in sample["groups"].items() if k not in ("benchmark", "kernel")}
    cpus = sum(g["cpus"] for g in others.values())
    disk = sum((g["read"] or 0) + (g["written"] or 0) for g in others.values())
    case = sample["case"]
    what = f"{case['suite']} {case['dataset']} {case['system']}" if case else "-"
    parts = [f"{u}:{n} {c:g} CPUs {d:g} MiB/s" for u, n, c, d in sample["top"][:3]]
    mark = "BUSY" if cpus >= BUSY_CPUS or disk >= BUSY_DISK else "    "
    clock = time.strftime("%H:%M:%S", time.localtime(sample["time"]))
    return f"{clock} {mark} others {cpus:5.2f} CPUs {disk:6.1f} MiB/s | {what} | {'; '.join(parts)}"


def main() -> None:
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    path = Path(sys.argv[1])
    interval = float(sys.argv[2]) if len(sys.argv) == 3 else 2.0
    names: dict[int, str] = {}
    # Only for its owner, because it names other users.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    if os.geteuid() == 0 and "SUDO_UID" in os.environ:
        os.fchown(fd, int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"]))
    elif os.geteuid() != 0:
        print("Not root: the disk traffic of other users is recorded as unknown.")
    print(f"Writing to {path}. Stop with Ctrl-C.", flush=True)
    with os.fdopen(fd, "a", buffering=1) as log, contextlib.suppress(KeyboardInterrupt):
        before, busy, disks, then = processes(), busy_seconds(), disk_bytes(), time.monotonic()
        printed = 0.0
        while True:
            time.sleep(interval)
            after, now_busy, now_disks = processes(), busy_seconds(), disk_bytes()
            now = time.monotonic()
            seconds = now - then
            sample = {
                "time": round(time.time(), 2),
                "seconds": round(seconds, 3),
                **compare(before, after, seconds, names),
                "busy_cpus": round((now_busy - busy) / seconds, 2),
                "disks": {
                    name: [
                        round((b - a) / seconds / MIB, 1)
                        for a, b in zip(disks[name], new, strict=True)
                    ]
                    for name, new in now_disks.items()
                    if name in disks
                },
            }
            log.write(json.dumps(sample) + "\n")
            line = describe(sample)
            if "BUSY" in line[:14] or now - printed >= PRINT_EVERY:
                print(line, flush=True)
                printed = now
            before, busy, disks, then = after, now_busy, now_disks, now
    print("Stopped.")


if __name__ == "__main__":
    main()
