"""
Two nodes on one store (R6): locking, publishing, visibility of commits, and readers that survive
`optimize` and `gc` on the other node.

    python agent/notes/m9-two-nodes.py <shared directory> [--b "<command prefix for node B>"]

Node A is this one. Without --b both workers run here, which only tests this script. The driver
talks to the workers through pipes, never through the file system, because polling a shared
directory could itself refresh what a node has cached. Clocks must agree to a few milliseconds
for the races.
"""

# ruff: noqa: PLR0915, S603 - a linear list of checks; it runs only its own command line

import argparse
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

import blobhoard

ROUNDS = 40
LEAD = 0.15  # seconds from sending a race to its start


################################################################################
# Worker: one per node, keeps its store, writer and stream between commands
################################################################################


class Worker:
    def __init__(self, path: str) -> None:
        self.path = path
        self.store = None
        self.w = None
        self.items = None
        self.seen: dict[str, str] = {}

    def host(self) -> str:
        return os.uname().nodename

    def clock(self) -> float:
        return time.time()

    def open(self) -> int:
        self.store = blobhoard.open(self.path)
        return self.store.snapshot

    def lock(self, at: float = 0, steal: bool = False) -> bool:
        self._wait(at)
        try:
            self.w = self.store.writer(
                on_conflict="replace", shard_size=1 << 20, break_stale_lock=steal
            )
        except blobhoard.LockedError:
            return False
        return True

    def put(self, values: dict[str, int]) -> None:
        for key, seed in values.items():
            self.w.put(content(seed), key=key)

    def commit(self, at: float = 0) -> int | None:
        self._wait(at)
        try:
            return self.w.commit()
        except blobhoard.ConcurrentCommitError:
            return None

    def close(self) -> None:
        self.w.close()
        self.w = None

    def maintain(self, strict: bool) -> list[int]:
        for i in range(0, 60, 2):
            self.w.delete(f"s{i}")
        number = self.w.optimize(reshuffle=True)
        report = self.w.gc(keep_snapshots=1, keep_for_seconds=0) if strict else self.w.gc()
        return [number, len(report.snapshots_removed), report.files_removed]

    def read(self, key: str, refresh: bool = True) -> list:
        if refresh:
            self.store.refresh()
        found = key in self.store
        data = self.store.get(key) if found else b""
        return [self.store.snapshot, hashlib.sha256(data).hexdigest() if found else None]

    def start_stream(self) -> int:
        self.seen = {}
        self.items = iter(self.store.stream(shuffle="chunks", seed=1, window=1))
        self._take(3)
        return len(self.seen)

    def finish_stream(self) -> list:
        try:
            self._take(1 << 60)
        except blobhoard.SnapshotExpiredError:
            return ["expired", len(self.seen)]
        return ["complete", self.seen]

    def read_all(self, keys: list[str]) -> list:
        try:
            return ["complete", {k: hashlib.sha256(self.store.get(k)).hexdigest() for k in keys}]
        except blobhoard.SnapshotExpiredError:
            return ["expired", 0]

    def verify(self) -> list[str]:
        self.store.refresh()
        return [str(p) for p in self.store.verify("full").problems]

    def _take(self, count: int) -> None:
        for _ in range(count):
            item = next(self.items, None)
            if item is None:
                return
            data = item.read()
            self.seen[item.digest.hex()] = hashlib.sha256(data).hexdigest()

    @staticmethod
    def _wait(at: float) -> None:
        if at and time.time() > at:
            raise RuntimeError("The race started before this worker was ready; raise LEAD.")
        while time.time() < at:
            pass


def content(seed: int) -> bytes:
    return hashlib.shake_128(str(seed).encode()).digest(20_000 + seed % 7 * 30_000)


def sha(seed: int) -> str:
    return hashlib.sha256(content(seed)).hexdigest()


def serve(path: str) -> None:
    worker = Worker(path)
    print(json.dumps({"value": "ready"}), flush=True)
    for line in sys.stdin:
        name, arguments = json.loads(line)
        try:
            answer = {"value": getattr(worker, name)(**arguments)}
        except Exception:  # noqa: BLE001 - reported to the driver, which stops
            answer = {"error": traceback.format_exc()}
        print(json.dumps(answer), flush=True)


################################################################################
# Driver
################################################################################


class Node:
    def __init__(self, prefix: list[str], path: Path) -> None:
        command = [*prefix, sys.executable, str(Path(__file__).resolve()), "--serve", str(path)]
        self._process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        )
        assert self.answer() == "ready"

    def send(self, name: str, **arguments: object) -> None:
        self._process.stdin.write(json.dumps([name, arguments]) + "\n")
        self._process.stdin.flush()

    def answer(self):
        line = self._process.stdout.readline()
        if not line:
            raise RuntimeError("A worker ended early.")
        answer = json.loads(line)
        if "error" in answer:
            raise RuntimeError(answer["error"])
        return answer["value"]

    def __call__(self, name: str, **arguments: object):
        self.send(name, **arguments)
        return self.answer()

    def stop(self) -> None:
        self._process.stdin.close()
        self._process.wait(timeout=60)


def both(a: Node, b: Node, name: str) -> list:
    at = time.time() + LEAD
    a.send(name, at=at)
    b.send(name, at=at)
    return [a.answer(), b.answer()]


def check(condition: bool, what: object) -> None:
    if not condition:
        raise AssertionError(what)


def run(a: Node, b: Node, path: Path, two: bool) -> None:
    offsets = []
    for _ in range(20):
        start = time.time()
        there = b("clock")
        offsets.append((time.time() - start, there - (start + time.time()) / 2))
    print(f"clock of B against A: {min(offsets)[1] * 1000:+.2f} ms (+-{min(offsets)[0] * 500:.2f})")
    a("open"), b("open")

    for x, y in ((a, b), (b, a)):
        check(x("lock"), "the first writer gets the lock")
        check(not y("lock"), "the second writer is refused")
        x("close")
        check(y("lock"), "the lock is free after close")
        y("close")
    print("lock held on one node refuses the other, and is free after close: ok", flush=True)

    wins = [0, 0]
    for _ in range(ROUNDS):
        got = both(a, b, "lock")
        check(sum(got) == 1, f"lock race: {got}")
        wins[got.index(True)] += 1
        (a, b)[got.index(True)]("close")
    print(
        f"{ROUNDS} races for the lock, one winner each: ok (A {wins[0]}, B {wins[1]})", flush=True
    )

    wins = [0, 0]
    for i in range(ROUNDS):
        first, second = (a, b) if i % 2 else (b, a)
        check(first("lock"), "lock")
        if not two:  # a running process on the same host keeps its lock
            (path / "LOCK").unlink()
        check(second("lock", steal=two), "break the lock of the other node")
        a("put", values={"raced": 2 * i}), b("put", values={"raced": 2 * i + 1})
        got = both(a, b, "commit")
        check(sum(n is not None for n in got) == 1, f"commit race: {got}")
        winner = 0 if got[0] is not None else 1
        wins[winner] += 1
        a("close"), b("close")  # the loser's writer is closed already; closing again is allowed
        for node in (a, b):
            check(node("read", key="raced") == [got[winner], sha(2 * i + winner)], "winner's data")
        check(not (path / "LOCK").exists(), "no lock left")
    print(
        f"{ROUNDS} commits of one number with a broken lock, one winner each: ok "
        f"(A {wins[0]}, B {wins[1]})",
        flush=True,
    )

    for i in range(ROUNDS):
        x, y = (a, b) if i % 2 else (b, a)
        key, seed = f"new{i}", 1000 + i
        check(y("read", key=key)[1] is None, "absent before")  # may cache that it is absent
        x("lock"), x("put", values={key: seed, "same": seed})
        number = x("commit")
        check(y("read", key=key) == [number, sha(seed)], "commit visible after refresh")
        check(y("read", key="same", refresh=False) == [number, sha(seed)], "replaced key")
        x("close")
    print(f"{ROUNDS} commits visible on the other node after refresh, data correct: ok", flush=True)

    for strict in (False, True):
        a("lock")
        a("put", values={f"s{i}": 5000 + i + 100 * strict for i in range(60)})
        a("commit"), a("close")
        before = b("read", key="s0")
        started = b("start_stream")
        a("lock")
        number, snapshots, files = a("maintain", strict=strict)
        a("close")
        state, seen = b("finish_stream")
        keys = [f"s{i}" for i in range(60)]
        state_keys, data = b("read_all", keys=keys)
        if not strict:
            check(state == "complete", "the stream survives optimize and the default gc")
            check(all(d == h for d, h in seen.items()), "stream data")
            check({sha(5000 + i) for i in range(60)} <= set(seen.values()), "stream complete")
            check(state_keys == "complete", "reads by key survive")
        if state_keys == "complete":
            check(data == {k: sha(5000 + i + 100 * strict) for i, k in enumerate(keys)}, "data")
        print(
            f"gc {'keeping nothing' if strict else 'with defaults'}: {snapshots} snapshots and "
            f"{files} files removed; on the other node the stream (begun: {started} objects) was "
            f"{state}, reads by key {state_keys}: ok",
            flush=True,
        )
        after = b("read", key="s1")
        check(
            after == [number, sha(5001 + 100 * strict)] and number > before[0], "refresh after gc"
        )
        check(b("read", key="s0")[1] is None, "deleted")

    for name, node in (("A", a), ("B", b)):
        check(node("verify") == [], f"verify on {name}")
    print("verify('full') on both nodes: no problems", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--b", default="", help="command prefix that runs a program on node B")
    parser.add_argument("--serve", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.serve:
        serve(str(args.directory))
        return
    directory = Path(tempfile.mkdtemp(prefix="two-nodes-", dir=args.directory))
    path = directory / "store"
    blobhoard.create(path)
    a, b = Node([], path), Node(shlex.split(args.b), path)
    two = a("host") != b("host")
    check(two or not args.b, "both workers run on the same node")
    print("two nodes" if two else "ONE node: this tests only the script", flush=True)
    run(a, b, path, two)
    a.stop(), b.stop()
    shutil.rmtree(directory)  # kept for inspection if a check failed
    print("all checks passed")


if __name__ == "__main__":
    main()
