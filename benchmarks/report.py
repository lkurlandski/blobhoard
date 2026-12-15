"""
Summarize results as Markdown tables: `python benchmarks/report.py results/*.jsonl`.

Each row is one case; numbers are the median over the repetitions, with the smallest and largest
value in brackets. Cold runs also show how much was read from disk relative to what was asked
for: well below 100% means the cache was not empty, far above it means read-ahead was wasted.
Streams also show their throughput without start-up and end ("steady"), if they ran long enough.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any

MiB = 1 << 20

type Line = dict[str, Any]

#: A shorter window says more about what was read ahead before it than about reading.
MIN_STEADY_SECONDS = 5


def _steady_rate(result: Line) -> float:
    """
    MiB/s while the middle half of the payload arrived: without the start-up, and without the end,
    when a system that reads ahead only hands out what it already holds. NaN if that was too
    short to say anything, or not recorded.
    """
    progress = result.get("progress_seconds")
    if not progress:
        return math.nan
    quarter = len(progress) // 4
    seconds = progress[3 * quarter - 1] - progress[quarter - 1]
    if seconds < MIN_STEADY_SECONDS:
        return math.nan
    return float(result["payload_bytes"] / 2 / seconds / MiB)


#: Columns of each suite: title, value from a result, number format.
COLUMNS: dict[str, list[tuple[str, Callable[[Line], float], str]]] = {
    "ingest": [
        ("MiB/s", lambda r: r["mib_per_second"], ".0f"),
        ("objects/s", lambda r: r["objects_per_second"], ".0f"),
        ("CPU s", lambda r: r["cpu_seconds"], ".1f"),
        ("peak MiB", lambda r: r["peak_memory_bytes"] / MiB, ".0f"),
        ("files", lambda r: r["files"], ".0f"),
        ("space/payload", lambda r: r["allocated_bytes"] / r["payload_bytes"], ".4f"),
    ],
    "random": [
        ("p50 ms", lambda r: r["latency_ms"]["p50"], ".3f"),
        ("p99 ms", lambda r: r["latency_ms"]["p99"], ".3f"),
        ("reads/s", lambda r: r["operations_per_second"], ".0f"),
        ("MiB/s", lambda r: r["mib_per_second"], ".0f"),
        ("disk/asked", lambda r: r["disk_read_bytes"] / r["requested_bytes"], ".2f"),
    ],
    "stream": [
        ("MiB/s", lambda r: r["mib_per_second"], ".0f"),
        ("steady MiB/s", _steady_rate, ".0f"),
        ("first item s", lambda r: r["first_item_seconds"], ".3f"),
        ("CPU s", lambda r: r["cpu_seconds"], ".1f"),
        ("peak MiB", lambda r: r["peak_memory_bytes"] / MiB, ".0f"),
        ("disk/asked", lambda r: r["disk_read_bytes"] / r["payload_bytes"], ".2f"),
    ],
    "startup": [
        ("ms", lambda r: r["seconds"] * 1000, ".2f"),
        ("of which first read ms", lambda r: r["first_read_seconds"] * 1000, ".2f"),
    ],
    "mixing": [
        ("median distance", lambda r: r["batch_distance"][1], ".3f"),
        ("p90 distance", lambda r: r["batch_distance"][2], ".3f"),
        ("median, random order", lambda r: r["ideal_batch_distance"][1], ".3f"),
    ],
    "parts": [
        (f"{part} MiB/s", lambda r, part=part: r["payload_bytes"] / r[part] / MiB, ".0f")
        for part in ("sha256", "crc32", "write")
    ],
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    args = parser.parse_args()
    lines: list[Line] = []
    for path in args.results:
        for text in path.read_text().splitlines():
            line = json.loads(text)
            if "environment" in line:
                machine = line["environment"]
                print(f"- {path.name}: " + ", ".join(f"{k} {v}" for k, v in machine.items()))
            else:
                lines.append(line)
    failed = [line for line in lines if "error" in line["result"]]
    for line in failed:
        print(f"- FAILED: {line['suite']} {line['system']} {line['parameters']}")
    for suite, columns in COLUMNS.items():
        for dataset in dict.fromkeys(line["dataset"] for line in lines):
            chosen = [
                line
                for line in lines
                if line["suite"] == suite and line["dataset"] == dataset and line not in failed
            ]
            if chosen:
                _print_table(suite, dataset, columns, chosen)


def _print_table(
    suite: str,
    dataset: str,
    columns: list[tuple[str, Callable[[Line], float], str]],
    lines: list[Line],
) -> None:
    groups: dict[tuple[str, str, str], list[Line]] = defaultdict(list)
    varied = _varied_settings(lines)
    for line in lines:
        shown = {k: v for k, v in line["parameters"].items() if k != "repetition"}
        settings = {k: v for k, v in line["settings"].items() if (line["system"], k) in varied}
        groups[_text(shown), line["system"], _text(settings)].append(line["result"])
    runs = sorted({len(g) for g in groups.values()})
    print(f"\n### {suite}: {dataset} x {lines[0]['scale']:g} ({runs} runs)\n")
    titles = ["case", "system", "settings", *(title for title, _, _ in columns)]
    print("| " + " | ".join(titles) + " |")
    print("|" + "---|" * len(titles))
    for (shown, system, settings), results in sorted(groups.items()):
        cells = [shown, system, settings]
        for _, value, form in columns:
            values = [value(r) for r in results]
            if any(math.isnan(v) for v in values):
                cells.append("-")
                continue
            cell = f"{statistics.median(values):{form}}"
            if len(values) > 1:
                cell += f" [{min(values):{form}}-{max(values):{form}}]"
            cells.append(cell)
        print("| " + " | ".join(cells) + " |")


def _varied_settings(lines: list[Line]) -> set[tuple[str, str]]:
    """
    (system, field) pairs that do not have the same value everywhere.
    """
    values: dict[tuple[str, str], set[str]] = defaultdict(set)
    for line in lines:
        for field, value in line["settings"].items():
            values[line["system"], field].add(str(value))
    return {key for key, seen in values.items() if len(seen) > 1}


def _text(values: Line) -> str:
    return " ".join(f"{k}={v}" for k, v in values.items())


if __name__ == "__main__":
    main()
