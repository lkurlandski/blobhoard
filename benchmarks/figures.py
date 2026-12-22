"""
Draw the figures of the documentation:
`python benchmarks/figures.py --out docs/figures results/*.jsonl`.

Every bar is the median over the repetitions, in MiB/s. The tables of `report.py` have the ranges.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
from matplotlib.axes import Axes

from data import DATASETS
from results import Line
from results import group
from results import load
from results import name_of
from results import spread
from results import too_short

SIZES = dict(zip(DATASETS, ("32 KiB", "256 KiB", "2 MiB", "16 MiB", "128 MiB"), strict=True))
#: The systems in the figures, by the names used there.
LABELS = {
    "blobhoard": "blobhoard",
    "files": "Raw files",
    "webdataset": "WebDataset (tar)",
    "lmdb": "LMDB",
    "sqlite": "SQLite",
}
OUTSIDE: dict[str, Any] = {"frameon": False, "loc": "upper left", "bbox_to_anchor": (1, 1)}
SIZES = dict(zip(DATASETS, ("32 KiB", "256 KiB", "2 MiB", "16 MiB", "128 MiB"), strict=True))


def _speed(result: Line) -> float:
    return float(result["mib_per_second"])


def _random_speed(result: Line) -> float:
    # The wall time misses the first moments if the readers start before the clock does, which
    # shows when all reads together take a few milliseconds.
    readers_ms = sum(result["latencies_ms"]) / result["readers"]
    seconds = max(result["operations"] / result["operations_per_second"], readers_ms / 1000)
    return float(result["requested_bytes"] / 2**20 / seconds)


def _bars(ax: Axes, title: str, speeds: dict[str, float], *, wide: bool) -> None:
    """
    One horizontal bar per system, with its value; `blobhoard` stands out. Wide panels have room
    for a line with the unit.
    """
    values = [speeds.get(name, 0.0) for name in LABELS]
    colors = ["#0072B2" if name == "blobhoard" else "#B8BEC6" for name in LABELS]
    bars = ax.barh(list(LABELS.values()), values, color=colors, height=0.68)
    texts = [f"{x:,.0f}" if x >= 10 else f"{x:.1f}" for x in values]
    ax.bar_label(bars, texts, padding=4, fontsize=12, color="#333333")
    font = {"fontsize": 14 if wide else 13, "fontweight": "bold", "color": "#222222"}
    ax.set_title(title, loc="left", fontdict=font, pad=24 if wide else 6)
    if wide:
        unit = "MiB/s, higher is better"
        ax.text(0, 1.04, unit, transform=ax.transAxes, fontsize=11, color="#666666")
    ax.set_xlim(0, max(values) * (1.12 if wide else 1.3))
    ax.set_xticks([])
    ax.tick_params(axis="y", length=0, labelsize=12, labelcolor="#333333")
    ax.spines[:].set_visible(False)


def _figure(path: Path, panels: list[tuple[str, dict[str, float]]], columns: int) -> None:
    """
    Panels side by side, each with its own scale.
    """
    rows = -(-len(panels) // columns)
    figure, axes = plt.subplots(
        rows,
        columns,
        figsize=(10, (2.9 if columns == 2 else 2.5) * rows),
        sharey=True,
        squeeze=False,
    )
    for ax, (title, speeds) in zip(axes.flat, panels, strict=True):
        _bars(ax, title, speeds, wide=columns == 2)
    axes[0, 0].invert_yaxis()  # shared
    figure.tight_layout(w_pad=1.5, h_pad=2)
    figure.savefig(path, bbox_inches="tight")
    plt.close(figure)
    # Matplotlib leaves spaces at the ends of lines.
    path.write_text("\n".join(x.rstrip() for x in path.read_text().splitlines()) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    _, lines = load(args.results)
    lines = [line for line in lines if not (too_short(line) or "error" in line["result"])]
    args.out.mkdir(parents=True, exist_ok=True)

    def medians(suite: str, dataset: str, **parameters: Any) -> dict[str, float]:
        chosen = [line for line in lines if line["dataset"] == dataset]
        groups = group(chosen, suite, lambda line: (name_of(line),), **parameters)
        speeds: dict[str, float] = {}
        for (name,), found in groups.items():
            results = [{**line["result"], **line["parameters"]} for line in found]
            speed = _random_speed if suite == "random" else _speed
            speeds[str(name)] = spread([speed(result) for result in results])[0]
        return speeds

    def stream(dataset: str, workers: int) -> dict[str, float]:
        return medians("stream", dataset, order="shuffled", workers=workers)

    def random(dataset: str, cache: str, readers: int) -> dict[str, float]:
        return medians("random", dataset, what="whole", cache=cache, readers=readers)

    front = [
        ("Shuffled streaming", stream("2m", 8)),
        ("Random access", random("2m", "cold", 1)),
    ]
    _figure(args.out / "performance.svg", front, 2)
    sizes = [(size, stream(dataset, 8)) for dataset, size in SIZES.items()]
    _figure(args.out / "streaming.svg", sizes, 5)
    workers = [(f"{n} workers", stream("2m", n)) for n in (0, 8, 16, 32)]
    _figure(args.out / "streaming-workers.svg", workers, 4)
    for name, cache, readers in (
        ("random", "cold", 1),
        ("random-parallel", "cold", 8),
        ("random-cached", "warm", 1),
    ):
        panels = [(size, random(dataset, cache, readers)) for dataset, size in SIZES.items()]
        _figure(args.out / f"{name}.svg", panels, 5)
    writing = [
        (SIZES[dataset], medians("ingest", dataset, workers=1)) for dataset in ("256k", "2m")
    ]
    _figure(args.out / "writing.svg", writing, 2)


if __name__ == "__main__":
    main()
