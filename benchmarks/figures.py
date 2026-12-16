"""
Draw the figures: `python benchmarks/figures.py --out <directory> results/*.jsonl`.

Lines connect medians over the repetitions; the bars span all of them. Random reads show the mean
time per read, because a median hides systems that pay a lot when they first open a file.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.axes import Axes

from data import DATASETS
from results import Line
from results import group
from results import load
from results import name_of
from results import rank
from results import spread
from results import too_short

#: Colour (safe for colour-blind readers), marker and line of each system.
STYLES = {
    "blobhoard": ("#0072B2", "o", "-"),
    "blobhoard exact": ("#0072B2", "o", ":"),
    "files": ("#E69F00", "s", "-"),
    "webdataset": ("#009E73", "^", "-"),
    "lmdb": ("#CC79A7", "D", "-"),
    "sqlite": ("#56B4E9", "v", "-"),
}
OUTSIDE: dict[str, Any] = {"frameon": False, "loc": "upper left", "bbox_to_anchor": (1, 1)}
SIZES = dict(zip(DATASETS, ("32 KiB", "256 KiB", "2 MiB", "16 MiB", "128 MiB"), strict=True))


def curves(
    ax: Axes,
    lines: list[Line],
    suite: str,
    x: Callable[[Line], float],
    y: Callable[[Line], float],
    **parameters: Any,
) -> None:
    """
    One curve per system: the median of `y` against `x`.
    """
    series: dict[str, dict[float, list[float]]] = defaultdict(dict)
    for (name, where), chosen in group(
        lines, suite, lambda line: (name_of(line), x(line)), **parameters
    ).items():
        series[name][where] = [y(line["result"]) for line in chosen]
    for name in sorted(series, key=rank):
        points = sorted(series[name].items())
        middle = np.array([spread(values) for _, values in points])
        color, marker, style = STYLES.get(name, ("gray", "x", "-"))
        ax.errorbar(
            [where for where, _ in points],
            middle[:, 0],
            yerr=[middle[:, 0] - middle[:, 1], middle[:, 2] - middle[:, 0]],
            color=color,
            marker=marker,
            linestyle=style,
            markersize=5,
            capsize=2,
            label=name,
        )
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.3)


def _by_size(ax: Axes) -> None:
    ax.set_xscale("log", base=2)
    ax.set_xticks(list(DATASETS.values()), list(SIZES.values()))
    ax.minorticks_off()
    ax.set_xlabel("Median object size")


def _size(line: Line) -> float:
    return DATASETS[line["dataset"]]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    _, lines = load(args.results)
    lines = [line for line in lines if "error" in line["result"] or not too_short(line)]
    args.out.mkdir(parents=True, exist_ok=True)

    def save(name: str) -> None:
        plt.gcf().savefig(args.out / f"{name}.svg", bbox_inches="tight")
        plt.gcf().savefig(args.out / f"{name}.png", bbox_inches="tight", dpi=150)
        plt.close()

    _, ax = plt.subplots(figsize=(7, 4))
    speed = lambda r: r["mib_per_second"]  # noqa: E731 - used twice, reads best in place
    curves(ax, lines, "stream", _size, speed, order="shuffled", workers=8)
    _by_size(ax)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("MiB/s")
    ax.set_title("Shuffled streaming, 8 workers, cold")
    ax.legend(**OUTSIDE)
    save("stream-by-size")

    _, axes = plt.subplots(1, 2, figsize=(10, 4), sharey=True)
    for ax, dataset in zip(axes, ("256k", "2m"), strict=True):
        chosen = [line for line in lines if line["dataset"] == dataset]
        curves(
            ax,
            chosen,
            "stream",
            lambda line: line["parameters"]["workers"],
            speed,
            order="shuffled",
        )
        ax.set_xticks([0, 8, 16, 32])
        ax.set_xlabel("Data loader workers")
        ax.set_title(f"Shuffled streaming, {SIZES[dataset]} objects, cold")
    axes[0].set_ylim(bottom=0)  # shared, so only once both have their curves
    axes[0].set_ylabel("MiB/s")
    axes[1].legend(**OUTSIDE)
    save("stream-by-workers")

    _, grid = plt.subplots(2, 2, figsize=(10, 7), sharex=True, sharey=True)
    for row, cache in zip(grid, ("cold", "warm"), strict=True):
        for ax, readers in zip(row, (1, 8), strict=True):
            curves(
                ax,
                lines,
                "random",
                _size,
                lambda r: float(np.mean(r["latencies_ms"])),
                what="whole",
                cache=cache,
                readers=readers,
            )
            _by_size(ax)
            ax.set_yscale("log")
            ax.set_title(f"Random reads, {cache}, {readers} reader{'s' * (readers > 1)}")
    for ax in grid[:, 0]:
        ax.set_ylabel("Mean time per read (ms)")
    grid[0, 1].legend(**OUTSIDE)
    save("random-by-size")

    _, ax = plt.subplots(figsize=(6, 4))
    for cache, style in (("cold", "-"), ("warm", "--")):
        groups = group(lines, "open", lambda line: (line["parameters"]["objects"],), cache=cache)
        points = [
            (n, spread([x["result"]["seconds"] * 1000 for x in g])) for (n,), g in groups.items()
        ]
        points.sort()
        ax.plot([n for n, _ in points], [s[0] for _, s in points], "o", ls=style, label=cache)
    ax.set_xscale("log")
    ax.set_ylim(bottom=0)
    ax.set_xlabel("Objects in the store")
    ax.set_ylabel("Open and read one object (ms)")
    ax.legend(frameon=False)
    save("open")


if __name__ == "__main__":
    main()
