"""Matplotlib figures for the analysis report: one shared style, plain data in, PNG out.

Colors are a fixed categorical order that stays distinguishable under the common color vision
deficiencies; every series is also labeled in a legend or directly, so color is never the only
cue. Sequential data (age of records) uses one hue from light to dark.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN = "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300"
GRAY = "#9a9993"
INK, MUTED, GRID, SURFACE = "#0b0b0b", "#52514e", "#e4e3df", "#ffffff"
SEQUENTIAL = ["#c9dcf5", "#8fb8ec", "#4f8fdc", "#1f5fb0", "#123a70"]

# Color follows the entity in every figure, never its position in one chart.
OUTCOME_COLORS = {
    "Violation issued": ORANGE, "Prior violation": YELLOW, "No violation": BLUE, "No access": MAGENTA,
    "Resolved per contact": AQUA, "Heat not required": GREEN, "Other": GRAY,
}
TENURE_COLORS = {"RENTAL_OTHER": BLUE, "COOP": ORANGE, "CONDO": AQUA, "ONE_TWO_FAMILY": YELLOW, "NYCHA": MAGENTA}


def _style() -> None:
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 13, "axes.titlesize": 15, "axes.titleweight": "bold",
        "axes.titlelocation": "left", "axes.labelsize": 13, "axes.labelcolor": MUTED, "axes.edgecolor": GRID,
        "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID,
        "grid.linewidth": 0.8, "axes.axisbelow": True, "xtick.color": MUTED, "ytick.color": MUTED,
        "text.color": INK, "legend.frameon": False, "legend.fontsize": 12, "figure.facecolor": SURFACE,
        "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    })


def _save(fig, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=160, bbox_inches="tight", metadata={"Software": None})
    plt.close(fig)


def stacked_share_bars(path: Path, title: str, categories: list, series: dict[str, list[float]],
                       colors: dict[str, str], xlabel: str, label_min: float = 6.0) -> None:
    """Horizontal 100% stacked bars, one per category, with the share printed in wide segments."""
    _style()
    fig, ax = plt.subplots(figsize=(11, 0.62 * len(categories) + 2.4))
    left = [0.0] * len(categories)
    ypos = list(range(len(categories)))
    for name, values in series.items():
        if max(values) < 0.5:  # a series that never reaches half a percent is not drawn or listed
            continue
        ax.barh(ypos, values, left=left, color=colors[name], edgecolor=SURFACE, linewidth=2, height=0.72, label=name)
        for y, v, l in zip(ypos, values, left):
            if v >= label_min:
                ax.text(l + v / 2, y, f"{v:.0f}%", ha="center", va="center", fontsize=11, color=INK)
        left = [l + v for l, v in zip(left, values)]
    ax.set_yticks(ypos, [str(c) for c in categories])
    ax.invert_yaxis()
    ax.set_xlim(0, 100)
    ax.set_xlabel(xlabel)
    ax.grid(axis="y", visible=False)
    ax.set_title(title, pad=44)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=4, handlelength=1.2,
              columnspacing=1.4, borderaxespad=0.2)
    _save(fig, path)


def stacked_count_bars(path: Path, title: str, categories: list, series: dict[str, list[float]],
                       ylabel: str, xlabel: str, scale: float = 1.0) -> None:
    """Vertical stacked bars of counts with an ordered (sequential) color per series."""
    _style()
    fig, ax = plt.subplots(figsize=(10, 6))
    bottom = [0.0] * len(categories)
    xpos = list(range(len(categories)))
    palette = SEQUENTIAL[-len(series):] if len(series) <= len(SEQUENTIAL) else SEQUENTIAL
    for (name, values), color in zip(series.items(), reversed(palette)):
        scaled = [v / scale for v in values]
        ax.bar(xpos, scaled, bottom=bottom, color=color, edgecolor=SURFACE, linewidth=2, width=0.7, label=name)
        bottom = [b + v for b, v in zip(bottom, scaled)]
    ax.set_xticks(xpos, [str(c) for c in categories])
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(axis="x", visible=False)
    ax.set_title(title, pad=14)
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles[::-1], labels[::-1], loc="upper left", bbox_to_anchor=(1.01, 1.0), title="Inspected")
    _save(fig, path)


def labeled_lines(path: Path, title: str, x: list, series: dict[str, list[float]], colors: dict[str, str],
                  labels: dict[str, str], xlabel: str, ylabel: str) -> None:
    """Lines over time with a direct label at the end of each line (no separate legend needed)."""
    _style()
    fig, ax = plt.subplots(figsize=(10, 6))
    ends = []
    for name, values in series.items():
        ax.plot(x, values, color=colors[name], linewidth=2.5, marker="o", markersize=7,
                markeredgecolor=SURFACE, markeredgewidth=1.5)
        ends.append([values[-1], name])
    # Spread end labels that would overlap.
    ends.sort()
    span = max(v for v, _ in ends) - min(0, min(v for v, _ in ends))
    gap = 0.05 * span
    for i in range(1, len(ends)):
        if ends[i][0] - ends[i - 1][0] < gap:
            ends[i][0] = ends[i - 1][0] + gap
    for (ypos, name) in ends:
        ax.text(x[-1] + 0.12, ypos, f"{labels[name]}  {series[name][-1]:.1f}", va="center", fontsize=12, color=INK)
    ax.set_xticks(x, [str(v) for v in x])
    ax.set_xlim(x[0] - 0.2, x[-1] + 0.2)
    ax.set_ylim(bottom=0)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(axis="x", visible=False)
    ax.set_title(title, pad=14)
    fig.subplots_adjust(right=0.74)
    _save(fig, path)


def interval_dots(path: Path, title: str, labels: list[str], series: dict[str, tuple[list, list, list]],
                  xlabel: str, xlim: tuple[float, float] | None = None, value_fmt: str = "{:.2f}",
                  groups: list[str] | None = None) -> None:
    """Dots with horizontal intervals, one row per label and one dot per series.

    series maps a name to (values, lows, highs). With one series no legend is drawn (the title
    names it). Optional group names draw section breaks between rows.
    """
    _style()
    fig, ax = plt.subplots(figsize=(10, 0.6 * len(labels) + 2.2))
    colors = [BLUE, ORANGE]
    offsets = [0.0] if len(series) == 1 else [-0.17, 0.17]
    span = (xlim[1] - xlim[0]) if xlim else 1.0
    for (name, (values, lows, highs)), color, off in zip(series.items(), colors, offsets):
        ypos = [i + off for i in range(len(labels))]
        ax.hlines(ypos, lows, highs, color=color, linewidth=2.5)
        ax.plot(values, ypos, "o", color=color, markersize=9, markeredgecolor=SURFACE, markeredgewidth=1.5, label=name)
        for y, v, h in zip(ypos, values, highs):
            ax.text(max(h, v) + 0.02 * span, y, value_fmt.format(v), va="center", fontsize=12, color=INK)
    if groups:
        for i in range(1, len(groups)):
            if groups[i] != groups[i - 1]:
                ax.axhline(i - 0.5, color=GRID, linewidth=1.2)
    ax.set_yticks(range(len(labels)), labels)
    ax.set_ylim(len(labels) - 0.5, -0.5)
    if xlim:
        ax.set_xlim(*xlim)
    ax.set_xlabel(xlabel)
    ax.grid(axis="y", visible=False)
    if len(series) > 1:
        ax.set_title(title, pad=40)
        ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, handletextpad=0.3, columnspacing=1.6, borderaxespad=0.2)
    else:
        ax.set_title(title, pad=14)
    _save(fig, path)


def scatter(path: Path, title: str, x: list[float], y: list[float], xlabel: str, ylabel: str, note: str) -> None:
    """Single-series scatter (one dot per area) with the statistic stated in a corner note."""
    _style()
    fig, ax = plt.subplots(figsize=(9, 6.5))
    ax.scatter(x, y, s=90, color=BLUE, edgecolor=SURFACE, linewidth=1.5, alpha=0.9)
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.set_title(title, pad=14)
    ax.text(0.02, 0.97, note, transform=ax.transAxes, va="top", ha="left", fontsize=12, color=MUTED)
    _save(fig, path)
