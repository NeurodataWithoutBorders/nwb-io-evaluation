"""
Draw the paper's figures of the trade-off between read patterns across chunk shapes, from the stage 2 reads.

    python scripts/exp12_paper_figures.py <ecephys_stage2.tsv> <ophys_stage2.tsv> <output_dir>

The inputs are the stage 2 tables of exp12_results.py, one per modality. For each modality the output
directory gets exp12_<modality>_shapes.pdf: two scatter panels with one point per chunk shape, all
compressed with gzip 4, that plot the h5py read wall time of the full-pass pattern (e1, o1) against
that of each of two small reads (e3 and e4, o3 and o4), with the 32 MiB cache, on log scales. Each
value is the median over the datasets, as in the chunk shape tables of exp12_paper_tables.py. The
sizes S, M, and L of each designed aspect are joined by a line, with markers growing with the size.
Three is the most categorical colors that stay distinguishable for colorblind readers when every
point can sit next to every other, so the first three aspects of a modality have colors and the
others and the library defaults are gray, each with a direct label. The unchunked file, the
NWB libraries' default layout, is uncompressed and marked as a reference. Labels of points that lie
close together sit at the offsets of LABEL_OFFSETS, joined to their point by a leader line. A hollow
marker is a read that stopped early for at least one dataset, so its time is a lower bound.
"""

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter  # noqa: E402
import pandas as pd  # noqa: E402

from exp12_paper_tables import LIBRARY_NAMES, SHAPE_GROUPS  # noqa: E402
from exp12_read_patterns import modality_patterns  # noqa: E402
from exp12_read_schedule import UNCHUNKED  # noqa: E402
from exp12_results_frame import MODALITIES, REFERENCE, load  # noqa: E402

# The first three slots of the reference categorical palette, light mode, which pass the
# colorblind and normal-vision separation checks for all pairs.
COLORS = ("#2a78d6", "#eb6834", "#1baf7a")
INK, MUTED, GRAY, GRID = "#0b0b0b", "#52514e", "#8a8984", "#e4e3df"
SIZES = {"S": 4.5, "M": 6.5, "L": 8.5}
# Label placement, in points from the point labeled, by small-read pattern and label: (dx, dy, alignment),
# or None for no label where the panel is too crowded (its colors are labeled in the other panel). A
# label without an entry sits just right of its point.
LABEL_OFFSETS = {
    ("e3", "EC384"): (-12, -9, "right"), ("e3", "hdmf"): (-12, 9, "right"), ("e3", "EC64"): (-6, 7, "right"),
    ("e3", "EC1"): (-8, 0, "right"),
    ("e4", "EC384"): None, ("e4", "EC64"): None, ("e4", "EC32"): None,
    ("e4", "hdmf"): (-12, 9, "right"), ("e4", UNCHUNKED): (4, -9, "left"),
    ("e4", "h5py"): (6, -8, "left"), ("e4", "EC1"): (-8, 0, "right"),
    ("o3", "h5py"): (6, -4, "left"), ("o3", "OCtile16"): (-8, 0, "right"),
    ("o4", "OCframe"): (24, 2, "left"), ("o4", "hdmf"): (32, -7, "left"), ("o4", "neuroconv"): (20, 12, "left"),
    ("o4", "OCtile16"): (-8, 0, "right"),
}

AXIS_LABELS = {
    "e1": "Whole-recording reads, 1-s batches (E1), s",
    "e3": "Random reads, 20 half-second batches (E3), s",
    "e4": "Channel reads, 1 s of 32 channels (E4), s",
    "o1": "Whole-recording reads, 500-frame batches (O1), s",
    "o3": "Frame reads, one random frame (O3), s",
    "o4": "Patch reads, 16 × 16 pixels (O4), s",
}
ASPECT_LABELS = {
    "EC384": "384 channels", "EC64": "64 channels", "EC32": "32 channels", "EC1": "1 channel",
    "OCframe": "whole frames", "OCtile128": "128 × 128 px", "OCtile16": "16 × 16 px",
}


def plain_number(value: float, _position: int) -> str:
    """A tick label in plain notation, with thousands separators."""
    return f"{value:,.0f}" if value >= 1 else f"{value:g}"


def point(files: pd.DataFrame, pattern: str) -> tuple[float, bool]:
    """The median read time of a pattern over the datasets, and whether any read stopped early."""
    column = f"{pattern}_h5py_32mib"
    return files[f"{column}_wall_s"].median(), (files[f"{column}_truncated"].astype(str) == "True").any()


def log_axis(axis) -> None:
    low, high = axis.get_view_interval()
    axis.set_major_locator(LogLocator(base=10, subs=(1,) if high / low > 1e2 else (1, 2, 5)))
    axis.set_major_formatter(FuncFormatter(plain_number))
    axis.set_minor_formatter(NullFormatter())


def panel(ax, stage2: pd.DataFrame, modality: str, full: str, small: str) -> None:
    gzip = stage2[stage2.setting == REFERENCE]

    def draw(shape: str, color: str, size: float, marker: str = "o", files: pd.DataFrame = gzip
             ) -> tuple[float, float] | None:
        group = files[files["shape"] == shape]
        if group.empty:
            return None
        (x, x_stopped), (y, y_stopped) = point(group, full), point(group, small)
        ax.plot(x, y, marker=marker, ms=size, ls="none", color=color, mew=1.2,
                mfc="white" if x_stopped or y_stopped else color, zorder=3)
        return x, y

    def label(xy: tuple[float, float] | None, key: str, text: str, color: str = INK) -> None:
        place = LABEL_OFFSETS.get((small, key), (6, 0, "left"))
        if xy is None or place is None:
            return
        dx, dy, ha = place
        leader = {"arrowprops": {"arrowstyle": "-", "color": GRAY, "lw": 0.5, "shrinkA": 1, "shrinkB": 3}}
        ax.annotate(text, xy, xytext=(dx, dy), textcoords="offset points", ha=ha, va="center", fontsize=6.5,
                    color=color, zorder=4, **(leader if abs(dx) + abs(dy) > 12 else {}))

    for k, (_, aspect) in enumerate(SHAPE_GROUPS[modality]):
        color = COLORS[k] if k < len(COLORS) else GRAY
        points = [draw(f"{aspect}{size}", color, SIZES[size]) for size in SIZES]
        line = [p for p in points if p is not None]
        ax.plot(*zip(*line), color=color, lw=1, zorder=2)
        label(line[-1], aspect, ASPECT_LABELS[aspect])
    for library, name in LIBRARY_NAMES.items():
        label(draw(f"{MODALITIES[modality]}{library}", GRAY, 6, "D"), library, f"{name} default", MUTED)
    label(draw(UNCHUNKED, INK, 8, "*", stage2), UNCHUNKED, "unchunked, no compression")

    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.margins(0.12)
    log_axis(ax.xaxis)
    log_axis(ax.yaxis)
    ax.set_xlabel(AXIS_LABELS[full])
    ax.set_ylabel(AXIS_LABELS[small])
    ax.grid(color=GRID, lw=0.6, zorder=0)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def figure(stage2: pd.DataFrame, modality: str, path: Path) -> None:
    full, _, *small = [p.name for p in modality_patterns(modality)]
    plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": ["Helvetica", "Arial", "DejaVu Sans"],
                         "font.size": 7.5, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
                         "xtick.color": MUTED, "ytick.color": MUTED, "text.color": INK})
    fig, axes = plt.subplots(1, len(small), figsize=(6.5, 3.6))
    for letter, ax, pattern in zip("ab", axes, small):
        panel(ax, stage2, modality, full, pattern)
        ax.set_title(f"$\\bf{{{letter}}}$", loc="left", fontsize=8)
    fig.text(0.99, 0.005, "Faster toward the lower left. Size S, M, L: small to large markers. "
             "Hollow: stopped early, a lower bound.", ha="right", va="bottom", fontsize=6.5, color=MUTED)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Draw the paper's chunk shape figures.")
    parser.add_argument("ecephys", type=Path, help="exp12_results.py stage 2 table for ecephys")
    parser.add_argument("ophys", type=Path, help="exp12_results.py stage 2 table for ophys")
    parser.add_argument("output_dir", type=Path, help="directory for the figures")
    parser.add_argument("--format", default="pdf", help="file format of the figures (default: pdf)")
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    for modality, table in (("ecephys", args.ecephys), ("ophys", args.ophys)):
        path = args.output_dir / f"exp12_{modality}_shapes.{args.format}"
        figure(load(table), modality, path)
        print(f"Wrote {path}")


if __name__ == "__main__":
    main()
