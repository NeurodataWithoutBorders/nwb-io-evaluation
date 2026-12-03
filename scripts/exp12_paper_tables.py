"""
Write the LaTeX tables of the paper's Results section from the compiled results.

    python scripts/exp12_paper_tables.py <ecephys_results.tsv> <ophys_results.tsv> <tables.tex>

The inputs are the tables of exp12_results.py for one stage, one per modality, for example
results/exp12_ecephys_stage1.tsv and results/exp12_ophys_stage1.tsv. The output holds, for each
modality, ecephys first, the short codec table and the chunk shape table of the Results, then the
full codec tables of the Supplementary Information, to paste into paper/main.tex (the paper is a
single standalone .tex file):

    tab:ecephys-codecs,  the unchunked file and the settings in SHORT_TABLE_SETTINGS, grouped by
    tab:ophys-codecs     whether reading them needs an HDF5 plugin, with the median over the files of
                         the codec comparison shapes (all three datasets for the unchunked row) of the compression
                         ratio, the write CPU time (cpu_write_s) in minutes, and the h5py read wall
                         time of the full-pass pattern (e1, o1) in seconds, with the fitted cache
                         where the read ran with it and 32 MiB otherwise.
    tab:ecephys-codecs-full,
    tab:ophys-codecs-full
                         every codec setting on the modality's codec comparison shapes (exp12_configs.
                         CODEC_SWEEP_CHUNKS). Each codec comparison shape of each dataset is a cell. Per
                         setting:
                             Ratio  median compression ratio over the cells
                             R      compression ratio
                             C      write CPU time (cpu_write_s)
                             Dseq   h5py read CPU time of the full-pass pattern (e1, o1)
                             Drand  h5py read CPU time of the random pattern (e3, o3)
                         R, C, Dseq, and Drand are each divided by the gzip 4 value of the same cell
                         and summarized by the geometric mean over the cells, and the rows are
                         ordered by R. A read time is the one with the fitted cache where the read
                         ran with it, and with 32 MiB otherwise, so each chunk is decompressed once
                         (the convention of the stage 2 rule at exp12_configs.STAGE2_SETTINGS). A setting is marked when no other setting has an R at
                         least as high and a Dseq at least as low, with one of the two strictly
                         better (the Pareto front of R and Dseq).
    tab:ecephys-shapes,  every chunk shape with gzip 4, and the unchunked baseline: the median over
    tab:ophys-shapes     the datasets of the compression ratio and of the h5py read wall time of
                         each pattern with the 32 MiB cache. A time is marked when the read of at
                         least one dataset stopped early, so it is a lower bound.

The Pareto front of each modality is also written as a LaTeX comment above its full codec table.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from exp12_configs import CODEC_SWEEP_CHUNKS, DATASETS
from exp12_read_patterns import modality_patterns
from exp12_read_schedule import UNCHUNKED, chunk_label

MODALITIES = {"ecephys": "EC", "ophys": "OC"}
FULL_PASS = {"ecephys": "e1", "ophys": "o1"}
RANDOM = {"ecephys": "e3", "ophys": "o3"}
REFERENCE = "gzip4"
CELL = ["label", "shape"]

# Display names of the codecs, by the codec column of the config tables.
CODEC_NAMES = {
    "none": "none", "gzip": "gzip", "lzf": "lzf", "lz4": "lz4", "zstd": "zstd",
    "blosc2-blosclz": "Blosc2 blosclz", "blosc2-lz4": "Blosc2 lz4", "blosc2-lz4hc": "Blosc2 lz4hc",
    "blosc2-zstd": "Blosc2 zstd",
}


def load(path: Path) -> pd.DataFrame:
    """A compiled results table, with the chunk label of each file and a key for its codec setting."""
    df = pd.read_csv(path, sep="\t", keep_default_na=True, na_values=[""])
    df["shape"] = [UNCHUNKED if c == UNCHUNKED else chunk_label(c) for c in df.config_id]
    df["setting"] = [
        f"{codec}{'' if level == '-' else level}{'' if shuffle == 'none' else '-' + shuffle}"
        for codec, level, shuffle in zip(df.codec, df.level.astype(str), df.shuffle)
    ]
    return df


def setting_name(df: pd.DataFrame, setting: str) -> str:
    row = df[df.setting == setting].iloc[0]
    name = CODEC_NAMES[row.codec]
    if str(row.level) != "-":
        name += f"~{row.level}"
    if row.shuffle != "none":
        name += f", {row.shuffle}"
    return name


def read_time(df: pd.DataFrame, pattern: str, stat: str) -> pd.Series:
    """The h5py read time of the pattern with the fitted cache where the file was read with it,
    and with 32 MiB otherwise."""
    time = df[f"{pattern}_h5py_32mib_{stat}"]
    fitted = f"{pattern}_h5py_fitted_{stat}"
    return df[fitted].combine_first(time) if fitted in df else time


def geometric_mean(values: pd.Series) -> float:
    return float(np.exp(np.log(values).mean()))


def codec_summary(df: pd.DataFrame, modality: str) -> pd.DataFrame:
    """Ratio, R, C, Dseq, and Drand of each codec setting, and whether it is on the Pareto front."""
    cells = df[df["shape"].isin(CODEC_SWEEP_CHUNKS[MODALITIES[modality]])].copy()
    cells["seq"] = read_time(cells, FULL_PASS[modality], "cpu_s")
    cells["rand"] = read_time(cells, RANDOM[modality], "cpu_s")
    reference = cells[cells.setting == REFERENCE].set_index(CELL)
    key = pd.MultiIndex.from_frame(cells[CELL])
    for column, source in (("R", "compression_ratio"), ("C", "cpu_write_s"), ("Dseq", "seq"), ("Drand", "rand")):
        cells[column] = cells[source].to_numpy() / reference[source].reindex(key).to_numpy()
    if cells.groupby("setting").size().nunique() != 1:
        raise ValueError(f"{modality}: codec settings have different numbers of codec comparison cells")
    summary = cells.groupby("setting").agg(
        Ratio=("compression_ratio", "median"), R=("R", geometric_mean), C=("C", geometric_mean),
        Dseq=("Dseq", geometric_mean), Drand=("Drand", geometric_mean))
    summary["pareto"] = [
        not any((summary.R >= r.R) & (summary.Dseq <= r.Dseq) & ((summary.R > r.R) | (summary.Dseq < r.Dseq)))
        for r in summary.itertuples()
    ]
    return summary


# The codec settings of the short tables, in groups by whether reading them needs an HDF5 plugin:
# the reference (gzip 4, NeuroConv's default), the settings the Results and Discussion compare with
# it, and the stage 2 picks of both modalities, so both tables have the same rows.
SHORT_TABLE_SETTINGS = (
    ("no", ("none", "gzip4", "gzip4-shuffle", "gzip6-shuffle", "gzip9-shuffle")),
    ("yes", ("lz4-shuffle", "zstd3-shuffle", "zstd22-shuffle", "blosc2-lz4hc5-bitshuffle",
             "blosc2-lz4hc9-shuffle", "blosc2-zstd6-bitshuffle", "blosc2-zstd9-bitshuffle")),
)

SHORT_CODEC_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: compression ratio, write time, and read time of selected codec settings, as medians over 9 files per setting: the three chunk shapes on which every codec setting was tested (EC384M, EC32M, and EC1M), for each of the three datasets. The first row is the same data stored without chunks or compression, which PyNWB and MatNWB write by default. gzip~4 is the compression PyNWB uses when compression is turned on with \texttt{compression=True}, the compression NeuroConv applies by default, and the compression of all three source recordings on DANDI. Plugin: whether reading the file needs the hdf5plugin package installed (gzip is built into HDF5). Compression ratio is the uncompressed size divided by the stored size; higher means a smaller file. Write time is the processor time to compress the 20-minute recording. E1 read time is the elapsed time to read the 20-minute recording in 1-second batches. The medians mix chunk shapes and datasets; Supplemental Table~\ref{tab:ecephys-codecs-full} compares all 39 settings with gzip~4 file by file.}
\label{tab:ecephys-codecs}""",
    "ophys": r"""\caption{Optical physiology: compression ratio, write time, and read time of selected codec settings, as medians over 6 files per setting: the two chunk shapes on which every codec setting was tested (OCframeM and OCtile16M), for each of the three datasets. The first row is the same data stored without chunks or compression, which PyNWB and MatNWB write by default. gzip~4 is the compression PyNWB uses when compression is turned on with \texttt{compression=True}, the compression NeuroConv applies by default, and the compression of all three source recordings on DANDI. Plugin: whether reading the file needs the hdf5plugin package installed (gzip is built into HDF5). Compression ratio is the uncompressed size divided by the stored size; higher means a smaller file. Write time is the processor time to compress the 40,960-frame recording. O1 read time is the elapsed time to read the 40,960-frame recording in 500-frame batches. The medians mix chunk shapes and datasets; Supplemental Table~\ref{tab:ophys-codecs-full} compares all 39 settings with gzip~4 file by file.}
\label{tab:ophys-codecs}""",
}

CODEC_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: how each codec setting compares with gzip~4, the compression PyNWB uses when compression is turned on with \texttt{compression=True}, the compression NeuroConv applies by default, and the compression of all three source recordings on DANDI. Ratio is the compression ratio (uncompressed size divided by stored size; higher means a smaller file), the median over the three chunk shapes on which every codec setting was tested (EC384M, EC32M, and EC1M), for each of the three datasets (9 files). The other columns divide each setting's value by gzip~4's on the same file and average over the files (geometric mean): the compression ratio (above 1: smaller files than gzip~4), the processor time to write, and the processor time to read the whole recording in 1-second batches (E1) and to read 20 random half-second batches (E3) (below 1: faster than gzip~4). These are averages of per-file ratios, so they can differ from ratios of the median times given in the text. Rows are ordered by the relative compression ratio. $\ast$: a best trade-off; no other setting gave both smaller files and faster reads of the whole recording.}
\label{tab:ecephys-codecs-full}""",
    "ophys": r"""\caption{Optical physiology: how each codec setting compares with gzip~4, over the two chunk shapes on which every codec setting was tested (OCframeM and OCtile16M), for each of the three datasets (6 files). The read columns are reading the whole recording in 500-frame batches (O1) and reading one random frame (O3). Columns and marks as in Table~\ref{tab:ecephys-codecs-full}.}
\label{tab:ophys-codecs-full}""",
}


def codec_table(df: pd.DataFrame, modality: str) -> list[str]:
    summary = codec_summary(df, modality)
    lines = [f"% {modality} Pareto front of R and Dseq, by Dseq: "
             + ", ".join(summary[summary.pareto].sort_values("Dseq").index)]
    lines += [r"\begin{table}[htbp]", r"\centering", CODEC_CAPTIONS[modality], r"\small",
              r"\begin{tabular}{lrrrrrc}", r"\toprule",
              r" & & \multicolumn{4}{c}{Relative to gzip~4} & \\",
              r"\cmidrule(lr){3-6}",
              r" & & & & \multicolumn{2}{c}{Read} & \\",
              r"Codec setting & Ratio & Ratio & Write & Batches & Random & \\",
              r"\midrule"]
    for setting, r in summary.sort_values("R", ascending=False).iterrows():
        cells = [f"{r.Ratio:.2f}", f"{r.R:.2f}", f"{r.C:.2f}", f"{r.Dseq:.2f}", f"{r.Drand:.2f}",
                 r"$\ast$" if r.pareto else ""]
        lines.append(setting_name(df, setting) + " & " + " & ".join(cells) + r" \\")
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    return lines


def minutes(value: float) -> str:
    return f"{value:.1f}" if value < 10 else f"{value:,.0f}"


def short_codec_table(df: pd.DataFrame, modality: str) -> list[str]:
    pattern = FULL_PASS[modality]
    cells = df[df["shape"].isin(CODEC_SWEEP_CHUNKS[MODALITIES[modality]])].copy()
    cells["read"] = read_time(cells, pattern, "wall_s")
    unchunked = df[df["shape"] == UNCHUNKED]

    def row(name: str, plugin: str, files: pd.DataFrame, read: pd.Series) -> str:
        values = [plugin, f"{files.compression_ratio.median():.2f}", minutes(files.cpu_write_s.median() / 60),
                  f"{read.median():,.0f}"]
        return f"{name} & " + " & ".join(values) + r" \\"

    lines = [r"\begin{table}[htbp]", r"\centering", SHORT_CODEC_CAPTIONS[modality], r"\small",
             r"\begin{tabular}{llrrr}", r"\toprule",
             rf"Codec setting & Plugin & Compression ratio & Write time (min) & {pattern.upper()} read time (s) \\", r"\midrule",
             row("unchunked, no compression", "no", unchunked, unchunked[f"{pattern}_h5py_32mib_wall_s"])]
    for plugin, settings in SHORT_TABLE_SETTINGS:
        lines.append(r"\midrule")
        for setting in settings:
            files = cells[cells.setting == setting]
            name = "no compression" if setting == "none" else setting_name(df, setting)
            lines.append(row(name, plugin, files, files.read))
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    return lines


def seconds(value: float) -> str:
    if pd.isna(value):
        return ""
    if value >= 100:
        return f"{value:,.0f}"
    return f"{value:.1f}" if value >= 10 else f"{value:.2f}"


SHAPE_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: time to read with each chunk shape, all compressed with gzip~4, in seconds (elapsed time, median over the three datasets). E1 and E2 read the whole 20-minute recording in batches of 1~s and 100~s across all channels; E3 reads 20 random half-second batches; E4 reads 1~s of 32 neighboring channels. Each row gives the time one chunk spans. h5py's default chunk shape depends on the recording's length, so its row gives the range over the three recordings. S, M, and L chunks hold at most 1, 8, and 24~MiB of uncompressed data, sized to fit the chunk cache of any reader, of HDF5~2.x and PyNWB, and of PyNWB only (shapes in Table~\ref{tab:ecephys-chunks}; library defaults in Table~\ref{tab:default-chunks}). The library defaults hold about 0.5 (h5py), 4 (HDMF), and 9.5~MiB (NeuroConv) of uncompressed data per chunk. All reads use the 32~MiB chunk cache that PyNWB sets. The last row is the same data stored without chunks or compression. $\dagger$: stopped early for at least one dataset, so the true time is longer.}
\label{tab:ecephys-shapes}""",
    "ophys": r"""\caption{Optical physiology: time to read with each chunk shape, all compressed with gzip~4, in seconds (elapsed time, median over the three datasets). O1 and O2 read the whole recording in batches of 500 and 5,000 frames; O3 reads one frame at a random time; O4 reads a $16 \times 16$ pixel patch through the whole recording. Each row gives the number of frames in one chunk. Where the chunk shape differs between recordings (whole frames, which differ in size, and the library defaults), the row gives the range. S, M, and L chunks hold at most 1, 8, and 24~MiB of uncompressed data, sized to fit the chunk cache of any reader, of HDF5~2.x and PyNWB, and of PyNWB only (shapes in Table~\ref{tab:ophys-chunks}; library defaults in Table~\ref{tab:default-chunks}). The library defaults hold about 0.5 (h5py), 4 (HDMF), and 9.5~MiB (NeuroConv) of uncompressed data per chunk. All reads use the 32~MiB chunk cache that PyNWB sets. The last row is the same data stored without chunks or compression. $\dagger$: stopped early for at least one dataset, so the true time is longer.}
\label{tab:ophys-shapes}""",
}


# Sampling rate of the three Neuropixels recordings (AP band), for the time each chunk spans.
ECEPHYS_RATE_HZ = 30000

# The designed chunk aspects of each modality, in table order, with the heading of their rows.
SHAPE_GROUPS = {
    "ecephys": (("All 384 channels", "EC384"), ("64 channels", "EC64"), ("32 channels", "EC32"),
                ("1 channel", "EC1")),
    "ophys": (("Whole frames", "OCframe"), (r"$128 \times 128$ pixels", "OCtile128"),
              (r"$16 \times 16$ pixels", "OCtile16")),
}
LIBRARY_NAMES = {"h5py": "h5py", "hdmf": "HDMF", "neuroconv": "NeuroConv"}


def span(values: list[float], fmt) -> str:
    """The range of the values as formatted text, or one value where they all format the same. A unit
    after a tie (~) is written once, after the high end."""
    low, high = fmt(min(values)), fmt(max(values))
    if low == high:
        return low
    if "~" in low and low.split("~")[1] == high.split("~")[1]:
        low = low.split("~")[0]
    return f"{low} to {high}"


def duration(value: float) -> str:
    if value < 0.1:
        return f"{value * 1000:.0f}~ms"
    return f"{value:.2g}~s" if value < 10 else f"{value:,.0f}~s"


def chunk_shapes(files: pd.DataFrame) -> list[tuple[str, tuple[int, ...]]]:
    """The dataset label and chunk shape of each file."""
    return [(label, tuple(int(v) for v in chunks.split(","))) for label, chunks in zip(files.label, files.chunks)]


def chunk_extent(modality: str, shapes: list[tuple[str, tuple[int, ...]]], frames: str = "frames") -> str:
    """The time (ecephys) or number of frames (ophys) one chunk spans, over the datasets."""
    if modality == "ecephys":
        return span([shape[0] / ECEPHYS_RATE_HZ for _, shape in shapes], duration)
    return span([shape[0] for _, shape in shapes], lambda n: f"{n:,}") + f" {frames}"


def library_label(modality: str, library: str, files: pd.DataFrame) -> str:
    """A library default chunk shape in words, over the datasets."""
    shapes = chunk_shapes(files)
    name = LIBRARY_NAMES[library]
    extent = chunk_extent(modality, shapes)
    if modality == "ecephys":
        channels = span([shape[1] for _, shape in shapes], str)
        return f"{name}: {channels} channel{'' if channels == '1' else 's'}, {extent}"
    if all(shape[1:] == DATASETS[label]["full_shape"][1:] for label, shape in shapes):
        return f"{name}: {chunk_extent(modality, shapes, 'whole frames')}"
    width = span([shape[1] for _, shape in shapes], str)
    height = span([shape[2] for _, shape in shapes], str)
    return rf"{name}: {width} $\times$ {height} pixels, {extent}"


def shape_table(df: pd.DataFrame, modality: str) -> list[str]:
    patterns = [p.name for p in modality_patterns(modality)]
    head = " & ".join(p.upper() for p in patterns)
    width = 2 + len(patterns)
    lines = [r"\begin{table}[htbp]", r"\centering", SHAPE_CAPTIONS[modality], r"\small",
             r"\begin{tabular}{lr" + "r" * len(patterns) + "}",
             r"\toprule", f"Chunk shape & Compression ratio & {head} \\\\", r"\midrule"]

    def row(name: str, files: pd.DataFrame) -> str:
        values = [f"{files.compression_ratio.median():.2f}"]
        for p in patterns:
            column = f"{p}_h5py_32mib"
            stopped = (files[f"{column}_truncated"].astype(str) == "True").any()
            values.append(seconds(files[f"{column}_wall_s"].median()) + (r"$^\dagger$" if stopped else ""))
        return f"{name} & " + " & ".join(values) + r" \\"

    def heading(text: str) -> str:
        return rf"\multicolumn{{{width}}}{{l}}{{{text}}} \\"

    gzip4 = df[df.setting == REFERENCE]
    present = set(gzip4["shape"])
    for title, aspect in SHAPE_GROUPS[modality]:
        labels = [f"{aspect}{size}" for size in "SML" if f"{aspect}{size}" in present]
        if not labels:
            continue
        lines.append(heading(f"{title} ({aspect})"))
        for label in labels:
            files = gzip4[gzip4["shape"] == label]
            lines.append(row(rf"\quad {label[-1]}: {chunk_extent(modality, chunk_shapes(files))}", files))
    defaults = [(library, f"{MODALITIES[modality]}{library}") for library in LIBRARY_NAMES]
    defaults = [(library, label) for library, label in defaults if label in present]
    if defaults:
        lines.append(heading("Library defaults"))
        for library, label in defaults:
            files = gzip4[gzip4["shape"] == label]
            lines.append(row(r"\quad " + library_label(modality, library, files), files))
    lines.append(r"\midrule")
    lines.append(row("Unchunked", df[df["shape"] == UNCHUNKED]))
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description="Write the LaTeX tables of the paper's Results section.")
    parser.add_argument("ecephys", type=Path, help="exp12_results.py table for ecephys")
    parser.add_argument("ophys", type=Path, help="exp12_results.py table for ophys")
    parser.add_argument("output", type=Path, help="output .tex file")
    args = parser.parse_args()

    frames = {"ecephys": load(args.ecephys), "ophys": load(args.ophys)}
    lines = []
    for modality, df in frames.items():
        lines += short_codec_table(df, modality) + shape_table(df, modality)
    lines.append("% Supplementary Information: full codec tables")
    for modality, df in frames.items():
        lines += codec_table(df, modality)
    args.output.write_text("\n".join(lines))
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
