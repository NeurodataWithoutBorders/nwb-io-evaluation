"""
Write the LaTeX tables of the paper's Results section from the compiled results.

    python scripts/exp12_paper_tables.py <ecephys_stage1.tsv> <ophys_stage1.tsv> \
        <ecephys_stage2.tsv> <ophys_stage2.tsv> <picks.tsv> <tables.tex>

The inputs are the tables of exp12_results.py, one per modality and stage, for example
results/exp12_ecephys_stage1.tsv, and the table of the stage 2 picks that exp12_stage2_picks.py
writes (results/exp12_stage2_picks.tsv). Each table comes from a single read run: the codec tables from
stage 1, the only run with every codec setting, and the chunk shape tables from stage 2, which reads
no compression, gzip 4, and the stage 2 settings on every shape. The output holds, for each
modality, ecephys first, the short codec table and the chunk shape table of the Results, then the
full codec tables and the stage 2 tables of the Supplementary Information, to paste into
paper/main.tex (the paper is a single standalone .tex file):

    tab:ecephys-codecs,  the unchunked file and the settings in SHORT_TABLE_SETTINGS, grouped by
    tab:ophys-codecs     whether reading them needs an HDF5 plugin, with the median over the files of
                         the codec comparison shapes (all three datasets for the unchunked row) of the
                         compression ratio, the write CPU time (cpu_write_s) in hours per hour of
                         recording (exp12_window.window_seconds), and the h5py read wall time of the
                         full-pass pattern (e1, o1) in seconds, with the fitted cache where the read
                         ran with it and 32 MiB otherwise; and the stage 2 picks each setting is,
                         from the picks table, named by chosen_as.
    tab:ecephys-codecs-full,
    tab:ophys-codecs-full
                         every codec setting on the modality's codec comparison shapes
                         (exp12_configs.CODEC_SWEEP_CHUNKS), with the cells and read times of
                         exp12_results_frame.py. Per setting:
                             Ratio  median compression ratio over the cells
                             R      compression ratio
                             C      write CPU time (cpu_write_s)
                             Dseq   h5py read CPU time of the full-pass pattern (e1, o1)
                             Drand  h5py read CPU time of the random pattern (e3, o3)
                         R, C, Dseq, and Drand are each divided by the gzip 4 value of the same cell
                         and summarized by the geometric mean over the cells, and the rows are
                         ordered by R. A setting is a best trade-off when no other setting has an R
                         at least as high and a Dseq at least as low, with one of the two strictly
                         better (the Pareto front of R and Dseq).
    tab:ecephys-shapes,  the unchunked baseline and every chunk shape with gzip 4: the median over
    tab:ophys-shapes     the datasets of the compression ratio and of the h5py read wall time of
                         each pattern with the 32 MiB cache, with the designed shapes grouped by
                         aspect in a column of their own. A time is marked when the read of at least
                         one dataset stopped early, so it is a lower bound.
    tab:ecephys-stage2,  the same for every codec setting stage 2 read on each designed shape: no
    tab:ophys-stage2     compression, gzip 4, and the stage 2 picks, named by chosen_as, from the
                         picks table; a longtable, so it breaks across pages.

The Pareto front of each modality is also written as a LaTeX comment above its full codec table.
"""

import argparse
from pathlib import Path

import pandas as pd

from exp12_configs import CODEC_SWEEP_CHUNKS, DATASETS
from exp12_read_patterns import modality_patterns
from exp12_read_schedule import UNCHUNKED
from exp12_results_frame import (
    CELL,
    FULL_PASS,
    MODALITIES,
    RANDOM,
    REFERENCE,
    geometric_mean,
    load,
    read_time,
)
from exp12_stage2_picks import read_picks
from exp12_window import window_seconds

# Display names of the codecs, by the codec column of the config tables.
CODEC_NAMES = {
    "none": "none", "gzip": "gzip", "lzf": "lzf", "lz4": "lz4", "zstd": "zstd",
    "blosc2-blosclz": "Blosc2 blosclz", "blosc2-lz4": "Blosc2 lz4", "blosc2-lz4hc": "Blosc2 lz4hc",
    "blosc2-zstd": "Blosc2 zstd",
}
SHUFFLE_NAMES = {"shuffle": "shuffle", "bitshuffle": "bit-level shuffle"}


def setting_name(df: pd.DataFrame, setting: str) -> str:
    row = df[df.setting == setting].iloc[0]
    name = CODEC_NAMES[row.codec]
    if str(row.level) != "-":
        name += f"~{row.level}"
    if row.shuffle != "none":
        name += f", {SHUFFLE_NAMES[row.shuffle]}"
    return name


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
             "blosc2-lz4hc9-shuffle", "blosc2-zstd6-bitshuffle", "blosc2-zstd9-bitshuffle",
             "blosc2-zstd9-shuffle")),
)

SHORT_CODEC_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: file size, write time, and read time of selected codec settings. Each value is the median over 9 files from the stage~1 reads: the three chunk shapes on which every codec setting was tested (EC384M, EC32M, and EC1M), for each of the three recordings. The first row is the same data stored without chunks or compression, which PyNWB and MatNWB write by default; the second is the data in chunks, uncompressed. gzip~4 is NeuroConv's default and the compression of our source files on DANDI (Methods). Plugin: whether reading the file needs the hdf5plugin package (gzip is built into HDF5). Compression ratio: the uncompressed size divided by the stored size; higher means a smaller file. Write time: the processor time to compress and write the data, in hours per hour of recording. Read time: the elapsed time to read the whole 20-minute recording in 1-second batches (E1), with PyNWB's 32~MiB chunk cache, or for EC1M, with the fitted cache, which decompresses each chunk once (Methods). Chosen as: the stage~2 rules by which we chose the setting (Methods): fastest to read; balanced, the smallest files that are read no slower than gzip~4's and compressed as fast as the data are recorded; and smallest, the smallest files that are compressed within 6 hours per hour of recording; each among all settings, or among those that need no plugin. Shuffle is byte-level: HDF5's shuffle filter, or Blosc2's own shuffle for Blosc2 settings. Supplementary Table~\ref{tab:ecephys-codecs-full} compares all 39 settings with gzip~4 file by file.}
\label{tab:ecephys-codecs}""",
    "ophys": r"""\caption{Optical physiology: file size, write time, and read time of selected codec settings. Each value is the median over 6 files from the stage~1 reads: the two chunk shapes on which every codec setting was tested (OCframeM and OCtile16M), for each of the three recordings. Rows and columns as in Table~\ref{tab:ecephys-codecs}. Read time: the elapsed time to read the whole 40,960-frame recording in 500-frame batches (O1), with PyNWB's 32~MiB chunk cache, or for OCtile16M, with the fitted cache, which decompresses each chunk once (Methods). Supplementary Table~\ref{tab:ophys-codecs-full} compares all 39 settings with gzip~4 file by file.}
\label{tab:ophys-codecs}""",
}

CODEC_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: how each codec setting compares with gzip~4, NeuroConv's default and the compression of our source files on DANDI (Methods), over the three chunk shapes on which every codec setting was tested (EC384M, EC32M, and EC1M), for each of the three recordings (9 files), from the stage~1 reads. The first compression ratio is the median over the files (uncompressed size divided by stored size; higher means a smaller file). The columns relative to gzip~4 divide each setting's value by gzip~4's on the same file and average over the files (geometric mean): the compression ratio (above 1: smaller files than gzip~4), the processor time to write, and the processor time to read the whole recording in 1-second batches (E1) and to read 20 random half-second batches (E3) (below 1: faster than gzip~4). Reads used PyNWB's 32~MiB chunk cache, or for whole-recording reads of EC1M, the fitted cache, which decompresses each chunk once. These are averages of per-file ratios, so they can differ from ratios of the median times given in the text. Rows are ordered by the relative compression ratio. Best trade-off: no other setting gave both smaller files and faster reads of the whole recording. Shuffle is byte-level: HDF5's shuffle filter, or Blosc2's own shuffle for Blosc2 settings.}
\label{tab:ecephys-codecs-full}""",
    "ophys": r"""\caption{Optical physiology: how each codec setting compares with gzip~4, over the two chunk shapes on which every codec setting was tested (OCframeM and OCtile16M), for each of the three recordings (6 files). The read columns are reading the whole recording in 500-frame batches (O1), with the fitted cache for OCtile16M, and reading one random frame (O3). One recording (D4) could hardly be compressed with any setting, so the relative compression ratios are closer to 1 than those of the other two recordings alone. Columns and marks as in Table~\ref{tab:ecephys-codecs-full}.}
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
              r" & Compression & Compression & Write & \multicolumn{2}{c}{Read time} & Best \\",
              r"Codec setting & ratio & ratio & time & Whole & Random & trade-off \\",
              r"\midrule"]
    for setting, r in summary.sort_values("R", ascending=False).iterrows():
        cells = [f"{r.Ratio:.2f}", f"{r.R:.2f}", f"{r.C:.2f}", f"{r.Dseq:.2f}", f"{r.Drand:.2f}",
                 "yes" if r.pareto else ""]
        lines.append(setting_name(df, setting) + " & " + " & ".join(cells) + r" \\")
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    return lines


def two_lines(first: str, second: str) -> str:
    """A column header on two lines, to fit the page."""
    return rf"\begin{{tabular}}[b]{{@{{}}r@{{}}}}{first}\\ {second}\end{{tabular}}"


TWO_LINE_RATIO = two_lines("Compression", "ratio")


def chosen_column(width: str) -> str:
    """The column spec of the stage 2 rule names, wrapped at a fixed width (needs the array package)."""
    return rf">{{\raggedright\arraybackslash}}p{{{width}}}"

# The short names of stage 2 picks 1 to 3 in the tables and figures. Picks 4 to 6 apply the same
# rules to the settings that need no plugin.
RULE_NAMES = {1: "fastest", 2: "balanced", 3: "smallest"}


def chosen_as(numbers: list[int]) -> str:
    """The stage 2 picks a setting is, by rule name: fastest, or fastest, balanced (no plugin). A
    no-plugin pick whose rule the setting also meets among all settings is named once."""
    overall = [n for n in numbers if n <= 3]
    no_plugin = [n - 3 for n in numbers if n > 3 and n - 3 not in overall]
    parts = [", ".join(RULE_NAMES[n] for n in overall)] if overall else []
    if no_plugin:
        parts.append(", ".join(RULE_NAMES[n] for n in no_plugin) + " (no plugin)")
    return "; ".join(parts)


def short_codec_table(df: pd.DataFrame, modality: str, chosen: dict[int, str]) -> list[str]:
    pattern = FULL_PASS[modality]
    cells = df[df["shape"].isin(CODEC_SWEEP_CHUNKS[MODALITIES[modality]])].copy()
    cells["read"] = read_time(cells, pattern, "wall_s")
    unchunked = df[df["shape"] == UNCHUNKED]

    def row(name: str, plugin: str, files: pd.DataFrame, read: pd.Series, setting: str | None) -> str:
        numbers = [n for n, s in chosen.items() if s == setting]
        write = (files.cpu_write_s / files.label.map(window_seconds)).median()
        values = [plugin, f"{files.compression_ratio.median():.2f}", f"{write:.2f}",
                  f"{read.median():,.0f}", chosen_as(numbers)]
        return f"{name} & " + " & ".join(values) + r" \\"

    lines = [r"\begin{table}[htbp]", r"\centering", SHORT_CODEC_CAPTIONS[modality], r"\small",
             rf"\begin{{tabular}}{{llrrr{chosen_column('2.6cm')}}}", r"\toprule",
             rf"Codec setting & Plugin & {TWO_LINE_RATIO} & {two_lines('Write', 'time')} & "
             rf"{two_lines('Read', 'time (s)')} & Chosen as \\",
             r"\midrule",
             row("unchunked, no compression", "no", unchunked, unchunked[f"{pattern}_h5py_32mib_wall_s"], None)]
    for plugin, settings in SHORT_TABLE_SETTINGS:
        lines.append(r"\midrule")
        for setting in settings:
            files = cells[cells.setting == setting]
            name = "chunked, no compression" if setting == "none" else setting_name(df, setting)
            lines.append(row(name, plugin, files, files.read, setting))
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    return lines


def seconds(value: float) -> str:
    if pd.isna(value):
        return ""
    if value >= 100:
        return f"{value:,.0f}"
    return f"{value:.1f}" if value >= 10 else f"{value:.2f}"


SHAPE_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: time to read with each chunk shape, all compressed with gzip~4, in seconds (elapsed time, median over the three recordings). E1 and E2 read the whole 20-minute recording in batches of 1~s and 100~s across all channels; E3 reads 20 random half-second batches; E4 reads 1~s of 32 neighboring channels. Span: the time one chunk holds. S, M, and L chunks hold at most 1, 8, and 24~MiB of uncompressed data, sized to fit the chunk cache of any reader, of HDF5~2.x and PyNWB, and of PyNWB only (shapes in Table~\ref{tab:chunks}; library defaults in Table~\ref{tab:default-chunks}). The library defaults hold about 0.5 (earlier HDMF, which used h5py's automatic shape), 4 (HDMF), and 9.5~MiB (NeuroConv) of uncompressed data per chunk; the earlier HDMF default depends on the recording's length, so its row gives the range over the three recordings. All reads use the 32~MiB chunk cache that PyNWB sets. The first row is the same data stored without chunks or compression, which PyNWB and MatNWB write by default. $\dagger$: stopped early for at least one recording, so the true time is longer.}
\label{tab:ecephys-shapes}""",
    "ophys": r"""\caption{Optical physiology: time to read with each chunk shape, all compressed with gzip~4, in seconds (elapsed time, median over the three recordings). O1 and O2 read the whole recording in batches of 500 and 5,000 frames; O3 reads one frame at a random time; O4 reads a $16 \times 16$ pixel patch through the whole recording. Span: the number of frames one chunk holds. Where the chunk shape differs between recordings (whole frames, which differ in size, and the library defaults), the row gives the range. S, M, and L chunks hold at most 1, 8, and 24~MiB of uncompressed data, sized to fit the chunk cache of any reader, of HDF5~2.x and PyNWB, and of PyNWB only (shapes in Table~\ref{tab:chunks}; library defaults in Table~\ref{tab:default-chunks}). The library defaults hold about 0.5 (earlier HDMF, which used h5py's automatic shape), 4 (HDMF), and 9.5~MiB (NeuroConv) of uncompressed data per chunk. All reads use the 32~MiB chunk cache that PyNWB sets. The first row is the same data stored without chunks or compression, which PyNWB and MatNWB write by default. $\dagger$: stopped early for at least one recording, so the true time is longer.}
\label{tab:ophys-shapes}""",
}


# Sampling rate of the three Neuropixels recordings (AP band), for the time each chunk spans.
ECEPHYS_RATE_HZ = 30000

# The designed chunk aspects of each modality, in table order, with the name of their rows.
SHAPE_GROUPS = {
    "ecephys": (("All 384 channels", "EC384"), ("64 channels", "EC64"), ("32 channels", "EC32"),
                ("1 channel", "EC1")),
    "ophys": (("Whole frames", "OCframe"), (r"$128 \times 128$ pixels", "OCtile128"),
              (r"$16 \times 16$ pixels", "OCtile16")),
}
# HDMF used h5py's automatic chunk shape before version 6.0.0, so the h5py shapes are labeled as the
# earlier HDMF default.
LIBRARY_NAMES = {"h5py": "Earlier HDMF", "hdmf": "HDMF", "neuroconv": "NeuroConv"}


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


def chunk_extent(modality: str, shapes: list[tuple[str, tuple[int, ...]]]) -> str:
    """The time (ecephys) or number of frames (ophys) one chunk spans, over the datasets."""
    if modality == "ecephys":
        return span([shape[0] / ECEPHYS_RATE_HZ for _, shape in shapes], duration)
    return span([shape[0] for _, shape in shapes], lambda n: f"{n:,}") + " frames"


# Library labels longer than this many characters break after the colon, to fit the page.
LABEL_WIDTH = 32


def fit_label(label: str) -> str:
    """A row label, on two lines (broken after its colon) when it is longer than LABEL_WIDTH."""
    if len(label) <= LABEL_WIDTH or ": " not in label:
        return label
    first, second = label.split(": ", 1)
    return rf"\begin{{tabular}}[t]{{@{{}}l@{{}}}}{first}:\\ {second}\end{{tabular}}"


def library_label(modality: str, library: str, files: pd.DataFrame) -> tuple[str, str]:
    """A library default chunk shape in words, over the datasets: its name and layout (fit_label), and its span."""
    shapes = chunk_shapes(files)
    name = f"{LIBRARY_NAMES[library]} default"
    extent = chunk_extent(modality, shapes)
    if modality == "ecephys":
        channels = span([shape[1] for _, shape in shapes], str)
        return fit_label(f"{name}: {channels} channel{'' if channels == '1' else 's'}"), extent
    if all(shape[1:] == DATASETS[label]["full_shape"][1:] for label, shape in shapes):
        return fit_label(f"{name}: whole frames"), extent
    width = span([shape[1] for _, shape in shapes], str)
    height = span([shape[2] for _, shape in shapes], str)
    return fit_label(rf"{name}: {width} $\times$ {height} pixels"), extent


def shape_table(df: pd.DataFrame, modality: str) -> list[str]:
    patterns = [p.name for p in modality_patterns(modality)]
    head = " & ".join(p.upper() for p in patterns)
    lines = [r"\begin{table}[htbp]", r"\centering", SHAPE_CAPTIONS[modality], r"\small",
             r"\begin{tabular}{llr" + "r" * len(patterns) + "}",
             r"\toprule", f"Chunks & Size: span & {TWO_LINE_RATIO} & {head} \\\\", r"\midrule"]

    def row(name: str, extent: str, files: pd.DataFrame) -> str:
        values = [name, extent, f"{files.compression_ratio.median():.2f}"]
        for p in patterns:
            column = f"{p}_h5py_32mib"
            stopped = (files[f"{column}_truncated"].astype(str) == "True").any()
            values.append(seconds(files[f"{column}_wall_s"].median()) + (r"$^\dagger$" if stopped else ""))
        return " & ".join(values) + r" \\"

    gzip4 = df[df.setting == REFERENCE]
    present = set(gzip4["shape"])
    groups = []
    for title, aspect in SHAPE_GROUPS[modality]:
        labels = [f"{aspect}{size}" for size in "SML" if f"{aspect}{size}" in present]
        groups.append([
            row(title if n == 0 else "", f"{label[-1]}: {chunk_extent(modality, chunk_shapes(files))}", files)
            for n, label in enumerate(labels)
            for files in [gzip4[gzip4["shape"] == label]]
        ])
    defaults = [f"{MODALITIES[modality]}{library}" for library in LIBRARY_NAMES]
    groups.append([
        row(*library_label(modality, library, files), files)
        for library, label in zip(LIBRARY_NAMES, defaults) if label in present
        for files in [gzip4[gzip4["shape"] == label]]
    ])
    lines += [row("Unchunked", "", df[df["shape"] == UNCHUNKED]), r"\midrule"]
    for group in (g for g in groups if g):
        if lines[-1] != r"\midrule":
            lines.append(r"\addlinespace")
        lines += group
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    return lines


STAGE2_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: the chosen codec settings on every chunk shape, from the stage~2 reads. Compression ratio and time to read in seconds (elapsed time, median over the three recordings), with the 32~MiB chunk cache that PyNWB sets. Chosen as: the stage~2 rules by which we chose the setting, as in Table~\ref{tab:ecephys-codecs}; the library defaults were written with gzip~4 only. Patterns, sizes, and spans as in Table~\ref{tab:ecephys-shapes}; the library defaults' shapes are in Table~\ref{tab:default-chunks}. Shuffle is byte-level: HDF5's shuffle filter, or Blosc2's own shuffle for Blosc2 settings. $\dagger$: stopped early for at least one recording, so the true time is longer.}
\label{tab:ecephys-stage2}""",
    "ophys": r"""\caption{Optical physiology: the chosen codec settings on every chunk shape, from the stage~2 reads. Columns and marks as in Supplementary Table~\ref{tab:ecephys-stage2}; patterns, sizes, and spans as in Table~\ref{tab:ophys-shapes}.}
\label{tab:ophys-stage2}""",
}


def chosen_settings(chosen: dict[int, str]) -> dict[str, str]:
    """The codec settings of the stage 2 table, in order (no compression, gzip 4, then the picks in
    the order of their first pick number), with the picks each is, named by chosen_as."""
    settings = {"none": "", REFERENCE: ""}
    for setting in chosen.values():
        settings.setdefault(setting, "")
    return {setting: chosen_as([n for n, s in chosen.items() if s == setting]) for setting in settings}


def stage2_table(stage2: pd.DataFrame, chosen: dict[int, str], modality: str) -> list[str]:
    """Every codec setting read on every chunk shape in stage 2, as a table that breaks across pages, with a
    heading row for each chunk aspect and for the library defaults."""
    patterns = [p.name for p in modality_patterns(modality)]
    head = " & ".join(p.upper() for p in patterns)
    width = 4 + len(patterns)
    settings = chosen_settings(chosen)
    header = [rf"Chunks & Codec setting & Chosen as & {TWO_LINE_RATIO} & {head} \\", r"\midrule"]
    lines = [r"\begin{footnotesize}", r"\setlength{\tabcolsep}{3pt}",
             r"\begin{longtable}{ll" + chosen_column("2cm") + "r" * (1 + len(patterns)) + "}",
             STAGE2_CAPTIONS[modality].replace(r"\label", r"\\" + "\n" + r"\label", 1) + r" \\",
             r"\toprule", *header, r"\endfirsthead",
             rf"\multicolumn{{{width}}}{{l}}{{Continued from the previous page.}} \\", r"\toprule", *header,
             r"\endhead", r"\bottomrule", r"\endlastfoot"]

    def row(chunks: str, setting: str, files: pd.DataFrame) -> str:
        name = "no compression" if setting == "none" else setting_name(stage2, setting)
        values = [chunks, name, settings.get(setting, ""), f"{files.compression_ratio.median():.2f}"]
        for p in patterns:
            column = f"{p}_h5py_32mib"
            stopped = (files[f"{column}_truncated"].astype(str) == "True").any()
            values.append(seconds(files[f"{column}_wall_s"].median()) + (r"$^\dagger$" if stopped else ""))
        return " & ".join(values) + r" \\"

    def heading(text: str) -> list[str]:
        return [r"\midrule", rf"\multicolumn{{{width}}}{{l}}{{{text}}} \\"]

    lines.append(row("Unchunked", "none", stage2[stage2["shape"] == UNCHUNKED]))
    for title, aspect in SHAPE_GROUPS[modality]:
        for n, size in enumerate("SML"):
            files = stage2[stage2["shape"] == f"{aspect}{size}"]
            if files.empty:
                continue
            lines += heading(title) if n == 0 else [r"\addlinespace"]
            extent = f"{size}: {chunk_extent(modality, chunk_shapes(files))}"
            for k, setting in enumerate(s for s in settings if s in set(files.setting)):
                lines.append(row(extent if k == 0 else "", setting, files[files.setting == setting]))
    lines += heading("Library defaults")
    for library, name in LIBRARY_NAMES.items():
        files = stage2[(stage2["shape"] == f"{MODALITIES[modality]}{library}") & (stage2.setting == REFERENCE)]
        if not files.empty:
            lines.append(row(fit_label(f"{name}: {chunk_extent(modality, chunk_shapes(files))}"), REFERENCE, files))
    lines += [r"\end{longtable}", r"\end{footnotesize}", ""]
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description="Write the LaTeX tables of the paper's Results section.")
    parser.add_argument("ecephys", type=Path, help="exp12_results.py stage 1 table for ecephys")
    parser.add_argument("ophys", type=Path, help="exp12_results.py stage 1 table for ophys")
    parser.add_argument("ecephys2", type=Path, help="exp12_results.py stage 2 table for ecephys")
    parser.add_argument("ophys2", type=Path, help="exp12_results.py stage 2 table for ophys")
    parser.add_argument("picks", type=Path, help="exp12_stage2_picks.py table of the stage 2 picks")
    parser.add_argument("output", type=Path, help="output .tex file")
    args = parser.parse_args()

    stage1 = {"ecephys": load(args.ecephys), "ophys": load(args.ophys)}
    stage2 = {"ecephys": load(args.ecephys2), "ophys": load(args.ophys2)}
    chosen = read_picks(args.picks)
    lines = []
    for modality in stage1:
        lines += short_codec_table(stage1[modality], modality, chosen[modality]) + shape_table(stage2[modality], modality)
    lines.append("% Supplementary Information: full codec tables and the stage 2 tables")
    for modality in stage1:
        lines += codec_table(stage1[modality], modality)
    for modality in stage1:
        lines += stage2_table(stage2[modality], chosen[modality], modality)
    args.output.write_text("\n".join(lines))
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
