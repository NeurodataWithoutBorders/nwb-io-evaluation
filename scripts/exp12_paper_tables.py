"""
Write the LaTeX tables of the paper's Results section from the compiled results.

    python scripts/exp12_paper_tables.py <ecephys_results.tsv> <ophys_results.tsv> <tables.tex>

The inputs are the tables of exp12_results.py for one stage, one per modality, for example
results/exp12_ecephys_stage1.tsv and results/exp12_ophys_stage1.tsv. The output holds three table
environments, to paste into paper/main.tex (the paper is a single standalone .tex file):

    tab:codecs           every codec setting on the codec sweep shapes (exp12_configs.
                         CODEC_SWEEP_CHUNKS), both modalities side by side. Each sweep shape of each
                         dataset is a cell. Per setting:
                             Ratio  median compression ratio over the cells
                             R      compression ratio
                             C      write CPU time (cpu_write_s)
                             Dseq   h5py read CPU time of the full-pass pattern (e1, o1)
                             Drand  h5py read CPU time of the random pattern (e3, o3)
                         R, C, Dseq, and Drand are each divided by the gzip 4 value of the same cell
                         and summarized by the geometric mean over the cells. A read time is the one
                         with the fitted cache where the read ran with it, and with 32 MiB
                         otherwise, which is the largest cache the cell was read with (the
                         convention of the stage 2 rule at exp12_configs.STAGE2_SETTINGS). A
                         setting is marked when no other setting has an R at least as high and a
                         Dseq at least as low, with one of the two strictly better (the Pareto
                         front of R and Dseq).
    tab:ecephys-shapes,  every chunk shape with gzip 4, and the unchunked baseline: the median over
    tab:ophys-shapes     the datasets of the compression ratio and of the h5py read wall time of
                         each pattern, with the 32 MiB cache, and with the fitted cache for the
                         sequential patterns that ran with it. A time is marked when the read of at
                         least one dataset stopped early, so it is a lower bound.

The Pareto front of each modality is also written as a LaTeX comment above the codec table.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from exp12_configs import CODEC_SWEEP_CHUNKS, ECEPHYS_CHUNKS
from exp12_read_patterns import PATTERNS, modality_patterns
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
        raise ValueError(f"{modality}: codec settings have different numbers of sweep cells")
    summary = cells.groupby("setting").agg(
        Ratio=("compression_ratio", "median"), R=("R", geometric_mean), C=("C", geometric_mean),
        Dseq=("Dseq", geometric_mean), Drand=("Drand", geometric_mean))
    summary["pareto"] = [
        not any((summary.R >= r.R) & (summary.Dseq <= r.Dseq) & ((summary.R > r.R) | (summary.Dseq < r.Dseq)))
        for r in summary.itertuples()
    ]
    return summary


def codec_table(frames: dict[str, pd.DataFrame]) -> list[str]:
    summaries = {m: codec_summary(df, m) for m, df in frames.items()}
    lines = [f"% {m} Pareto front of R and Dseq, by Dseq: "
             + ", ".join(s[s.pareto].sort_values("Dseq").index) for m, s in summaries.items()]
    lines.append(r"""\begin{table}[htbp]
\centering
\caption{How each codec setting compares with gzip~4, the default of
h5py, HDMF, and NeuroConv.  Ratio is the compression ratio (uncompressed
size divided by stored size; higher means a smaller file), the median over
the codec sweep shapes of the three datasets.  The other columns divide
each setting's value by gzip~4's on the same file and average over the
files (geometric mean): the compression ratio (above 1: smaller files than
gzip~4), the processor time to write, and the processor time to read the
whole recording in batches (E1, O1) and to read at random times (E3, O3)
(below 1: faster than gzip~4).  Rows are ordered by the ecephys compression
ratio.  $\ast$: a best trade-off for that modality; no other setting both
compressed more and read the whole recording faster.}
\label{tab:codecs}
\small
\begin{adjustbox}{max width=\textwidth}
\begin{tabular}{lrrrrrcrrrrrc}
\toprule
 & \multicolumn{6}{c}{Ecephys} & \multicolumn{6}{c}{Ophys} \\
\cmidrule(lr){2-7}\cmidrule(lr){8-13}
 & & \multicolumn{4}{c}{Relative to gzip~4} & & & \multicolumn{4}{c}{Relative to gzip~4} & \\
\cmidrule(lr){3-6}\cmidrule(lr){9-12}
 & & & & \multicolumn{2}{c}{Read} & & & & & \multicolumn{2}{c}{Read} & \\
Codec setting & Ratio & Ratio & Write & Batches & Random & & Ratio & Ratio & Write & Batches & Random & \\
\midrule""")
    for setting in summaries["ecephys"].sort_values("R", ascending=False).index:
        cells = []
        for modality in MODALITIES:
            r = summaries[modality].loc[setting]
            cells += [f"{r.Ratio:.2f}", f"{r.R:.2f}", f"{r.C:.2f}", f"{r.Dseq:.2f}", f"{r.Drand:.2f}",
                      r"$\ast$" if r.pareto else ""]
        lines.append(setting_name(frames["ecephys"], setting) + " & " + " & ".join(cells) + r" \\")
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{adjustbox}", r"\end{table}", ""]
    return lines


def seconds(value: float) -> str:
    if pd.isna(value):
        return ""
    if value >= 100:
        return f"{value:,.0f}"
    return f"{value:.1f}" if value >= 10 else f"{value:.2f}"


SHAPE_CAPTIONS = {
    "ecephys": r"""\caption{Electrophysiology: time to read with each chunk shape, all
compressed with gzip~4, in seconds (elapsed time, median over the three
datasets).  E1 and E2 read the whole 20-minute recording in batches of
1~s and 100~s across all channels; E3 reads 20 random half-second
batches; E4 reads 1~s of 32 neighboring channels.  The 32~MiB columns use
the chunk cache PyNWB sets; the fitted columns use a cache large enough to
hold every chunk one batch passes through, and are blank where the batches
line up with the chunks and the cache makes no difference.  Ratio is the
compression ratio.  The last row is the same data stored without chunks or
compression.  $\dagger$: stopped early for at least one dataset, so the
true time is longer.}
\label{tab:ecephys-shapes}""",
    "ophys": r"""\caption{Optical physiology: time to read with each chunk shape, all
compressed with gzip~4, in seconds (elapsed time, median over the three
datasets).  O1 and O2 read the whole movie in batches of 500 and 5,000
frames; O3 reads one frame at a random time; O4 reads a $16 \times 16$
pixel patch through the whole movie.  Columns and marks as in
Table~\ref{tab:ecephys-shapes}.}
\label{tab:ophys-shapes}""",
}


def shape_order(df: pd.DataFrame, modality: str) -> tuple[list[str], list[str]]:
    """The designed chunk labels in aspect and size order, and the library default labels."""
    prefix = MODALITIES[modality]
    if modality == "ecephys":
        designed = list(ECEPHYS_CHUNKS)
    else:
        designed = [f"{aspect}{size}" for aspect in ("OCframe", "OCtile128", "OCtile16") for size in "SML"]
    defaults = [f"{prefix}{library}" for library in ("h5py", "hdmf", "neuroconv")]
    present = set(df["shape"])
    return [s for s in designed if s in present], [s for s in defaults if s in present]


def shape_table(df: pd.DataFrame, modality: str) -> list[str]:
    patterns = [p.name for p in modality_patterns(modality)]
    columns = []
    for p in patterns:
        columns.append((p, "32mib"))
        if PATTERNS[p].sequential:
            columns.append((p, "fitted"))
    head = " & ".join(rf"\multicolumn{{2}}{{c}}{{{p.upper()}}}" if PATTERNS[p].sequential else p.upper()
                      for p in patterns)
    sub = " & ".join("32~MiB & fitted" if PATTERNS[p].sequential else "32~MiB" for p in patterns)
    lines = [r"\begin{table}[htbp]", r"\centering", SHAPE_CAPTIONS[modality], r"\small",
             r"\begin{adjustbox}{max width=\textwidth}", r"\begin{tabular}{lr" + "r" * len(columns) + "}",
             r"\toprule", f"Shape & Ratio & {head} \\\\", f" & & {sub} \\\\", r"\midrule"]

    def row(name: str, files: pd.DataFrame) -> str:
        values = [f"{files.compression_ratio.median():.2f}"]
        for p, cache in columns:
            column = f"{p}_h5py_{cache}"
            if f"{column}_wall_s" not in files:
                values.append("")
                continue
            stopped = (files[f"{column}_truncated"].astype(str) == "True").any()
            values.append(seconds(files[f"{column}_wall_s"].median()) + (r"$^\dagger$" if stopped else ""))
        return f"{name} & " + " & ".join(values) + r" \\"

    designed, defaults = shape_order(df, modality)
    gzip4 = df[df.setting == REFERENCE]
    lines += [row(s, gzip4[gzip4["shape"] == s]) for s in designed]
    lines.append(r"\midrule")
    lines += [row(s, gzip4[gzip4["shape"] == s]) for s in defaults]
    lines.append(r"\midrule")
    lines.append(row(UNCHUNKED, df[df["shape"] == UNCHUNKED]))
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{adjustbox}", r"\end{table}", ""]
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description="Write the LaTeX tables of the paper's Results section.")
    parser.add_argument("ecephys", type=Path, help="exp12_results.py table for ecephys")
    parser.add_argument("ophys", type=Path, help="exp12_results.py table for ophys")
    parser.add_argument("output", type=Path, help="output .tex file")
    args = parser.parse_args()

    frames = {"ecephys": load(args.ecephys), "ophys": load(args.ophys)}
    lines = codec_table(frames)
    for modality, df in frames.items():
        lines += shape_table(df, modality)
    args.output.write_text("\n".join(lines))
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
