"""
Choose the stage 2 codec settings from the stage 1 results, by the rule at
exp12_configs.STAGE2_SETTINGS.

    python scripts/exp12_stage2_picks.py <ecephys_results.tsv> <ophys_results.tsv> <picks.tsv>

The inputs are the stage 1 tables of exp12_results.py, one per modality, for example
results/exp12_ecephys_stage1.tsv and results/exp12_ophys_stage1.tsv. The rule compares the codec
settings on the modality's codec comparison shapes (exp12_configs.CODEC_SWEEP_CHUNKS); each such
shape of each dataset is a cell. Per cell:

    R  compression ratio
    D  h5py read CPU time of the full-pass pattern (e1, o1) with the fitted cache where the cell
       was read with it, and 32 MiB otherwise, so each chunk is decompressed once
    C  write CPU time (cpu_write_s: cpu_series_s - cpu_source_read_s)
    W  write CPU time per second of recording: cpu_write_s divided by the duration of the dataset's
       window (exp12_window.window_seconds)

R, D, and C are each divided by the gzip 4 value of the same cell and summarized by the geometric
mean over the cells; W is the largest over the cells, so that the budget holds for the most
demanding recording. The output table has one row per modality and codec setting, with R, D, C,
and W and the numbers of the picks the setting is (a setting can be several picks). The picks are also printed,
with the settings each pick was chosen from by the 1% tie, and as the (codec, level, shuffle)
entries of STAGE2_SETTINGS (the distinct picks other than gzip 4) and STAGE2_ALL_CACHE_SETTINGS
(pick 1, when it is not gzip 4).
"""

import argparse
from pathlib import Path

import pandas as pd

from exp12_configs import CODEC_SWEEP_CHUNKS
from exp12_paper_tables import (
    CELL,
    FULL_PASS,
    MODALITIES,
    REFERENCE,
    geometric_mean,
    load,
    read_time,
)
from exp12_window import window_seconds

# Compression ratios within this factor of the highest, or of gzip 4's, count as equal; among equal
# ratios, the lowest D ranks first.
TIE = 1.01

# Largest W (write CPU time per second of recording, on the most demanding recording) of rules 3
# and 6: a recording of 2 probe-hours, compressed on one core, is ready overnight (about 12 hours).
# W is measured on one core: HDF5 applies gzip to the chunks of a file one after another, while
# Blosc2 can also compress the blocks of each chunk in parallel threads.
WRITE_BUDGET = 6.0

PICKS = {
    1: "fastest to read",
    2: "smallest that reads no slower than gzip 4 and compresses as fast as it records",
    3: "smallest whose every file compresses within WRITE_BUDGET times its recording time",
    4: "fastest to read without a plugin (rule 1 among gzip settings)",
    5: "smallest without a plugin that reads no slower than gzip 4 and compresses as fast as it records (rule 2 among gzip settings)",
    6: "smallest without a plugin whose every file compresses within WRITE_BUDGET times its recording time (rule 3 among gzip settings)",
}


def setting_means(df: pd.DataFrame, modality: str) -> pd.DataFrame:
    """R, D, C, and W of each codec setting, with its codec, level, and shuffle."""
    cells = df[df["shape"].isin(CODEC_SWEEP_CHUNKS[MODALITIES[modality]])].copy()
    cells["D"] = read_time(cells, FULL_PASS[modality], "cpu_s")
    cells["C"] = cells["cpu_write_s"]
    cells["R"] = cells["compression_ratio"]
    cells["W"] = cells["cpu_write_s"] / cells["label"].map(window_seconds)
    reference = cells[cells.setting == REFERENCE].set_index(CELL)
    key = pd.MultiIndex.from_frame(cells[CELL])
    for column in "RDC":
        cells[column] = cells[column].to_numpy() / reference[column].reindex(key).to_numpy()
    missing = cells[cells[["R", "D", "C", "W"]].isna().any(axis=1)]
    if not missing.empty:
        files = ", ".join(f"{row.label} {row.config_id}" for row in missing.itertuples())
        raise ValueError(f"{modality}: missing R, D, C, or W for {files}")
    if cells.groupby("setting").size().nunique() != 1:
        raise ValueError(f"{modality}: codec settings have different numbers of codec comparison cells")
    means = cells.groupby("setting").agg(R=("R", geometric_mean), D=("D", geometric_mean),
                                         C=("C", geometric_mean), W=("W", "max"))
    codecs = cells.groupby("setting")[["codec", "level", "shuffle"]].first()
    return means.join(codecs)


def smallest(candidates: pd.DataFrame) -> tuple[str, list[str]]:
    """The highest R, with ratios within TIE of the highest counted as equal and the lowest D among
    them ranking first, and the settings within the tie."""
    tied = candidates[candidates.R >= candidates.R.max() / TIE]
    return tied.D.idxmin(), list(tied.index)


def picks(means: pd.DataFrame) -> dict[int, tuple[str, list[str]]]:
    """The setting of each pick, and the settings it was chosen from by the tie. Picks 1 to 3 choose
    among all settings, and picks 4 to 6 apply the same rules to the gzip settings, which need no
    plugin."""
    chosen = {}
    for first, candidates in ((1, means), (4, means[means.codec == "gzip"])):
        fastest = candidates[candidates.R >= 1 / TIE].D.idxmin()
        chosen[first] = (fastest, [fastest])
        chosen[first + 1] = smallest(candidates[(candidates.D <= 1) & (candidates.W <= 1)])
        chosen[first + 2] = smallest(candidates[candidates.W <= WRITE_BUDGET])
    return chosen


def stage2_setting(row: pd.Series) -> tuple[str, int | None, str]:
    return row.codec, None if str(row.level) == "-" else int(row.level), row.shuffle


def main() -> None:
    parser = argparse.ArgumentParser(description="Choose the stage 2 codec settings from the stage 1 results.")
    parser.add_argument("ecephys", type=Path, help="exp12_results.py stage 1 table for ecephys")
    parser.add_argument("ophys", type=Path, help="exp12_results.py stage 1 table for ophys")
    parser.add_argument("output", type=Path, help="output .tsv file")
    args = parser.parse_args()

    tables = []
    for modality, path in (("ecephys", args.ecephys), ("ophys", args.ophys)):
        means = setting_means(load(path), modality)
        chosen = picks(means)
        means["picks"] = [",".join(str(n) for n, (s, _) in chosen.items() if s == setting) for setting in means.index]
        print(f"{modality}:")
        for number, (setting, tied) in chosen.items():
            row = means.loc[setting]
            ties = f" (chosen from {', '.join(tied)})" if len(tied) > 1 else ""
            print(f"  {number}. {PICKS[number]}: {setting}, R {row.R:.3f}, D {row.D:.3f}, C {row.C:.3f}, "
                  f"W {row.W:.2f}{ties}")
        distinct = list(dict.fromkeys(s for s, _ in chosen.values() if s != REFERENCE))
        prefix = MODALITIES[modality]
        print(f'  STAGE2_SETTINGS["{prefix}"] = {[stage2_setting(means.loc[s]) for s in distinct]}')
        fastest = [stage2_setting(means.loc[chosen[1][0]])] if chosen[1][0] != REFERENCE else []
        print(f'  STAGE2_ALL_CACHE_SETTINGS["{prefix}"] = {fastest}')
        tables.append(means.reset_index().assign(modality=modality))

    columns = ["modality", "setting", "codec", "level", "shuffle", "R", "D", "C", "W", "picks"]
    pd.concat(tables)[columns].sort_values(["modality", "R"], ascending=[True, False]).to_csv(
        args.output, sep="\t", index=False, float_format="%.4f")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
