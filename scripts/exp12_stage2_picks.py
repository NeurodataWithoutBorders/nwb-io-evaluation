"""
Choose the stage 2 codec settings from two runs of reads of the codec comparison shapes, by the rule
at exp12_configs.STAGE2_SETTINGS.

    python scripts/exp12_stage2_picks.py <ecephys_stage1.tsv> <ophys_stage1.tsv> \
        <ecephys_selection.tsv> <ophys_selection.tsv> <picks.tsv>

The inputs are tables of exp12_results.py, one per modality and run: the stage 1 tables, for example
results/exp12_ecephys_stage1.tsv, and the tables of the run that read every codec setting on the
codec comparison shapes a second time (the first stage 2 run, kept as
results/exp12_<modality>_stage2_selection.tsv). The rule compares the codec settings on the
modality's codec comparison shapes (exp12_configs.CODEC_SWEEP_CHUNKS); each such shape of each
dataset is a cell. Per cell:

    R  compression ratio
    D  h5py read CPU time of the full-pass pattern (e1, o1) with the fitted cache where the cell
       was read with it, and 32 MiB otherwise, so each chunk is decompressed once
    C  write CPU time (cpu_write_s: cpu_series_s - cpu_source_read_s)
    W  write CPU time per second of recording: cpu_write_s divided by the duration of the dataset's
       window (exp12_window.window_seconds)

R, D, and C are each divided by the gzip 4 value of the same cell and summarized by the geometric
mean over the cells; W is the largest over the cells, so that the budget holds for the most
demanding recording. D is computed for each run and the two are combined by their geometric mean;
R, C, and W come from the writes, which ran once. The output table has one row per modality and
codec setting, with R, D (and the D of each run), C, and W and the numbers of the picks the setting
is (a setting can be several picks). The picks are also printed, with the settings each pick was
chosen from by its tie, and as the (codec, level, shuffle) entries of STAGE2_SETTINGS (the distinct
picks other than gzip 4) and STAGE2_ALL_CACHE_SETTINGS (pick 1, when it is not gzip 4).
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from exp12_configs import CODEC_SWEEP_CHUNKS
from exp12_results_frame import (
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

# Read times (D, combined over the two runs) within this factor of the lowest count as equally fast
# for rules 1 and 4; among equally fast settings, the highest R ranks first. Between the two runs,
# each setting's D changed by a standard deviation of about 5.5% (log scale, all settings of both
# modalities), so the difference between two settings' combined D has a standard deviation of about
# 4%, and differences under about 8% (two standard deviations) are within the noise.
READ_TIE = 1.10

# Largest W (write CPU time per second of recording, on the most demanding recording) of rules 3
# and 6: a recording of 2 probe-hours, compressed on one core, is ready overnight (about 12 hours).
# W is measured on one core: HDF5 applies gzip to the chunks of a file one after another, while
# Blosc2 can also compress the blocks of each chunk in parallel threads.
WRITE_BUDGET = 6.0

PICKS = {
    1: "fastest to read (the smallest of the settings within READ_TIE of the fastest)",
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


def combined_means(stage1: pd.DataFrame, selection: pd.DataFrame, modality: str) -> pd.DataFrame:
    """setting_means of the stage 1 table, with D1 and D2 the D of each run and D their geometric
    mean."""
    first = setting_means(stage1, modality)
    second = setting_means(selection, modality)
    if set(first.index) != set(second.index):
        raise ValueError(f"{modality}: the two runs have different codec settings")
    means = first.rename(columns={"D": "D1"})
    means["D2"] = second["D"].reindex(means.index)
    means["D"] = np.sqrt(means["D1"] * means["D2"])
    return means


def smallest(candidates: pd.DataFrame) -> tuple[str, list[str]]:
    """The highest R, with ratios within TIE of the highest counted as equal and the lowest D among
    them ranking first, and the settings within the tie."""
    tied = candidates[candidates.R >= candidates.R.max() / TIE]
    return tied.D.idxmin(), list(tied.index)


def picks(means: pd.DataFrame) -> dict[int, tuple[str, list[str]]]:
    """The setting of each pick, and the settings it was chosen from by its tie. Picks 1 to 3 choose
    among all settings, and picks 4 to 6 apply the same rules to the gzip settings, which need no
    plugin. Every rule considers only settings whose every file compresses within WRITE_BUDGET."""
    chosen = {}
    for first, candidates in ((1, means), (4, means[means.codec == "gzip"])):
        candidates = candidates[candidates.W <= WRITE_BUDGET]
        small_enough = candidates[candidates.R >= 1 / TIE]
        fast = small_enough[small_enough.D <= small_enough.D.min() * READ_TIE]
        chosen[first] = (smallest(fast)[0], list(fast.index))
        chosen[first + 1] = smallest(candidates[(candidates.D <= 1) & (candidates.W <= 1)])
        chosen[first + 2] = smallest(candidates)
    return chosen


def read_picks(path: Path) -> dict[str, dict[int, str]]:
    """The setting of each pick of each modality, from the table that main writes."""
    table = pd.read_csv(path, sep="\t", dtype={"picks": str})
    chosen: dict[str, dict[int, str]] = {}
    for row in table.dropna(subset=["picks"]).itertuples():
        for number in row.picks.split(","):
            chosen.setdefault(row.modality, {})[int(number)] = row.setting
    return {modality: dict(sorted(numbers.items())) for modality, numbers in chosen.items()}


def stage2_setting(row: pd.Series) -> tuple[str, int | None, str]:
    return row.codec, None if str(row.level) == "-" else int(row.level), row.shuffle


def main() -> None:
    parser = argparse.ArgumentParser(description="Choose the stage 2 codec settings from two runs of reads.")
    parser.add_argument("ecephys", type=Path, help="exp12_results.py stage 1 table for ecephys")
    parser.add_argument("ophys", type=Path, help="exp12_results.py stage 1 table for ophys")
    parser.add_argument("ecephys2", type=Path, help="exp12_results.py table of the second run for ecephys")
    parser.add_argument("ophys2", type=Path, help="exp12_results.py table of the second run for ophys")
    parser.add_argument("output", type=Path, help="output .tsv file")
    args = parser.parse_args()

    tables = []
    for modality, path, path2 in (("ecephys", args.ecephys, args.ecephys2), ("ophys", args.ophys, args.ophys2)):
        means = combined_means(load(path), load(path2), modality)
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

    columns = ["modality", "setting", "codec", "level", "shuffle", "R", "D", "D1", "D2", "C", "W", "picks"]
    pd.concat(tables)[columns].sort_values(["modality", "R"], ascending=[True, False]).to_csv(
        args.output, sep="\t", index=False, float_format="%.4f")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
