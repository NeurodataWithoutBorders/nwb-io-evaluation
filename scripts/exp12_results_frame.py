"""
Load the compiled results tables of exp12_results.py for analysis, with the conventions that the
paper tables (exp12_paper_tables.py) and the stage 2 rule (exp12_stage2_picks.py) share.

Each codec comparison shape (exp12_configs.CODEC_SWEEP_CHUNKS) of each dataset is a cell. Codec
settings are compared with gzip 4 (REFERENCE) on the same cell, and summarized over the cells by
the geometric mean. A read time is the one with the fitted cache where the file was read with it,
and with 32 MiB otherwise, so each chunk is decompressed once.
"""

from pathlib import Path

import numpy as np
import pandas as pd

from exp12_read_schedule import UNCHUNKED, chunk_label

MODALITIES = {"ecephys": "EC", "ophys": "OC"}
FULL_PASS = {"ecephys": "e1", "ophys": "o1"}
RANDOM = {"ecephys": "e3", "ophys": "o3"}
REFERENCE = "gzip4"
CELL = ["label", "shape"]


def load(path: Path) -> pd.DataFrame:
    """A compiled results table, with the chunk label of each file and a key for its codec setting."""
    df = pd.read_csv(path, sep="\t", keep_default_na=True, na_values=[""])
    df["shape"] = [UNCHUNKED if c == UNCHUNKED else chunk_label(c) for c in df.config_id]
    df["setting"] = [
        f"{codec}{'' if level == '-' else level}{'' if shuffle == 'none' else '-' + shuffle}"
        for codec, level, shuffle in zip(df.codec, df.level.astype(str), df.shuffle)
    ]
    return df


def read_time(df: pd.DataFrame, pattern: str, stat: str) -> pd.Series:
    """The h5py read time of the pattern with the fitted cache where the file was read with it,
    and with 32 MiB otherwise."""
    time = df[f"{pattern}_h5py_32mib_{stat}"]
    fitted = f"{pattern}_h5py_fitted_{stat}"
    return df[fitted].combine_first(time) if fitted in df else time


def geometric_mean(values: pd.Series) -> float:
    return float(np.exp(np.log(values).mean()))
