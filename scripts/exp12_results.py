"""
Compile the write stats and read results of one modality and stage in one tab-separated table,
one row per test file.

    python scripts/exp12_results.py {ecephys,ophys} <results.tsv> [--stage 1]

The files and reads come from the read schedule (exp12_read_schedule.py): each test file read in
the stage is a row, and each read of the stage (pattern, read path, and cache) is a group of
columns. A row has:

    label, config_id, stage, chunks, codec, level, shuffle
                        the configuration (exp12_configs.py); stage is the stage that wrote the
                        file, and the unchunked baseline has chunks "contiguous"
    compression_ratio, file_bytes, data_storage_bytes, t_write_s, t_series_s, cpu_series_s,
    cpu_source_read_s, t_fsync_s, t_verify_s
                        from the write stats file (exp12_write_stats.py)
    cpu_write_s         cpu_series_s - cpu_source_read_s, the CPU time of compressing and writing
                        the series without reading the source
    <pattern>_<path>_<cache>_wall_s, _cpu_s
                        median over completed units of the unit wall and CPU time
                        (exp12_read_results.py): a whole pass through the window for e1, e2, o1,
                        and o2, and one sample for e3, e4, o3, and o4
    <pattern>_<path>_<cache>_units
                        units completed
    <pattern>_<path>_<cache>_truncated
                        whether the read stopped early, so its units are a right-censored sample

A read the file does not get in the stage leaves its columns empty. Reads in the schedule without a
result file, and test files without a write stats file, are listed on stderr.
"""

import argparse
import csv
from pathlib import Path
import sys

from exp12_configs import DATASETS, config_table_path, load_configs
from exp12_read_patterns import CACHE_LABELS, READ_PATHS, modality_patterns
from exp12_read_results import summarize
from exp12_read_schedule import UNCHUNKED, load_schedule
from exp12_write_schedule import MODALITIES

REPO = Path(__file__).resolve().parents[1]
READ_OUTPUT_DIR = REPO / "read_output"
WRITE_OUTPUT_DIR = REPO / "write_output"

CONFIG_COLUMNS = ("label", "config_id", "stage", "chunks", "codec", "level", "shuffle")
WRITE_COLUMNS = (
    "compression_ratio", "file_bytes", "data_storage_bytes", "t_write_s", "t_series_s", "cpu_series_s",
    "cpu_source_read_s", "t_fsync_s", "t_verify_s",
)
READ_STATS = (("wall_s", "wall_s_median"), ("cpu_s", "cpu_s_median"), ("units", "units_completed"),
              ("truncated", "truncated"))


def file_configs(modality: str) -> dict[tuple[str, str], dict[str, object]]:
    """The configuration columns of every test file of the modality, by (label, config_id), in
    table order with the unchunked baseline first."""
    configs = {}
    for label in DATASETS:
        if label.rstrip("0123456789") != modality:
            continue
        configs[label, UNCHUNKED] = dict(label=label, config_id=UNCHUNKED, stage=1, chunks="contiguous",
                                         codec="none", level="-", shuffle="none")
        for config in load_configs(config_table_path(label)):
            configs[label, config.config_id] = dict(
                label=label, config_id=config.config_id, stage=config.stage,
                chunks=",".join(str(n) for n in config.chunks), codec=config.codec,
                level="-" if config.level is None else config.level, shuffle=config.shuffle)
    return configs


def write_stats(label: str, config_id: str) -> dict[str, object] | None:
    path = WRITE_OUTPUT_DIR / f"stats_{label}_{config_id}.tsv"
    if not path.exists():
        return None
    with open(path, newline="") as f:
        stats = next(csv.DictReader(f, delimiter="\t"))
    row = {key: stats[key] for key in WRITE_COLUMNS}
    row["cpu_write_s"] = f"{float(stats['cpu_series_s']) - float(stats['cpu_source_read_s']):.4f}"
    return row


def main() -> None:
    parser = argparse.ArgumentParser(description="Compile the exp12 write stats and read results per test file.")
    parser.add_argument("modality", choices=MODALITIES)
    parser.add_argument("results", type=Path, help="output table")
    parser.add_argument("--stage", type=int, choices=(1, 2), default=1, help="read stage (default 1)")
    args = parser.parse_args()

    tasks = [t for t in load_schedule() if t.modality == args.modality and t.stage == args.stage]
    if not tasks:
        raise SystemExit(f"No stage {args.stage} {args.modality} reads in the schedule")
    scheduled = {(t.pattern, t.path, t.cache) for t in tasks}
    read_keys = [(p.name, path, cache) for p in modality_patterns(args.modality) for path in READ_PATHS
                 for cache in CACHE_LABELS if (p.name, path, cache) in scheduled]
    read_columns = tuple(f"{p}_{path}_{cache}_{stat}" for p, path, cache in read_keys for stat, _ in READ_STATS)

    configs = file_configs(args.modality)
    files = {(t.label, t.config_id) for t in tasks}
    rows = {key: dict(configs[key]) for key in configs if key in files}
    for key, row in rows.items():
        stats = write_stats(*key)
        if stats is None:
            print(f"No write stats for {key[0]} {key[1]}", file=sys.stderr)
        else:
            row.update(stats)

    missing = 0
    for t in tasks:
        path = READ_OUTPUT_DIR / f"{t.name}.h5"
        try:
            result = summarize(path)
        except (OSError, KeyError) as e:
            print(f"No read result for {t.name}: {e}", file=sys.stderr)
            missing += 1
            continue
        prefix = f"{t.pattern}_{t.path}_{t.cache}"
        for stat, source in READ_STATS:
            rows[t.label, t.config_id][f"{prefix}_{stat}"] = result[source]

    with open(args.results, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CONFIG_COLUMNS + WRITE_COLUMNS + ("cpu_write_s",) + read_columns,
                                delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows.values())
    print(f"Wrote {len(rows)} files and {len(tasks) - missing} of {len(tasks)} reads to {args.results}")


if __name__ == "__main__":
    main()
