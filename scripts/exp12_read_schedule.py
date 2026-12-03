"""
The order in which the reads run.

Every read, one test file read with one pattern, read path, and chunk cache setting (see
exp12_read_patterns.py), is a task in scripts/exp12_read_schedule.tsv, with these columns:

    task       task number, the order in which exp12_submit_reads.py submits them
    stage      read stage, 1 or 2
    label      dataset label, for example ecephys1
    row        row of the dataset's config table (see exp12_configs.py), or - for unchunked
    config_id  configuration, or unchunked
    pattern    read pattern, for example e1
    path       read path, h5py or b2h5py
    cache      chunk cache setting, 1mib, 8mib, 32mib, or fitted

Stage 1 reads every stage 1 configuration and the unchunked file of each dataset. Stage 2 reads
the stage 2 configurations and reads again the stage 1 configurations they are compared with,
with every read of stage 1: the unchunked file, every stage 1 configuration on the shapes outside
the codec sweep (no compression, gzip 4, and the library defaults), and on the codec sweep shapes,
the configurations with no compression, gzip 4, or a stage 2 setting. Every comparison between
codec settings on one shape, and between shapes at one codec setting, then comes from the same
read run, and the stage 2 settings, chosen from the stage 1 reads of the codec sweep shapes, are
also measured on those shapes in a run they were not chosen from. Stage 2 also reads every other
configuration on the codec sweep shapes once, with the read that ranks the codec settings in the
stage 2 rule (ranking_read), so the ranking that chose the stage 2 settings can be measured again
in a second run. Stage 2 has tasks only once exp12_configs.STAGE2_SETTINGS is filled in.

On the chunk shapes and patterns in FITTED_ONLY_READS, the reads that caches_for runs with every
cache setting (exp12_read_patterns.py) run with the fitted cache only, except for the settings in
FULL_CACHE_SETTINGS, which stage 1 reads with every cache. Stage 2 reads every file with every
cache that caches_for gives, except the files of the stage 2 settings outside
exp12_configs.STAGE2_ALL_CACHE_SETTINGS, which it reads without the 1 MiB and 8 MiB caches.

The tasks of each stage are in a random order with a fixed seed, and the stage 2 tasks follow the
stage 1 tasks, so adding stage 2 leaves every stage 1 task number unchanged. The reads running
at any one time are then a mix of datasets, configurations, patterns, read paths, and cache
settings, and the variants of one file run at unrelated times, so the Lustre server cache one
leaves warm does not favor another.

Write the schedule with:
    python scripts/exp12_read_schedule.py
"""

import csv
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from exp12_configs import (
    CODEC_SWEEP_CHUNKS, CONFIG_DIR, DATASETS, DEFAULT_CHUNKS_SETTING, STAGE2_ALL_CACHE_SETTINGS, STAGE2_SETTINGS,
    Config, config_table_path, load_configs,
)
from exp12_read_patterns import DEFAULT_CACHE, PATTERNS, caches_for, modality_patterns

SCHEDULE_PATH = CONFIG_DIR / "exp12_read_schedule.tsv"
COLUMNS = ("task", "stage", "label", "row", "config_id", "pattern", "path", "cache")
UNCHUNKED = "unchunked"
SEED = 1212

# The full-pass pattern of each modality, whose read CPU time ranks the codec settings in the stage 2
# rule (D at exp12_configs.STAGE2_SETTINGS).
RANKING_PATTERNS = {"ecephys": "e1", "ophys": "o1"}

# Patterns on codec sweep shapes whose reads with a cache smaller than one row of chunks cost too
# much to run for every codec setting. On EC1M an e1 read touches 384 chunks of 7.2 MB, one per
# channel, and a cache smaller than the row decompresses each again for every read that touches
# it, 120 times per pass: about 3.3 TB per pass, which took 3 to 3.6 hours with gzip 4. Codec
# settings are compared on these reads with the fitted cache, and the small caches are measured for
# the settings in FULL_CACHE_SETTINGS and, in stage 2, for STAGE2_ALL_CACHE_SETTINGS.
SMALL_CACHES = ("1mib", "8mib")
FITTED_ONLY_READS = {"EC1M": ("e1",)}
FULL_CACHE_SETTINGS = (("none", None, "none"), ("gzip", 4, "none"))


@dataclass(frozen=True)
class ReadTask:
    task: int
    stage: int
    label: str
    row: int | None
    config_id: str
    pattern: str
    path: str
    cache: str

    @property
    def modality(self) -> str:
        """ecephys or ophys, the dataset label without its number."""
        return self.label.rstrip("0123456789")

    @property
    def name(self) -> str:
        """Name of the task's outputs and logs."""
        return f"{self.label}_{self.config_id}_{self.pattern}_{self.path}_{self.cache}_s{self.stage}"


def chunk_label(config_id: str) -> str:
    return config_id.split("-")[0]


def file_reads(label: str, row: int | None, config: Config | None,
               fitted_only: tuple[str, ...] = (), small_caches: bool = True) -> list[tuple]:
    """(label, row, config_id, pattern, path, cache) of the reads of one test file.

    The reads of the patterns in fitted_only that caches_for runs with the fitted cache and others
    run with the fitted cache only. Without small_caches, no read runs with a cache in SMALL_CACHES.
    """
    modality = label.rstrip("0123456789")
    chunks = None if config is None else config.chunks
    paths = ["h5py"]
    if config is not None and config.codec.startswith("blosc2"):
        paths.append("b2h5py")
    config_id = UNCHUNKED if config is None else config.config_id
    reads = []
    for pattern in modality_patterns(modality):
        for path in paths:
            settings = caches_for(pattern, path, chunks)
            if pattern.name in fitted_only and "fitted" in settings:
                settings = ("fitted",)
            if not small_caches:
                settings = tuple(c for c in settings if c not in SMALL_CACHES)
            for cache in settings:
                reads.append((label, row, config_id, pattern.name, path, cache))
    return reads


def ranking_read(label: str, row: int, config: Config) -> tuple:
    """(label, row, config_id, pattern, path, cache) of the read whose CPU time is D in the stage 2
    rule: the full-pass pattern through h5py, with the fitted cache where caches_for runs the
    pattern with it on this chunk shape, and 32 MiB otherwise, so each chunk is decompressed once."""
    pattern = PATTERNS[RANKING_PATTERNS[label.rstrip("0123456789")]]
    cache = "fitted" if "fitted" in caches_for(pattern, "h5py", config.chunks) else DEFAULT_CACHE
    return (label, row, config.config_id, pattern.name, "h5py", cache)


def read_in_stage2(config: Config, prefix: str) -> bool:
    """Whether the stage 2 reads include this configuration (see the module docstring)."""
    if config.stage == 2 or chunk_label(config.config_id) not in CODEC_SWEEP_CHUNKS[prefix]:
        return True
    baselines = [("none", None, "none"), (*DEFAULT_CHUNKS_SETTING, "none")]
    return (config.codec, config.level, config.shuffle) in baselines + STAGE2_SETTINGS[prefix]


def build_schedule() -> list[ReadTask]:
    reads: dict[int, list[tuple]] = {1: [], 2: []}
    has_stage2 = False
    for label, spec in DATASETS.items():
        reads[1] += file_reads(label, None, None)
        reads[2] += file_reads(label, None, None)
        for row, config in enumerate(load_configs(config_table_path(label)), start=1):
            has_stage2 |= config.stage == 2
            setting = (config.codec, config.level, config.shuffle)
            restricted = () if setting in FULL_CACHE_SETTINGS else FITTED_ONLY_READS.get(
                chunk_label(config.config_id), ())
            if config.stage == 1:
                reads[1] += file_reads(label, row, config, restricted)
            if read_in_stage2(config, spec["prefix"]):
                prefix = spec["prefix"]
                small = setting not in STAGE2_SETTINGS[prefix] or setting in STAGE2_ALL_CACHE_SETTINGS[prefix]
                reads[2] += file_reads(label, row, config, small_caches=small)
            else:
                reads[2].append(ranking_read(label, row, config))
    if not has_stage2:
        reads[2] = []

    tasks: list[ReadTask] = []
    for stage in (1, 2):
        order = np.random.default_rng([SEED, stage]).permutation(len(reads[stage]))
        tasks += [ReadTask(len(tasks) + n, stage, *reads[stage][i]) for n, i in enumerate(order, start=1)]
    return tasks


def write_schedule(path: Path, tasks: list[ReadTask]) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f, delimiter="\t", lineterminator="\n")
        writer.writerow(COLUMNS)
        for t in tasks:
            writer.writerow([t.task, t.stage, t.label, "-" if t.row is None else t.row, t.config_id,
                             t.pattern, t.path, t.cache])


def load_schedule(path: Path = SCHEDULE_PATH) -> list[ReadTask]:
    with open(path, newline="") as f:
        rows = list(csv.reader(f, delimiter="\t"))
    if tuple(rows[0]) != COLUMNS:
        raise ValueError(f"{path}: expected header {COLUMNS}, got {tuple(rows[0])}")
    return [
        ReadTask(int(task), int(stage), label, None if row == "-" else int(row), config_id, pattern, path_,
                 cache)
        for task, stage, label, row, config_id, pattern, path_, cache in rows[1:]
    ]


def main() -> None:
    tasks = build_schedule()
    write_schedule(SCHEDULE_PATH, tasks)
    counts = {stage: sum(t.stage == stage for t in tasks) for stage in (1, 2)}
    print(f"Wrote {len(tasks)} tasks ({counts[1]} stage 1, {counts[2]} stage 2) to {SCHEDULE_PATH}")


if __name__ == "__main__":
    main()
