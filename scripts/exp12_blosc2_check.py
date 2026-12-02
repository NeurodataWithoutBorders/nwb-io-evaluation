"""
Time whole-window reads of a few test files through h5py and through b2h5py, to compare software
environments on the same files.

    python scripts/exp12_blosc2_check.py <output.tsv> <file.nwb> [<file.nwb> ...] [--repeats N]

Each file is read as in E1: the whole ElectricalSeries in batches of 30,000 samples across all
channels. The file is opened with h5py directly, with the 32 MiB chunk cache that PyNWB sets, so
files written with a newer PyNWB can be read in an environment with an older one. Files compressed
with Blosc2 are read through h5py (the HDF5 filter) and through b2h5py; other files through h5py
only. Before each repeat the file's pages are evicted from the client page cache. Each row of the
output is one repeat, with its wall and CPU time, the number of batches b2h5py's fast path served
(it falls back to h5py for reads it cannot serve), and the versions of the software and the number
of threads python-blosc2 uses, so outputs from different environments can be compared.
"""

import argparse
import csv
from importlib.metadata import version
import os
from pathlib import Path
import platform
import time

import b2h5py
import blosc2
import h5py
import hdf5plugin  # also enables the HDF5 compression filters
import numpy as np

SERIES = "acquisition/ElectricalSeries/data"
BATCH = 30_000
RDCC_NBYTES = 32 * 2**20

# Reads served by b2h5py's fast path. b2h5py's patched Dataset.__getitem__ calls
# b2h5py.blosc2.opt_selection_read for every read it serves itself and falls back to h5py for the
# rest, so wrapping that function counts them.
fast_reads = 0
_opt_selection_read = b2h5py.blosc2.opt_selection_read


def _counting_opt_selection_read(*args, **kwargs):
    global fast_reads
    fast_reads += 1
    return _opt_selection_read(*args, **kwargs)


b2h5py.blosc2.opt_selection_read = _counting_opt_selection_read


def evict_page_cache(path: Path) -> None:
    """Evict the file's pages from the client page cache, where posix_fadvise is available."""
    if not hasattr(os, "posix_fadvise"):
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(fd)


def is_blosc2(dataset: h5py.Dataset) -> bool:
    plist = dataset.id.get_create_plist()
    return any(plist.get_filter(i)[0] == hdf5plugin.Blosc2.filter_id for i in range(plist.get_nfilters()))


def read_pass(path: Path, read_path: str) -> tuple[float, float, int, int]:
    """Wall and CPU time of one pass through the series, the number of batches, and the number of
    them b2h5py's fast path served."""
    global fast_reads
    fast_reads = 0
    if read_path == "b2h5py":
        b2h5py.enable_fast_slicing()
    else:
        b2h5py.disable_fast_slicing()
    evict_page_cache(path)
    with h5py.File(path, "r", rdcc_nbytes=RDCC_NBYTES) as f:
        data = f[SERIES]
        wall = cpu = 0.0
        n = 0
        for start in range(0, data.shape[0], BATCH):
            w0, c0 = time.perf_counter(), time.process_time()
            _ = np.asarray(data[start:start + BATCH, :])
            cpu += time.process_time() - c0
            wall += time.perf_counter() - w0
            n += 1
    return wall, cpu, n, fast_reads


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    parser.add_argument("output", type=Path, help="output .tsv file")
    parser.add_argument("files", type=Path, nargs="+", help="test NWB files to read")
    parser.add_argument("--repeats", type=int, default=2, help="passes per file and read path")
    args = parser.parse_args()

    info = {
        "env": os.environ.get("CONDA_PREFIX", ""), "host": platform.node(),
        "cpu_affinity": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else "", "blosc2_nthreads": blosc2.nthreads,
        "hdf5": h5py.version.hdf5_version, "h5py": h5py.__version__, "hdf5plugin": hdf5plugin.version,
        "blosc2": blosc2.__version__, "b2h5py": version("b2h5py"),
    }
    print(info, flush=True)
    columns = ["file", "read_path", "repeat", "wall_s", "cpu_s", "batches", "fast_reads", *info]
    with open(args.output, "w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=columns, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        for path in args.files:
            with h5py.File(path, "r") as f:
                paths = ["h5py", "b2h5py"] if is_blosc2(f[SERIES]) else ["h5py"]
            for read_path in paths:
                for repeat in range(1, args.repeats + 1):
                    wall, cpu, n, fast = read_pass(path, read_path)
                    row = {"file": path.name, "read_path": read_path, "repeat": repeat,
                           "wall_s": f"{wall:.2f}", "cpu_s": f"{cpu:.2f}", "batches": n, "fast_reads": fast,
                           **info}
                    writer.writerow(row)
                    out.flush()
                    print(f"{path.name} {read_path} repeat {repeat}: wall {wall:.1f} s, cpu {cpu:.1f} s, "
                          f"{fast} of {n} batches through b2h5py's fast path", flush=True)


if __name__ == "__main__":
    main()
