"""
Write a test file of the whole recording, not the window, for exp12_blosc2_check.py.

    python scripts/exp12_blosc2_check_write.py <raw.bin> <label> <config_id> <output.h5> [--samples N]

For example, raw_data/ecephys1.bin ecephys1 EC384M-b2lz4hc1-shuf. The file holds the whole
recording in the raw binary at acquisition/ElectricalSeries/data, the path exp12_blosc2_check.py
reads, with the chunk shape and compression of the configuration in the dataset's config table
(exp12_configs.h5dataio_kwargs), so it differs from the configuration's test file only in length.
With --samples, it holds the first N samples of the recording instead.
It is a plain HDF5 file, not an NWB file. The data are written in blocks of whole chunk time
extents, and the elapsed and CPU time of the write are printed.
"""

import argparse
from pathlib import Path
import time

import h5py
import numpy as np

from exp12_configs import DATASETS, config_table_path, h5dataio_kwargs, load_configs

SERIES = "acquisition/ElectricalSeries/data"
BLOCK_BYTES = 512 * 2**20


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    parser.add_argument("raw", type=Path, help="raw binary of the recording, samples x channels, row major")
    parser.add_argument("label", choices=[k for k in DATASETS if k.startswith("ecephys")], help="dataset label")
    parser.add_argument("config_id", help="configuration in the dataset's config table")
    parser.add_argument("output", type=Path, help="output .h5 file")
    parser.add_argument("--samples", type=int, help="write the first N samples (default: the whole recording)")
    args = parser.parse_args()

    spec = DATASETS[args.label]
    configs = {c.config_id: c for c in load_configs(config_table_path(args.label))}
    config = configs[args.config_id]
    kwargs = h5dataio_kwargs(config)
    kwargs.pop("allow_plugin_filters", None)
    n_channels = spec["full_shape"][1]
    row_bytes = np.dtype(spec["dtype"]).itemsize * n_channels
    n_rows = args.raw.stat().st_size // row_bytes
    if args.samples is None and n_rows != spec["full_shape"][0]:
        raise SystemExit(f"{args.raw} holds {n_rows} samples, expected {spec['full_shape'][0]}")
    source = np.memmap(args.raw, dtype=spec["dtype"], mode="r", shape=(n_rows, n_channels))
    source = source[:args.samples] if args.samples else source

    extent = config.chunks[0]
    block = max(1, BLOCK_BYTES // (row_bytes * extent)) * extent
    start_wall, start_cpu = time.perf_counter(), time.process_time()
    with h5py.File(args.output, "w") as f:
        data = f.create_dataset(SERIES, shape=source.shape, dtype=source.dtype, **kwargs)
        for start in range(0, source.shape[0], block):
            data[start:start + block] = source[start:start + block]
    wall, cpu = time.perf_counter() - start_wall, time.process_time() - start_cpu
    size = args.output.stat().st_size
    print(f"Wrote {args.output}: {source.shape[0]:,} samples, {size / 1e9:.1f} GB, "
          f"compression ratio {source.nbytes / size:.2f}, wall {wall / 60:.1f} min, cpu {cpu / 60:.1f} min")


if __name__ == "__main__":
    main()
