# TODO

## Validation subset for the final recommendations

**When:** after the main read results are summarized and the recommended configurations are drafted.

**Goal:** check that the recommendations hold outside the conditions of the main runs (shared lr7 nodes, Lustre scratch, one core per task), so the paper can say which conclusions depend on the storage and which do not.

**Configurations** (per dataset, about 15 to 20, from the existing config tables and write outputs):

- The recommended configuration for each access pattern, and the runner-up.
- The uncompressed baselines: `<label>_unchunked.nwb`, plus EC384M-none and OCframeM-none.
- The library default chunk shapes: ECh5py-gzip4, EChdmf-gzip4, ECneuroconv-gzip4, OCh5py-gzip4, OChdmf-gzip4, and OCneuroconv-gzip4.
- One configuration each where chunk shape and access pattern are mismatched, for example EC32L for E1 and OCframeL for O4, as a check that the large effects reproduce.

**Conditions** (each run with the same read scripts, recording wall time and CPU time):

1. Exclusive lr7 nodes (`#SBATCH --exclusive`), reading the same files from Lustre. Compares against the shared-node runs to measure noise from other jobs on the node.
2. Node-local disk: copy the files to the node's local scratch inside the job, then read them there. Separates storage latency and bandwidth from decompression cost.
3. Repeats separated in time: run each repeat as its own job, a few hours apart, with the configurations in a random order within each job.
4. Optional: blosc2 with more than one core (`--cpus-per-task=4` and `--cpus-per-task=8`), since blosc2 decompresses in parallel when it has cores.

**Analysis:**

- Rank correlation of configurations between each condition and the main runs, per access pattern.
- The wall time minus CPU time split per configuration under each condition.
- For each recommendation, whether it holds under every condition, and if not, which condition changes it.

## Stage 2

**When:** now. The stage 1 reads passed their checks, the picks are in `STAGE2_SETTINGS` and `STAGE2_ALL_CACHE_SETTINGS`, and the config tables and schedules hold the stage 2 tasks (192 writes, 4,179 reads). The commands are in the README, under "Stage 2".

- Pull the regenerated tables on the cluster.
- Submit the stage 2 write smoke test (pick 3 and the gzip pick on EC1L and OCtile16L), then the rest of the stage 2 writes.
- Submit the stage 2 read smoke test (a Blosc2 pick through b2h5py on EC1L and OCtile16L, whose SHA-256 check holds 9.2 and 16.7 GB blocks; pick 1 on EC1L with E1 at 1 MiB; the gzip pick on EC1L with E1 at 32 MiB; the unchunked file), check run times, stop reasons, and memory, then the rest of the stage 2 reads (`--stage 2`). The read schedule's stage 2 holds the stage 2 configurations; every read of stage 1 again for the unchunked files, the stage 1 configurations on the non-sweep shapes (no compression and gzip 4), the library defaults, and on the codec sweep shapes no compression, gzip 4, and the stage 2 settings; and one ranking read (E1 or O1 at the cache of the stage 2 rule) of every other configuration on the codec sweep shapes, in one random order. No compression, gzip 4, and pick 1 are read with every chunk cache (so E1 on EC1M includes their 1, 8, and 32 MiB reads), and the other stage 2 settings without the 1 MiB and 8 MiB caches.

## Before the writes

- Check that `write_output/` has no Lustre layout of its own (`lfs getstripe -d write_output`), so the test files get the scratch filesystem's default layout described in the README.

## Beyond the paper

**When:** after the paper's recommendations are settled.

- A tool that estimates the best compression and chunking for a given source dataset: from a sample of the data and the analyses it will serve, it measures compression ratio and write and read cost for the candidate settings (as `exp12_window_check.py` does for compression ratio) and recommends a configuration, with the reasoning of the paper's recommendations.
- A website with the latest benchmark results, linking to the scripts on GitHub, updated each year with new versions of the software (HDF5, h5py, hdf5plugin, python-blosc2, b2h5py, PyNWB). The Blosc2 check showed that a new python-blosc2 release can change b2h5py's read time by more than 20 times, so results need a date and the software versions next to them.
