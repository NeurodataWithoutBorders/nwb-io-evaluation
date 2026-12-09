# Experiment 12 stages

What the chunking and compression benchmark writes and reads in each stage. The configurations are defined in `scripts/exp12_configs.py`, the read patterns and caches in `scripts/exp12_read_patterns.py`, and the reads of each stage in `scripts/exp12_read_schedule.py`.

## Datasets

Each test file holds a window taken from the middle of one recording (`scripts/exp12_window.py`).

| Dataset | Window | Element | Window size |
|---|---|---|---|
| ecephys1, ecephys2, ecephys3 | 36,000,000 samples × 384 channels | int16 | 27.6 GB |
| ophys1 | 40,960 frames × 796 × 512 pixels | uint16 | 33.4 GB |
| ophys2, ophys3 | 40,960 frames × 512 × 512 pixels | uint16 | 21.5 GB |

## Codec settings

39 settings, each written in stage 1 on the codec sweep shapes.

| Family | Settings | Count |
|---|---|---|
| None | no compression | 1 |
| gzip | levels 1, 4, 6, 9; each with and without HDF5 shuffle | 8 |
| lzf | with and without HDF5 shuffle | 2 |
| lz4 | with and without HDF5 shuffle | 2 |
| zstd | levels 3, 11, 22; each with and without HDF5 shuffle | 6 |
| Blosc2 blosclz | levels 1, 9; each with Blosc2 shuffle and with bitshuffle | 4 |
| Blosc2 lz4 | levels 1, 9; each with shuffle and with bitshuffle | 4 |
| Blosc2 lz4hc | levels 1, 5, 9; each with shuffle and with bitshuffle | 6 |
| Blosc2 zstd | levels 2, 6, 9; each with shuffle and with bitshuffle | 6 |

## Writes

Legend: ● written in stage 1, ◆ written in stage 2, ○ written in stage 1 and read again in stage 2, · not written.

P1 to P6 are the stage 2 picks of each modality, chosen by the rule at `STAGE2_SETTINGS` in `scripts/exp12_configs.py` (applied by `scripts/exp12_stage2_picks.py`) from the stage 1 writes and from two runs of reads of the codec sweep shapes: the stage 1 reads, and the ranking reads of a first stage 2 run, kept as `results/exp12_<modality>_stage2_selection.tsv`. The full pass read CPU of each setting is the geometric mean of the two runs. Every rule considers only settings whose every file compresses within 6 seconds of CPU time per second of recording.

| Pick | Rule |
|---|---|
| P1 | fastest to read: among settings at least as small as gzip 4 (within the 1% tie) whose full pass read CPU is within 10% of the lowest, the highest compression ratio. Differences in read CPU under about 8% are within the variation between the two runs. |
| P2 | smallest that reads no slower than gzip 4 and compresses as fast as it records: highest compression ratio among settings that read no slower than gzip 4 and whose every file compresses within 1 second of CPU time per second of recording |
| P3 | smallest that compresses fast enough: highest compression ratio among all settings within the write limit, so a recording of 2 probe-hours compressed on one core is ready overnight |
| P4 to P6 | the P1 to P3 rules applied to gzip settings only, which need no plugin |

A pick equal to gzip 4, or to another pick, adds nothing, so each modality has 1 to 6 distinct stage 2 settings.

The picks, from `scripts/exp12_stage2_picks.py` (`results/exp12_stage2_picks.tsv`), are in `STAGE2_SETTINGS`, with P1 in `STAGE2_ALL_CACHE_SETTINGS`:

| Pick | Ecephys | Ophys |
|---|---|---|
| P1 | Blosc2 lz4hc 5, bitshuffle | Blosc2 lz4hc 5, bitshuffle |
| P2 | Blosc2 zstd 6, bitshuffle | Blosc2 zstd 6, bitshuffle |
| P3 | Blosc2 zstd 9, bitshuffle | Blosc2 zstd 9, shuffle |
| P4 | gzip 4, HDF5 shuffle | gzip 6, HDF5 shuffle |
| P5 | gzip 4 (adds nothing) | gzip 6, HDF5 shuffle |
| P6 | gzip 6, HDF5 shuffle | gzip 6, HDF5 shuffle |

Compression ratio and read CPU are averages over the sweep files (geometric mean of each file's ratio to gzip 4 on the same file), so a pick can be larger or slower than gzip 4 on some files. The write limits of P2 and P3 hold for every file. They count the CPU time of writing the series, compression included, per second of recording.

### Ecephys

Chunk shapes in samples × channels, the same for the three datasets.

| Chunk label | Chunk shape | No compression | gzip 4 | Other 37 settings | P1 | P2 | P3 | P4 | P5 | P6 |
|---|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| EC384S | 1,250 × 384 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| **EC384M** | 10,000 × 384 | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ |
| EC384L | 30,000 × 384 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| EC64S | 7,500 × 64 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| EC64M | 60,000 × 64 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| EC64L | 180,000 × 64 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| EC32S | 15,000 × 32 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| **EC32M** | 120,000 × 32 | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ |
| EC32L | 360,000 × 32 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| EC1S | 480,000 × 1 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| **EC1M** | 3,600,000 × 1 | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ |
| EC1L | 12,000,000 × 1 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| ECh5py | ecephys1: 341,774 × 1; ecephys2: 224,216 × 1; ecephys3: 319,058 × 1 | · | ○ | · | · | · | · | · | · | · |
| EChdmf | 5,461 × 384 | · | ○ | · | · | · | · | · | · | · |
| ECneuroconv | 78,125 × 64 | · | ○ | · | · | · | · | · | · | · |
| unchunked | contiguous | ○ | · | · | · | · | · | · | · | · |

Bold rows are the codec sweep shapes, where every codec setting is written in stage 1 and read again in stage 2: the other 37 settings with the ranking read only, and no compression, gzip 4, and the picks (the P1 to P6 columns) with every read. ECh5py, EChdmf, and ECneuroconv are the library default chunk shapes of h5py, hdmf, and NeuroConv for the full length recording.

### Ophys

Chunk shapes in frames × height × width. The tile shapes are the same for the three datasets; the frame shapes hold fewer frames of ophys1's larger frames.

| Chunk label | Chunk shape | No compression | gzip 4 | Other 37 settings | P1 | P2 | P3 | P4 | P5 | P6 |
|---|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| OCframeS | ophys1: 1 frame; ophys2, ophys3: 2 frames | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| **OCframeM** | ophys1: 10 frames; ophys2, ophys3: 16 frames | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ |
| OCframeL | ophys1: 20 frames; ophys2, ophys3: 40 frames | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| OCtile128S | 32 × 128 × 128 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| OCtile128M | 256 × 128 × 128 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| OCtile128L | 640 × 128 × 128 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| OCtile16S | 2,048 × 16 × 16 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| **OCtile16M** | 10,240 × 16 × 16 | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ○ |
| OCtile16L | 20,480 × 16 × 16 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ | ◆ | ◆ |
| OCh5py | ophys1: 652 × 25 × 16; ophys2: 1,981 × 8 × 16; ophys3: 1,779 × 8 × 16 | · | ○ | · | · | · | · | · | · | · |
| OChdmf | ophys1: 5 frames; ophys2, ophys3: 8 frames | · | ○ | · | · | · | · | · | · | · |
| OCneuroconv | ophys1: 12 frames; ophys2, ophys3: 19 frames | · | ○ | · | · | · | · | · | · | · |
| unchunked | contiguous | ○ | · | · | · | · | · | · | · | · |

Bold rows are the codec sweep shapes, where every codec setting is written in stage 1 and read again in stage 2: the other 37 settings with the ranking read only, and no compression, gzip 4, and the picks (the P1 to P6 columns) with every read.

## Reads

Each read task reads one test file with one pattern, one read path, and one chunk cache setting.

| Pattern | Modality | What each unit reads | Units |
|---|---|---|---|
| e1 | ecephys | the window in 30,000 sample batches, all channels | 10 repeats |
| e2 | ecephys | the window in 3,000,000 sample batches, all channels | 10 repeats |
| e3 | ecephys | 20 batches of 15,000 samples at random times, all channels | 50 samples |
| e4 | ecephys | 30,000 samples of 32 channels at a random time and channel | 50 samples |
| o1 | ophys | the window in 500 frame batches, whole frames | 10 repeats |
| o2 | ophys | the window in 5,000 frame batches, whole frames | 10 repeats |
| o3 | ophys | one whole frame at a random time | 50 samples |
| o4 | ophys | a 16 × 16 pixel patch at a random position through the window, in 500 frame batches | 50 samples |

Read paths and caches of each file:

| Reads | h5py, 1 MiB | h5py, 8 MiB | h5py, 32 MiB | h5py, fitted | b2h5py, 32 MiB |
|---|:-:|:-:|:-:|:-:|:-:|
| e1, e2, o1, o2, o4 whose batches cut across chunks | ● | ● | ● | ● | Blosc2 only |
| e1, e2, o1, o2, o4 whose batches align with chunks, and the unchunked file | · | · | ● | · | Blosc2 only |
| e3, e4, o3 | · | · | ● | · | Blosc2 only |
| e1 on EC1M, settings other than no compression and gzip 4 | P1 in stage 2 | P1 in stage 2 | stage 2 picks | ● | Blosc2 only |

1 MiB and 8 MiB are the h5py defaults with HDF5 1.x and 2.x, 32 MiB is what pynwb sets, and the fitted cache holds one row of chunks across the full width plus one chunk.

In stage 2, the files of the stage 2 picks other than P1 (`STAGE2_ALL_CACHE_SETTINGS` in `scripts/exp12_configs.py`) are read without the 1 MiB and 8 MiB caches. No compression, gzip 4, and P1 keep every cache, so the small caches measure how much a fast codec reduces the cost of decompressing chunks again.

## Counts

| | Stage 1 | Stage 2 |
|---|---|---|
| Ecephys writes | 417 (139 per dataset: 3 × 39 sweep, 9 × 2 other shapes, 3 defaults, unchunked) | 27 per distinct pick (9 shapes × 3 datasets) |
| Ophys writes | 288 (96 per dataset: 2 × 39 sweep, 7 × 2 other shapes, 3 defaults, unchunked) | 21 per distinct pick (7 shapes × 3 datasets) |
| Ecephys reads | 3,324 | 939 reads again of stage 1 files: 594 with every read of stage 1 (468 off the sweep shapes, 126 of no compression and gzip 4 on them), 12 of the unchunked files, and 333 ranking reads (e1 at the cache of the stage 2 rule) of the 37 other settings on the sweep shapes. Each distinct pick adds the reads of its stage 2 files and replaces its 9 ranking reads with every read of its stage 1 files on the sweep shapes: P1, with every cache (including the EC1M e1 reads at 1, 8, and 32 MiB), adds 243 for a standalone codec or 387 for Blosc2 (189 or 297 reads of its stage 2 files, 63 or 99 of its stage 1 files, less 9); any other pick, without the 1 MiB and 8 MiB caches, adds 171 or 315 (135 or 243, 45 or 81, less 9) |
| Ophys reads | 3,747 | 936 reads again of stage 1 files: 702 with every read of stage 1 (564 off the sweep shapes, 138 of no compression and gzip 4 on them), 12 of the unchunked files, and 222 ranking reads (o1 at the cache of the stage 2 rule) of the 37 other settings on the sweep shapes. P1 adds 294 for a standalone codec or 402 for Blosc2 (231 or 315, 69 or 93, less 6); any other pick adds 166 or 274 (133 or 217, 39 or 63, less 6) |
| Total | 705 writes, 7,071 reads | 48 to 288 writes, 2,212 to 4,853 reads, depending on the picks; with the picks above, 219 writes (135 ecephys, 84 ophys) and 4,350 reads (2,298 ecephys, 2,052 ophys) |

P4 to P6 are always gzip, so at most three picks per modality are Blosc2.

Stage 2 reads again, with every read of stage 1, the stage 1 files its configurations are compared with: the unchunked files, every file of the non-sweep shapes and the library defaults, and on the codec sweep shapes, the files with no compression, gzip 4, or a stage 2 setting. Every comparison between codec settings on one shape, and between shapes at one codec setting, then comes from the same read run, and the stage 2 settings are also measured on the sweep shapes in a run they were not chosen from. Stage 2 also reads every other file of the sweep shapes once, with the read whose CPU time ranks the settings in the stage 2 rule (e1 or o1 through h5py, with the fitted cache where the pattern runs with it and 32 MiB otherwise). The ranking that chose the stage 2 settings is then measured again in a run it was not chosen from, and the files read in both runs measure how much the timings differ between runs. The picks themselves came from the stage 1 reads and the ranking reads of a first stage 2 run; the stage 2 results come from a second, complete stage 2 run with these picks.
