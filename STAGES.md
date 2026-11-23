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

P1 to P4 are the stage 2 picks of each modality, chosen from the stage 1 results by the rule at `STAGE2_SETTINGS` in `scripts/exp12_configs.py`:

| Pick | Rule |
|---|---|
| P1 | fastest to read: lowest full pass read CPU among settings at least as small as gzip 4 |
| P2 | smallest that reads and writes at an acceptable cost: highest compression ratio among settings that read no slower than gzip 4 and write no slower than gzip 9 |
| P3 | smallest in the HDF5 library: the P2 rule applied to gzip settings only |
| P4 | Blosc2 (or, when P1 is Blosc2, standalone lz4 or zstd): lowest full pass read CPU in that family among settings at least as small as gzip 4 |

A pick equal to gzip 4, or to another pick, adds nothing, so each modality has 1 to 4 distinct stage 2 settings.

### Ecephys

Chunk shapes in samples × channels, the same for the three datasets.

| Chunk label | Chunk shape | No compression | gzip 4 | Other 37 settings | P1 | P2 | P3 | P4 |
|---|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| EC384S | 1,250 × 384 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| **EC384M** | 10,000 × 384 | ○ | ○ | ● | ○ | ○ | ○ | ○ |
| EC384L | 30,000 × 384 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| EC64S | 7,500 × 64 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| EC64M | 60,000 × 64 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| EC64L | 180,000 × 64 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| EC32S | 15,000 × 32 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| **EC32M** | 120,000 × 32 | ○ | ○ | ● | ○ | ○ | ○ | ○ |
| EC32L | 360,000 × 32 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| EC1S | 480,000 × 1 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| **EC1M** | 3,600,000 × 1 | ○ | ○ | ● | ○ | ○ | ○ | ○ |
| EC1L | 12,000,000 × 1 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| ECh5py | ecephys1: 341,774 × 1; ecephys2: 224,216 × 1; ecephys3: 319,058 × 1 | · | ○ | · | · | · | · | · |
| EChdmf | 5,461 × 384 | · | ○ | · | · | · | · | · |
| ECneuroconv | 78,125 × 64 | · | ○ | · | · | · | · | · |
| unchunked | contiguous | ● | · | · | · | · | · | · |

Bold rows are the codec sweep shapes, where every codec setting is written in stage 1, and the P1 to P4 columns mark the stage 1 file of each pick, which stage 2 reads again. ECh5py, EChdmf, and ECneuroconv are the library default chunk shapes of h5py, hdmf, and NeuroConv for the full length recording.

### Ophys

Chunk shapes in frames × height × width. The tile shapes are the same for the three datasets; the frame shapes hold fewer frames of ophys1's larger frames.

| Chunk label | Chunk shape | No compression | gzip 4 | Other 37 settings | P1 | P2 | P3 | P4 |
|---|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| OCframeS | ophys1: 1 frame; ophys2, ophys3: 2 frames | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| **OCframeM** | ophys1: 10 frames; ophys2, ophys3: 16 frames | ○ | ○ | ● | ○ | ○ | ○ | ○ |
| OCframeL | ophys1: 20 frames; ophys2, ophys3: 40 frames | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| OCtile128S | 32 × 128 × 128 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| OCtile128M | 256 × 128 × 128 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| OCtile128L | 640 × 128 × 128 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| OCtile16S | 2,048 × 16 × 16 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| **OCtile16M** | 10,240 × 16 × 16 | ○ | ○ | ● | ○ | ○ | ○ | ○ |
| OCtile16L | 20,480 × 16 × 16 | ○ | ○ | · | ◆ | ◆ | ◆ | ◆ |
| OCh5py | ophys1: 652 × 25 × 16; ophys2: 1,981 × 8 × 16; ophys3: 1,779 × 8 × 16 | · | ○ | · | · | · | · | · |
| OChdmf | ophys1: 5 frames; ophys2, ophys3: 8 frames | · | ○ | · | · | · | · | · |
| OCneuroconv | ophys1: 12 frames; ophys2, ophys3: 19 frames | · | ○ | · | · | · | · | · |
| unchunked | contiguous | ● | · | · | · | · | · | · |

Bold rows are the codec sweep shapes, where every codec setting is written in stage 1, and the P1 to P4 columns mark the stage 1 file of each pick, which stage 2 reads again.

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
| e1 on EC1M, settings other than no compression and gzip 4 | stage 2 picks | stage 2 picks | stage 2 picks | ● | Blosc2 only |

1 MiB and 8 MiB are the h5py defaults with HDF5 1.x and 2.x, 32 MiB is what pynwb sets, and the fitted cache holds one row of chunks across the full width plus one chunk.

## Counts

| | Stage 1 | Stage 2 |
|---|---|---|
| Ecephys writes | 417 (139 per dataset: 3 × 39 sweep, 9 × 2 other shapes, 3 defaults, unchunked) | 27 per distinct pick (9 shapes × 3 datasets) |
| Ophys writes | 288 (96 per dataset: 2 × 39 sweep, 7 × 2 other shapes, 3 defaults, unchunked) | 21 per distinct pick (7 shapes × 3 datasets) |
| Ecephys reads | 3,324 | 594 reads again of stage 1 files (468 off the sweep shapes, 126 of no compression and gzip 4 on them), plus 252 per standalone codec pick or 396 per Blosc2 pick: 189 or 297 reads of its stage 2 files and 63 or 99 reads again of its stage 1 files on the sweep shapes, with every cache, including the EC1M e1 reads at 1, 8, and 32 MiB |
| Ophys reads | 3,747 | 702 reads again of stage 1 files (564 off the sweep shapes, 138 of no compression and gzip 4 on them), plus 300 per standalone codec pick or 408 per Blosc2 pick: 231 or 315 reads of its stage 2 files and 69 or 93 reads again of its stage 1 files on the sweep shapes |
| Total | 705 writes, 7,071 reads | 48 to 192 writes, 1,848 to 4,008 reads |

P3 is always gzip and P4 is in a different family from P1, so at most two picks per modality are Blosc2.

Stage 2 reads again the stage 1 files its configurations are compared with: every file of the non-sweep shapes and the library defaults, and on the codec sweep shapes, the files with no compression, gzip 4, or a stage 2 setting. Every comparison between codec settings on one shape, and between shapes at one codec setting, then comes from the same read run, the stage 2 settings are also measured on the sweep shapes in a run they were not chosen from, and the files read in both runs measure how much the timings differ between runs.
