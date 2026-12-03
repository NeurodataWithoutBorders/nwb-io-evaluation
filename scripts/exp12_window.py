"""
Contiguous time windows taken from the middle of each source recording.

The write scripts that build test NWB files from the raw binary and TIFF data all take their
data from these windows, so the unchunked baseline and every chunking and compression
configuration of a dataset hold the same samples. Each window length is a whole number of chunk
time extents for the EC and OC chunk shapes (exp12_configs.py) and for the hdmf default ophys shapes.
The h5py chunk guesses, the hdmf default ecephys shape, and the NeuroConv default shapes do not
divide the window, so those datasets end in a chunk that is partly filled along time.
"""

from typing import Any

# 20 min at 30 kHz (19.999 min for ecephys3, which records at 30001.065 Hz). Divisible by the
# time extent of every ecephys chunk shape (1,250 to 360,000 samples).
ECEPHYS_WINDOW_SAMPLES = 36_000_000

# 2^13 x 5 frames: 45.5 min for ophys1 at 15 Hz, 22.7 min for ophys2 and ophys3 at 30.075 Hz.
# Divisible by the time extent of every ophys chunk shape (1 to 20,480 frames).
OPHYS_WINDOW_FRAMES = 40_960

# Sampling rate of each source recording, in samples or frames per second, from the dataset notes in
# the README.
RATES_HZ = {
    "ecephys1": 30000.0, "ecephys2": 30000.0, "ecephys3": 30001.065,
    "ophys1": 15.0, "ophys2": 30.075, "ophys3": 30.075,
}


def window_seconds(label: str) -> float:
    """Duration of the dataset's window, in seconds of recording."""
    samples = ECEPHYS_WINDOW_SAMPLES if label.startswith("ecephys") else OPHYS_WINDOW_FRAMES
    return samples / RATES_HZ[label]


def centered_window(n_total: int, n_window: int) -> tuple[int, int]:
    """Return (start, stop) of the n_window samples centered in a series of n_total samples."""
    if n_window > n_total:
        raise ValueError(f"Window of {n_window} samples is longer than the series ({n_total} samples)")
    start = (n_total - n_window) // 2
    return start, start + n_window


def windowed_timing(series: Any, start: int, stop: int) -> dict[str, Any]:
    """Timing arguments for a TimeSeries holding samples start:stop of the given series.

    A series with timestamps keeps the timestamps of the window. A series with a starting time
    and rate keeps its rate, and its starting time moves to the first sample of the window, so
    the window stays aligned with the rest of the file (trials, behavior, other series).
    """
    if series.timestamps is not None:
        return {"starting_time": None, "rate": None, "timestamps": series.timestamps[start:stop]}
    return {
        "starting_time": series.starting_time + start / series.rate,
        "rate": series.rate,
        "timestamps": None,
    }
