#!/bin/bash
#SBATCH --qos=lr_normal
#SBATCH --account=pc_rlyneuro
#SBATCH --time=24:00:00
#SBATCH --nodes=1
#SBATCH --partition=lr7
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=1
#SBATCH --mem-per-cpu=32G
#SBATCH --export=NONE
#
# Write a test file of the whole ecephys1 recording for one configuration, with
# exp12_blosc2_check_write.py, in the benchmark's environment and on one core:
#
#     sbatch --job-name=blosc2_check_write --output=write_logs/blosc2_check_write-%j.log \
#         scripts/exp12_blosc2_check_write.sh EC384M-b2lz4hc1-shuf [--samples N]
#
# The file is write_output/blosc2_check/ecephys1_<config_id>_full.h5 (or _<N>.h5 with --samples).

source ~/.bashrc
conda activate ~/envs/nwbio

set -euo pipefail

cd "$SCRATCH/nwb-io-evaluation"
mkdir -p write_output/blosc2_check

PYTHON=$(which python)  # Capture the full python path
SUFFIX=full
if [ "${2:-}" = "--samples" ]; then SUFFIX="$3"; fi
OUTPUT="write_output/blosc2_check/ecephys1_$1_${SUFFIX}.h5"
echo "Running: srun --export=ALL $PYTHON scripts/exp12_blosc2_check_write.py raw_data/ecephys1.bin ecephys1 $1 $OUTPUT ${*:2}"
srun --export=ALL "$PYTHON" scripts/exp12_blosc2_check_write.py raw_data/ecephys1.bin ecephys1 "$1" "$OUTPUT" "${@:2}"
