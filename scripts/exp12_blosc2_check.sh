#!/bin/bash
#SBATCH --qos=lr_normal
#SBATCH --account=pc_rlyneuro
#SBATCH --time=12:00:00
#SBATCH --nodes=1
#SBATCH --partition=lr7
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=1
#SBATCH --mem-per-cpu=32G
#SBATCH --export=NONE
#
# Run exp12_blosc2_check.py in one conda environment, on one core like the read benchmark:
#
#     sbatch --job-name=blosc2_check_new --output=read_logs/blosc2_check_new-%j.log \
#         scripts/exp12_blosc2_check.sh ~/envs/nwbio read_output/blosc2_check_new.tsv [<file> ...]
#
# Without files, it reads the gzip 4 and Blosc2 lz4hc 1 and 9 (byte shuffle) test files of ecephys1
# on EC384M, whose chunks line up with the 1-second batches, and EC32M, whose chunks span four
# batches.

source ~/.bashrc
conda activate "$1"

set -euo pipefail

cd "$SCRATCH/nwb-io-evaluation"

FILES=("${@:3}")
if [ ${#FILES[@]} -eq 0 ]; then
    for SHAPE in EC384M EC32M; do
        for SETTING in gzip4 b2lz4hc1-shuf b2lz4hc9-shuf; do
            FILES+=("write_output/ecephys1_${SHAPE}-${SETTING}.nwb")
        done
    done
fi

PYTHON=$(which python)  # Capture the full python path
echo "Running: srun --export=ALL $PYTHON scripts/exp12_blosc2_check.py $2 ${FILES[*]}"
srun --export=ALL "$PYTHON" scripts/exp12_blosc2_check.py "$2" "${FILES[@]}"
