#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
dest="${1:?Supply a fresh output folder relative to the project root}"
test ! -e "$dest"
mkdir -p "$dest"
export OPENBLAS_NUM_THREADS=1
for phase in count model index_profile profile_with_layout check; do
    python3.11 -IB "code/pvldb3_model/$phase.py" "$dest"
done
python3.11 -IB code/pvldb3_model/verify.py "$dest" --require-stages
for csv in results/pvldb3_model/*.csv; do
    cmp "$csv" "$dest/${csv##*/}"
done
