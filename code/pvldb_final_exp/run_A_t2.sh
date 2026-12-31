#!/bin/bash
# A: Q2-only rerun with max_threads=2 (labelled variant; 6 threads gave error 241 at the 8.5 GiB server limit)
cd "$(dirname "$0")/../.."
PY="$PWD/processed/pvldb_final_exp/venv/bin/python"
for r in 1 2 3; do "$PY" code/pvldb_final_exp/measure_fx.py --run $r --tag ohs21 --part q2 --threads 2 > results/pvldb_final_exp/raw/measure_ohs21_t2_run$r.log 2>&1 || echo "A t2 run $r FAILED" >> results/pvldb_final_exp/raw/failures.log; done
