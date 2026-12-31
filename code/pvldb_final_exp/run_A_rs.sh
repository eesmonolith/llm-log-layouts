#!/bin/bash
# A: Q2-only rerun, fresh server process per layout, identical query retried once after a restart on error (rows flagged retried)
cd "$(dirname "$0")/../.."
PY="$PWD/processed/pvldb_final_exp/venv/bin/python"
for r in ${RUNS:-1 2 3}; do "$PY" code/pvldb_final_exp/measure_fx.py --run $r --tag ohs21 --part q2 --restart-per-layout --block-size 256 > results/pvldb_final_exp/raw/measure_ohs21_bs256_rs_run$r.log 2>&1 || echo "A rs run $r FAILED" >> results/pvldb_final_exp/raw/failures.log; done
