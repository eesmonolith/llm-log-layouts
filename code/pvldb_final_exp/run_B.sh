#!/bin/bash
# usage: run_B.sh TAG   (3 independent runs, fresh server per setting)
cd "$(dirname "$0")/../.."
PY="$PWD/processed/pvldb_final_exp/venv/bin/python"
for r in 1 2 3; do "$PY" code/pvldb_final_exp/measure_fx.py --run $r --tag $1 > results/pvldb_final_exp/raw/measure_$1_run$r.log 2>&1 || echo "run $r $1 FAILED" >> results/pvldb_final_exp/raw/failures.log; done
