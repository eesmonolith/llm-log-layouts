#!/bin/bash
# W8 measurements: 3 runs per log, fresh server per setting
cd "$(dirname "$0")/../.."
PY="$PWD/processed/pvldb_final_exp/venv/bin/python"
for tag in ${TAGS:-v2r0421 ohs21}; do for r in 1 2 3; do "$PY" code/pvldb_final_exp/measure_dlt.py --run $r --tag $tag --settings ${SETTINGS:-Default,B16,B128} > results/pvldb_final_exp/raw/measure_dlt_${tag}_run$r.log 2>&1 || echo "dlt $tag run $r FAILED" >> results/pvldb_final_exp/raw/failures.log; done; done
