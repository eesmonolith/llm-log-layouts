#!/bin/bash
# 3 independent runs; each run restarts the ClickHouse server (fresh process, cold server caches, warm OS page cache).
cd "$(dirname "$0")"
PY=${PY:-python3}
for r in 1 2 3; do
  $PY measure.py --run $r > ../../results/pvldb_tier2_query/raw/measure_run$r.log 2>&1 || echo "run $r FAILED" >> ../../results/pvldb_tier2_query/raw/failures.log
done
