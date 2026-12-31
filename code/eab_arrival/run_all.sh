#!/bin/bash
# serial driver of the arrival-order study (bytes only)
cd "${EAB_ROOT:?set EAB_ROOT}"
PY="python -I code/eab_arrival/run_arrival.py"
L=results/eab/rev3/logs
$PY studychat smoke_v2 1,10,100,1000 > $L/arrival_studychat.log 2>&1
$PY wildchat smoke_v2 1,10,100,1000 > $L/arrival_wildchat_smoke.log 2>&1
$PY swe_agent smoke_v2 1,10,100,1000 > $L/arrival_swe_agent.log 2>&1
$PY swe_rebench full3g_v2 1,10,100,1000 --groups zstd,parquet,ch,model > $L/arrival_swe_rebench.log 2>&1
$PY swe_rebench full3g_v2 1,1000 --groups pg > $L/arrival_swe_rebench_pg.log 2>&1
echo done > $L/arrival_ALL_DONE
