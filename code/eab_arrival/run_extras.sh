#!/bin/bash
# extras after the timing runs: WildChat 3 GB and the 1,200-session SWE-rebench subset (N = 1000 without capping)
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev3/logs
while [ ! -f $L/b_ALL_DONE ]; do sleep 30; done
PY="python -I code/eab_arrival/run_arrival.py"
$PY wildchat full3g_v2 1,10,100,1000 --groups zstd,parquet,model > $L/arrival_wildchat_3g.log 2>&1
python -I code/eabcli.py rev3_stage4x > $L/arrival_stage4x.log 2>&1
$PY swe_rebench scale_4x 1,1000 --groups zstd,parquet,model > $L/arrival_swe_4x.log 2>&1
echo done > $L/arrival_EXTRAS_DONE
