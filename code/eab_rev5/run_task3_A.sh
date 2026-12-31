#!/bin/bash
# Task 3 baselines (CDC, patch-from) and add-on A (compression-unit sweep, Q1 latency). Timed: starts after Task 2 / 2b. Sequential.
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs
while [ ! -f $L/latency_DONE ]; do sleep 15; done
sleep 60
PY="python3 -I code/eab_rev5/baselines_cdc.py"
for W in "swe_rebench full3g_v2" "wildchat full3g_v2"; do
  for O in N1 N1000; do
    $PY $W $O cdc 8,16,64 >> $L/task3_cdc.log 2>&1
    $PY $W $O patch >> $L/task3_cdc.log 2>&1
  done
done
echo done > $L/task3_cdc_DONE
python3 -I code/eabcli.py servers start all
BS="python3 -I code/eab_rev5/block_sweep.py"
for N in 1 1000; do
  $BS ch $N timekey "ZSTD(3)" 1,4,16,32,64,128 >> $L/blocks.log 2>&1
done
$BS ch 1 sidkey "ZSTD(3)" 1,4,16,32,64,128 >> $L/blocks.log 2>&1
for N in 1 1000; do
  $BS ch $N timekey "ZSTD(19)" 1,16,128 >> $L/blocks.log 2>&1
done
for N in 1 1000; do $BS parquet $N 1,4,16,64,128 >> $L/blocks.log 2>&1; done
echo done > $L/blocks_DONE
python3 -I code/eabcli.py servers stop all
