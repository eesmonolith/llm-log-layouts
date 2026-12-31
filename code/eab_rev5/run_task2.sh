#!/bin/bash
# Task 2 (W4): ingest-service grid. Timed: run only on an otherwise idle machine. Sequential, appends to results/eab/rev5/ingest/*.csv.
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs; mkdir -p $L
PY="python3 -I code/eab_rev5/run_ingest.py"
python3 -I code/eabcli.py servers start all
for O in studychat_real wildchat_real_week swerebench3g_N1 swerebench3g_N1000 sweagent3g_ghcpNa100; do
  for B in zstd parquet pg ch; do
    $PY cells $O $B req,msg,msgglob --out ingest_cells.csv >> $L/task2_cells.log 2>&1
  done
done
echo grid_done > $L/task2_grid_DONE
# state memory (tracemalloc, no backend)
for O in studychat_real wildchat_real_week swerebench3g_N1000 sweagent3g_ghcpNa100; do $PY state $O >> $L/task2_state.log 2>&1; done
echo state_done > $L/task2_state_DONE
# ClickHouse batch-size sensitivity (request view): insert batch bytes 1/4/16/64 MiB (row cap 100000), merges stopped during ingest
for O in swerebench3g_N1000 swerebench3g_N1; do
  for K in sidkey timekey; do
    if [ "$O" = swerebench3g_N1 ] && [ "$K" = sidkey ]; then continue; fi
    for MB in 1 4 16 64; do
      $PY cells $O ch req --key $K --batch-rows 100000 --batch-bytes $((MB*1048576)) --tag-suffix _b${MB}MiB_$K --out ingest_ch_batch.csv >> $L/task2_chbatch.log 2>&1
    done
  done
done
echo chbatch_done > $L/task2_chbatch_DONE
python3 -I code/eabcli.py servers stop all
