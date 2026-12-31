#!/bin/bash
# Task 2: Q1 and Q2-sub latency (p50/p95) on bulk and N=1000 arrival-ordered layouts, SWE-rebench 3 GB. Waits for task 2b (timed jobs must not overlap).
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs
while [ ! -f $L/task2b_DONE ]; do sleep 15; done
sleep 60
python3 -I code/eabcli.py servers start all
for N in 1 1000; do
  python3 -I code/eab_rev5/latency_arrival.py swe_rebench full3g_v2 $N pg_api_pglz,pg_norm_pglz,ch_api_zstd3_lwd,ch_norm_zstd3_lwd,duckdb_api_t4,duckdb_norm_t4,parquet_api_t4,parquet_norm_t4 --q1n 50 --reps 10 >> $L/latency_arrival.log 2>&1
done
echo done > $L/latency_DONE
python3 -I code/eabcli.py servers stop all
