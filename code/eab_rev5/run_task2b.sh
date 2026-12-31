#!/bin/bash
# add-on B: global-dedup message view on swe_agent 3 GB, N=1 vs N=1000 (slot model), all backends; waits for the Task 2 driver to finish (timed jobs must not overlap)
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs
while [ ! -f $L/task2_chbatch_DONE ]; do sleep 15; done
sleep 90   # let the Task 2 driver stop its servers first
python3 -I code/eabcli.py servers start all
for O in sweagent3g_N1 sweagent3g_N1000; do
  for B in zstd parquet pg ch; do python3 -I code/eab_rev5/run_ingest.py cells $O $B req,msg,msgglob --out ingest_cells_B.csv >> $L/task2b_cells.log 2>&1; done
done
python3 -I code/eab_rev5/run_ingest.py state sweagent3g_N1000 >> $L/task2b_state.log 2>&1
echo done > $L/task2b_DONE
python3 -I code/eabcli.py servers stop all
