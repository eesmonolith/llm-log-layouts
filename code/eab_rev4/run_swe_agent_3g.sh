#!/bin/bash
# public headline workload swe_agent 3 GB (2,097 sessions): arrival cells N = 1,10,100,1000, all layouts (rev4/arrival_swe_agent3g)
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev4/logs
while [ ! -f $L/arrival_wc3g_DONE ]; do sleep 20; done
export ARR_OUT="$PWD/results/eab/rev4/arrival_swe_agent3g"
python3 -I code/eab_arrival/run_arrival.py swe_agent full3g_r4 1,10,100,1000 --groups zstd,parquet,ch,pg,model > $L/arrival_swe_agent3g.log 2>&1
echo done > $L/arrival_swe_agent3g_DONE
