#!/bin/bash
# WildChat 3 GB ClickHouse + PostgreSQL arrival cells (N = 1,10,100,1000), the cells missing in rev3 (written to rev4/arrival_wc3g)
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev4/logs
while [ ! -f $L/real_WC_DONE ]; do sleep 20; done
export ARR_OUT="$PWD/results/eab/rev4/arrival_wc3g"
python3 -I code/eab_arrival/run_arrival.py wildchat full3g_v2 1,10,100,1000 --groups ch,pg > $L/arrival_wc3g_chpg.log 2>&1
echo done > $L/arrival_wc3g_DONE
