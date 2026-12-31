#!/bin/bash
# E1b on the VM: 21-day v2 (v2all, 30 GB logical), real order, live merges, serial, nothing else running. 40 GiB server limit (python holds the 30 GB window in RAM too), pool 16, EAB_CH_PARTS_LIMIT raised (admission only).
export EAB_ROOT=$HOME/llm-log-layouts/work/v2all EAB10_OUT=$HOME/llm-log-layouts/work/rev10/results_v2all EAB10_POOL=16 EAB10_POOL_ZERO=0 EAB10_MEMGB=40 EAB_CH_PARTS_LIMIT=1000000 TIMEOUT=${TIMEOUT:-18000}
cd ~/llm-log-layouts/work/rev10code/eab_rev10
( for spec in "--views req,msg --keys sess,time --cfgs tuned" "--views req --keys sess --cfgs tunedpart"; do
    bash vmrun.sh 0 0-31 e1b e1_live.py v2all $spec --orders real --mibps 20 --tail-s 3600 --out e1b; done ) > /dev/null 2>&1 < /dev/null &
