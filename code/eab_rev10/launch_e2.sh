#!/bin/bash
export EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30 TIMEOUT=14400; cd ~/llm-log-layouts/work/rev10code/eab_rev10
nohup bash vmrun.sh 0 0-9 e2_slot0 e2_sweep.py ohs21,v2r0125 > /dev/null 2>&1 < /dev/null &
nohup bash vmrun.sh 1 10-19 e2_slot1 e2_sweep.py v2d0224 > /dev/null 2>&1 < /dev/null &
nohup bash vmrun.sh 2 20-29 e2_slot2 e2_sweep.py v2d0423,v2r0421 > /dev/null 2>&1 < /dev/null &
