#!/bin/bash
# chain3: replaces the tail of chain2 (killed while E4 was running). Waits for the E4 lanes, then E8 (byte, 3 lanes), then E5s (selectivity-defined ranges; timed, quiet), then E1b (serial, quiet), then "chain done".
L=~/llm-log-layouts/work/rev10/logs; CH=$L/chain10.log; cd ~/llm-log-layouts/work/rev10code/eab_rev10
say() { echo "$(date -u +%FT%TZ) $*" >> $CH; }
say "chain3 start; waiting for E4 lanes"
until [ "$(grep -c '^END' $L/e4_slot0.log 2>/dev/null)" -ge 1 ] && [ "$(grep -c '^END' $L/e4_slot1.log 2>/dev/null)" -ge 1 ] && [ "$(grep -c '^END' $L/e4_slot2.log 2>/dev/null)" -ge 1 ]; do sleep 30; done
say "E4 end (chain3 sees END)"
export EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30
say "E8 start"
( TIMEOUT=14400 bash vmrun.sh 0 0-9 e8_slot0 e2_sweep.py ohs21,v2r0125,v2d0503 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
( TIMEOUT=14400 bash vmrun.sh 1 10-19 e8_slot1 e2_sweep.py v2d0224,v2r0412 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
( TIMEOUT=14400 bash vmrun.sh 2 20-29 e8_slot2 e2_sweep.py v2d0423,v2r0421,v2d0128 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
wait; say "E8 end"
sleep 30
export EAB10_POOL=16 EAB10_POOL_ZERO=0 EAB10_MEMGB=60
say "E5s start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=10800 bash vmrun.sh 0 0-15 e5s e5_readcost.py v2d0224,ohs21 --out e5s --anchor rows; say "E5s end rc=$?"
sleep 30
say "E1b start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=18000 bash launch_e1b_sync.sh; say "E1b end rc=$?"
say "chain done"
