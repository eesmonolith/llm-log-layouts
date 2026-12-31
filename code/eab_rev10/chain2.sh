#!/bin/bash
# chain2: replaces the tail of chain_after_e1.sh (killed after latency started). Waits for the latency run to end, then E5 again with request-timestamp-quantile anchors (timed, quiet), then E4 + E8 (byte), E1b (serial, quiet). Writes "chain done" to chain10.log for the follow-up chains.
L=~/llm-log-layouts/work/rev10/logs; CH=$L/chain10.log; cd ~/llm-log-layouts/work/rev10code/eab_rev10
say() { echo "$(date -u +%FT%TZ) $*" >> $CH; }
say "chain2 start; waiting for latency to end"
until [ "$(grep -c '^END' $L/latency.log 2>/dev/null)" -ge 1 ]; do sleep 30; done
say "latency ended (chain2 sees END)"; sleep 30
export EAB10_POOL=16 EAB10_POOL_ZERO=0 EAB10_MEMGB=60
say "E5q start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=10800 bash vmrun.sh 0 0-15 e5q e5_readcost.py v2d0224,ohs21 --out e5q --anchor quantile; say "E5q end rc=$?"
export EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30
say "E4 start"
( TIMEOUT=10800 bash vmrun.sh 0 0-9 e4_slot0 e4_deployed.py v2d0224 ) &
( TIMEOUT=10800 bash vmrun.sh 1 10-19 e4_slot1 e4_deployed.py ohs21 ) &
( TIMEOUT=10800 bash vmrun.sh 2 20-29 e4_slot2 e4_deployed.py v2d0423,v2r0421 ) &
wait; say "E4 end"
say "E8 start"
( TIMEOUT=14400 bash vmrun.sh 0 0-9 e8_slot0 e2_sweep.py ohs21,v2r0125,v2d0503 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
( TIMEOUT=14400 bash vmrun.sh 1 10-19 e8_slot1 e2_sweep.py v2d0224,v2r0412 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
( TIMEOUT=14400 bash vmrun.sh 2 20-29 e8_slot2 e2_sweep.py v2d0423,v2r0421,v2d0128 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
wait; say "E8 end"
say "E1b start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=18000 bash launch_e1b_sync.sh; say "E1b end rc=$?"
say "chain done"
