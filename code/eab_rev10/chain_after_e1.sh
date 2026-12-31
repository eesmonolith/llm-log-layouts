#!/bin/bash
# Master chain on the VM after E1: timed steps first (E5, latency; machine otherwise idle), then byte steps (E4 + E8 in parallel), then E1b (serial, quiet).
# Every step runs under vmrun.sh (timeout, START/END with rc, server stopped afterwards); a failed step does not stop the chain. Logs: ~/llm-log-layouts/work/rev10/logs/chain10.log
L=~/llm-log-layouts/work/rev10/logs; CH=$L/chain10.log; cd ~/llm-log-layouts/work/rev10code/eab_rev10
say() { echo "$(date -u +%FT%TZ) $*" >> $CH; }
say "chain start; waiting for E1 lanes"
until [ "$(grep -c '^END' $L/e1_laneA.log 2>/dev/null)" -ge 2 ] && [ "$(grep -c '^END' $L/e1_laneB.log 2>/dev/null)" -ge 1 ] && [ "$(grep -c '^END' $L/e1_laneC.log 2>/dev/null)" -ge 2 ]; do sleep 30; done
say "E1 lanes finished"
sleep 30
# ---- timed, quiet, single server on cores 0-15, default pool, default thresholds, 60 GiB limit
export EAB10_POOL=16 EAB10_POOL_ZERO=0 EAB10_MEMGB=60
say "E5 start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=10800 bash vmrun.sh 0 0-15 e5 e5_readcost.py v2d0224,ohs21; say "E5 end rc=$?"
sleep 20
say "latency start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=14400 bash vmrun.sh 0 0-15 latency latency10.py v2d0224,ohs21,v2d0423; say "latency end rc=$?"
# ---- byte jobs in parallel (pool 4, zero thresholds, 30 GiB per slot)
export EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30
say "E4 + E8 start"
( TIMEOUT=10800 bash vmrun.sh 0 0-9 e4_slot0 e4_deployed.py v2d0224 ) &
( TIMEOUT=10800 bash vmrun.sh 1 10-19 e4_slot1 e4_deployed.py ohs21 ) &
( TIMEOUT=10800 bash vmrun.sh 2 20-29 e4_slot2 e4_deployed.py v2d0423,v2r0421 ) &
wait; say "E4 end"
( TIMEOUT=14400 bash vmrun.sh 0 0-9 e8_slot0 e2_sweep.py ohs21,v2r0125,v2d0503 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
( TIMEOUT=14400 bash vmrun.sh 1 10-19 e8_slot1 e2_sweep.py v2d0224,v2r0412 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
( TIMEOUT=14400 bash vmrun.sh 2 20-29 e8_slot2 e2_sweep.py v2d0423,v2r0421,v2d0128 --views req,msg --keys sess --cfgs B128l19,B128l22 --out e8 ) &
wait; say "E8 end"
# ---- E1b: serial, quiet
say "E1b start (load $(cut -d' ' -f1-3 /proc/loadavg))"; TIMEOUT=18000 bash launch_e1b_sync.sh; say "E1b end rc=$?"
say "chain done"
