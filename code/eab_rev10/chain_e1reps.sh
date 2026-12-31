#!/bin/bash
# After the main chain (E5, latency, E4, E8, E1b): repeat the primary E1 cells (tuned, session key, both views, real and bulk, 8 windows) twice, 3 lanes, same settings as E1. Output e1_rep2/, e1_rep3/.
L=~/llm-log-layouts/work/rev10/logs; CH=$L/chain10.log; cd ~/llm-log-layouts/work/rev10code/eab_rev10
say() { echo "$(date -u +%FT%TZ) $*" >> $CH; }
until grep -q "chain done" $CH 2>/dev/null; do sleep 60; done
export EAB10_POOL=16 EAB10_POOL_ZERO=0 EAB10_MEMGB=30 TIMEOUT=7200
for rep in 2 3; do
  say "E1 rep $rep start (load $(cut -d' ' -f1-3 /proc/loadavg))"
  ARGS="--views req,msg --keys sess --cfgs tuned --orders real,bulk --mibps 20 --out e1_rep$rep"
  ( bash vmrun.sh 0 0-9 e1rep${rep}_A e1_live.py v2d0128,v2d0503,v2r0125 $ARGS ) &
  ( bash vmrun.sh 1 10-19 e1rep${rep}_B e1_live.py ohs21,v2d0423 $ARGS ) &
  ( bash vmrun.sh 2 20-29 e1rep${rep}_C e1_live.py v2d0224,v2r0421,v2r0412 $ARGS ) &
  wait; say "E1 rep $rep end"
done
say "e1reps done"
