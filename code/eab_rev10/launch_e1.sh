#!/bin/bash
# E1 on the VM: three lanes (cores 0-9, 10-19, 20-29), default pool 16 and default merge thresholds, 30 GiB server limit per lane. Lane assignment balances ingest time; slow (2 MiB/s) cells appended to lanes A and C.
export EAB10_POOL=16 EAB10_POOL_ZERO=0 EAB10_MEMGB=30 TIMEOUT=${TIMEOUT:-14400}; cd ~/llm-log-layouts/work/rev10code/eab_rev10
lane() { SLOT=$1; CPUS=$2; NAME=$3; shift 3; ( for spec in "$@"; do bash vmrun.sh $SLOT $CPUS $NAME e1_live.py $spec; done ) > /dev/null 2>&1 < /dev/null & }
lane 0 0-9   e1_laneA "v2d0128,v2d0503,v2r0125" "ohs21 --mibps 2 --keys sess --orders real --cfgs default,tuned"
lane 1 10-19 e1_laneB "ohs21,v2d0423"
lane 2 20-29 e1_laneC "v2d0224,v2r0421,v2r0412" "v2d0224 --mibps 2 --keys sess --orders real --cfgs default,tuned"
