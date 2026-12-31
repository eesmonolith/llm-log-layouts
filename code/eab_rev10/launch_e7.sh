#!/bin/bash
# E7 lane launcher: launch_e7.sh <slot> <cpus> <name> <workload:tag> <orders>. Byte job (pool 4, zero thresholds, 30 GiB), may run next to other byte jobs.
export EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30 TIMEOUT=${TIMEOUT:-14400}; cd ~/llm-log-layouts/work/rev10code/eab_rev10
nohup bash vmrun.sh $1 $2 $3 e7_crossover.py $4 $5 > /dev/null 2>&1 < /dev/null &
