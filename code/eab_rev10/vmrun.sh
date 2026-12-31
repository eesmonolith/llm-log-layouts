#!/bin/bash
# vmrun.sh <slot> <cpus> <logname> <python args...> : run a rev10 script on the VM under timeout, pinned, with start/end lines and rc. POOL/MEM/TIMEOUT via env on the VM side.
# usage (on VM): bash ~/llm-log-layouts/work/rev10code/eab_rev10/vmrun.sh 0 0-9 e2_slot0 e2_sweep.py v2d0224 --views req
SLOT=$1; CPUS=$2; LOGN=$3; shift 3
export EAB_ROOT=${EAB_ROOT:-$HOME/llm-log-layouts/work} EAB10_SLOT=$SLOT EAB10_OUT=${EAB10_OUT:-$HOME/llm-log-layouts/work/rev10/results}
PY=$HOME/llm-log-layouts/artifact/.venv/bin/python; L=$HOME/llm-log-layouts/work/rev10/logs; mkdir -p $L $EAB10_OUT
T=${TIMEOUT:-21600}
echo "START $(date -u +%FT%TZ) slot=$SLOT cpus=$CPUS timeout=$T load=$(cut -d' ' -f1-3 /proc/loadavg) cmd=$*" >> $L/$LOGN.log
timeout -k 60 $T taskset -c $CPUS $PY -I $HOME/llm-log-layouts/work/rev10code/eab_rev10/"$@" >> $L/$LOGN.log 2>&1
rc=$?
echo "END $(date -u +%FT%TZ) rc=$rc load=$(cut -d' ' -f1-3 /proc/loadavg)" >> $L/$LOGN.log
# stop this slot's server whatever happened
$PY -I $HOME/llm-log-layouts/work/rev10code/eab_rev10/common10.py stop >> $L/$LOGN.log 2>&1
exit $rc
