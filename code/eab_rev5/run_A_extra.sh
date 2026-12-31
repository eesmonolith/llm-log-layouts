#!/bin/bash
# add-on A extra: does a long zstd window inside a large ClickHouse block help? CODEC(ZSTD(3, 27)) accepted by the server; measured effect decides whether the second parameter is a window log.
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs
while [ ! -f $L/blocks_DONE ]; do sleep 15; done
sleep 60
python3 -I code/eabcli.py servers start all
for N in 1 1000; do python3 -I code/eab_rev5/block_sweep.py ch $N timekey "ZSTD(3, 27)" 16,64,128 >> $L/blocks_extra.log 2>&1; done
echo done > $L/blocks_extra_DONE
python3 -I code/eabcli.py servers stop all
