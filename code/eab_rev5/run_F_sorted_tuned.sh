#!/bin/bash
# Add-on F: session-key-sorted + tuned ClickHouse, api view (4 configs) and message view (3 configs), N = 1 and 1000.
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs
python3 -I code/eabcli.py servers start all
for N in 1 1000; do
  for cfg in "ZSTD(3)|1" "ZSTD(3)|128" "ZSTD(3, 27)|128" "ZSTD(19)|128"; do
    python3 -I code/eab_rev5/sorted_tuned.py api $N "${cfg%|*}" "${cfg#*|}" >> $L/sorted_tuned.log 2>&1
  done
  for cfg in "ZSTD(3)|1" "ZSTD(3)|128" "ZSTD(3, 27)|128"; do
    python3 -I code/eab_rev5/sorted_tuned.py msg $N "${cfg%|*}" "${cfg#*|}" >> $L/sorted_tuned.log 2>&1
  done
done
echo done > $L/sorted_tuned_DONE
python3 -I code/eabcli.py servers stop all
