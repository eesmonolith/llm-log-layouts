#!/bin/bash
# rerun of the cells of run_F_sorted_tuned.sh whose Q2-sub hit the 5.59 GiB client max_memory_usage (api view) or the server total limit (msg N=1000 ZSTD(3, 27)); query memory limit raised to 14 GB in sorted_tuned.py
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs
for N in 1 1000; do
  for cfg in "ZSTD(3)|1" "ZSTD(3)|128" "ZSTD(3, 27)|128" "ZSTD(19)|128"; do
    python3 -I code/eab_rev5/sorted_tuned.py api $N "${cfg%|*}" "${cfg#*|}" >> $L/sorted_tuned_rerun.log 2>&1
  done
done
python3 -I code/eab_rev5/sorted_tuned.py msg 1000 "ZSTD(3, 27)" 128 >> $L/sorted_tuned_rerun.log 2>&1
echo done > $L/sorted_tuned_rerun_DONE
