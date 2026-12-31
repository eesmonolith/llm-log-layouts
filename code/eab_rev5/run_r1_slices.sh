#!/bin/bash
# add-on C: sampled r1 on the three WildChat real slices and the 727-session StudyChat subset (zstd only). Replaces the transferred error of rev4.
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev5/logs; O=results/eab/rev5/r1_sample_slices.csv; PY="python3 -I code/eab_rev4/r1_sample.py"
$PY studychat smoke_v2 0.01,0.02,0.05,0.1 20 $O > $L/r1_studychat727.log 2>&1
$PY wildchat real_day_20231029 0.01,0.02,0.05 20 $O > $L/r1_wc_day.log 2>&1
$PY wildchat real_week_20240331 0.01,0.02,0.05 10 $O > $L/r1_wc_w2024.log 2>&1
$PY wildchat real_week_20230605 0.01,0.02,0.05 10 $O > $L/r1_wc_w2023.log 2>&1
echo done > $L/r1_slices_DONE
