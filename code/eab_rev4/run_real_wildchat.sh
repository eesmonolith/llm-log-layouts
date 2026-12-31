#!/bin/bash
# real-timestamp replay of contiguous WildChat time slices (stage with stage_wildchat_slice.py first); waits for the StudyChat driver
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev4/logs
while [ ! -f $L/real_ALL_DONE ]; do sleep 20; done
PY="python3 -I code/eab_rev4/run_real.py"
for t in real_week_20240331 real_week_20230605 real_day_20231029; do
  $PY wildchat $t --groups zstd,parquet,ch,pg,model --folds 1d > $L/real_wildchat_$t.log 2>&1
done
echo done > $L/real_WC_DONE
