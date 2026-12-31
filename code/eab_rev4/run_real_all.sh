#!/bin/bash
# real-timestamp replay of StudyChat: 727-session subset (same sessions as the rev3 synthetic study) and the full 2214-session population
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev4/logs; mkdir -p $L
PY="python3 -I code/eab_rev4/run_real.py"
$PY studychat smoke_v2 --groups zstd,parquet,ch,pg,model > $L/real_studychat_smoke_v2.log 2>&1
$PY studychat full_pop --groups zstd,parquet,ch,pg,model > $L/real_studychat_full_pop.log 2>&1
echo done > $L/real_ALL_DONE
