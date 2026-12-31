#!/bin/bash
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev4/logs; PY="python3 -I code/eab_rev4/r1_sample.py"; O=results/eab/rev4/r1_sample.csv
$PY swe_agent full3g_r4 0.01,0.02,0.05 10 $O > $L/r1_swe_agent.log 2>&1
$PY swe_rebench full3g_v2 0.05,0.1,0.2 10 $O > $L/r1_swe_rebench.log 2>&1
$PY wildchat full3g_v2 0.01,0.02,0.05 10 $O > $L/r1_wildchat.log 2>&1
echo done > $L/r1_DONE
