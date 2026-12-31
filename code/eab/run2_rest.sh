#!/bin/zsh
# resume after the disk-space skips: remaining wildchat main cells, swe_rebench sensitivity reruns, cold runs
cd "${EAB_ROOT:?set EAB_ROOT}"
PY=code/.venv/bin/python
L=results/eab/logs_v2
$PY -I code/eabcli.py run2 --configs wildchat/full3g --systems pg,duck,ducksens,file,k1,ch --skip-existing --min-free-gb 6 >> $L/full3g.log 2>&1
$PY -I code/eabcli.py run2 --configs swe_rebench/full3g --systems parquet_api_p1,parquet_api_rg2000_t4 --min-free-gb 6 >> $L/full3g.log 2>&1
$PY -I code/eabcli.py run2 --configs swe_rebench/full3g,wildchat/full3g --systems cold --mode cold --skip-existing --min-free-gb 6 >> $L/cold.log 2>&1
$PY -I code/eabcli.py run2 --collect
echo DONE2 >> $L/full3g.log
