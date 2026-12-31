#!/bin/bash
# Lowest priority: rerun of the rev6 Parquet compaction (swe_rebench/full3g_v2, 300 slots and bulk) with the DuckDB memory limit raised from 4 GB to 24 GB (DUCK_MEM). Waits for the E1 repetitions.
L=~/llm-log-layouts/work/rev10/logs; CH=$L/chain10.log; cd ~/llm-log-layouts/work/rev10code/eab_rev10
say() { echo "$(date -u +%FT%TZ) $*" >> $CH; }
until grep -q "e1reps done" $CH 2>/dev/null; do sleep 60; done
export DUCK_MEM=24GB TIMEOUT=7200 EAB10_OUT=$HOME/llm-log-layouts/work/rev10/results/compaction
mkdir -p $EAB10_OUT
say "compaction start (DuckDB memory_limit $DUCK_MEM, rev6 used 4GB)"
bash vmrun.sh 3 28-31 compaction_n300 parquet_compaction10.py swe_rebench full3g_v2 300 0,64,256,1024,3072 --file-mib 16 --out $EAB10_OUT; say "compaction n300 end rc=$?"
bash vmrun.sh 3 28-31 compaction_bulk parquet_compaction10.py swe_rebench full3g_v2 1 0,64,1024 --file-mib 16 --out $EAB10_OUT; say "compaction bulk end rc=$?"
say "compaction done"
