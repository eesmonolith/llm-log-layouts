#!/bin/bash
# serial driver of the like-for-like re-runs (timings: nothing else may run on the machine)
cd "${EAB_ROOT:?set EAB_ROOT}"
L=results/eab/rev3/logs
CLI="python -I code/eabcli.py"
SYS=pg_api_pglz,pg_norm_pglz,ch_api_zstd3_lwd,ch_norm_zstd3_lwd,parquet_api_t4,parquet_norm_t4,zdmono3_api,zdmono3_norm,zdseek3_api,zdseek3_norm
$CLI rev3_scale_q2 1,2,4,8,16 > $L/b_scale_q2.log 2>&1
$CLI rev3 run --configs swe_rebench/full3g_r3,wildchat/full3g_r3 --systems $SYS --mode warm --reps 12 > $L/b_warm.log 2>&1
$CLI rev3 run --configs swe_rebench/full3g_r3,wildchat/full3g_r3 --systems $SYS --mode cold > $L/b_cold.log 2>&1
$CLI rev3_textindex swe_rebench smoke_v2 api,norm > $L/b_textindex_swe_smoke.log 2>&1
$CLI rev3_textindex wildchat smoke_v2 api,norm > $L/b_textindex_wc_smoke.log 2>&1
$CLI rev3_textindex swe_rebench full3g_v2 norm > $L/b_textindex_swe_norm.log 2>&1
$CLI rev3_textindex wildchat full3g_v2 norm > $L/b_textindex_wc_norm.log 2>&1
$CLI rev3_textindex swe_rebench full3g_v2 api > $L/b_textindex_swe_api.log 2>&1
$CLI rev3_textindex wildchat full3g_v2 api > $L/b_textindex_wc_api.log 2>&1
echo done > $L/b_ALL_DONE
