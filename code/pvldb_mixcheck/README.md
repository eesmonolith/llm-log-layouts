# Paired rare-search mixes

This local follow-up reuses the Apr 21 stage, the offline single-filter fixture in `processed/pvldb_factor_reverse/apr21/ch_data` and the existing Python environment. Follow [the prospective protocol](../../results/pvldb_mixcheck/apr21/PLAN.md). Before running, check for other benchmarks, free space, ports and new destinations. Run only after both reverse-order phases have finished and the ClickHouse servers have exited.

From the project root, choose a fresh label for each attempt. The label determines both the private scratch directory under `processed/pvldb_mixcheck` and the raw output under `results/pvldb_mixcheck/apr21`. A fresh summary directory permits reaggregation without overwriting evidence.

```sh
PY=processed/pvldb_final_exp2/venv/bin/python
"$PY" -B code/pvldb_mixcheck/protocol.py
"$PY" -uB code/pvldb_mixcheck/run.py paired
"$PY" -B code/pvldb_mixcheck/summarize.py paired summary
"$PY" -B code/pvldb_mixcheck/report.py paired summary
"$PY" -B code/pvldb_mixcheck/audit.py paired summary
```

`serial.csv` under the summary directory gives the pre-burst estimates. `ratios.csv` describes paired rates and agreement with the serial ranking. `layouts.csv` contains pooled individual-call quantiles and rate statistics. `paired.csv` preserves all individual comparisons. The synthetic schedule is recoverable from the source and seed. Only the operation class, ordinal within the burst, worker, layout, timing and correctness status are in per-call logs. The offline database stays local.
