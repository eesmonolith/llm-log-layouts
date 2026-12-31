# PVLDB final-round experiments (W10 typed request, W7 DuckDB, W8 prefix-delta)

Python 3.9 venv with: duckdb==1.4.5 pyarrow psutil zstandard numpy pandas clickhouse-connect; `clickhouse` 26.10.2.103 on PATH.
`PY=processed/pvldb_final_exp/venv/bin/python` (create with `python3 -m venv processed/pvldb_final_exp/venv && pip install ...`). Server data: processed/pvldb_final_exp/srv (limit 8.5 GiB).

1. `$PY code/pvldb_final_exp/mkpatterns.py` (Q2 literals into processed/, digests into results/) and `prefix_stats.py` (prefix parents, results/w8_prefix_structure.csv)
2. W10: `build_fx.py v2r0421 req,msg,typ Default,B16,B128`, `build_fx.py ohs21 req,msg,typ Default,B16,B128`; `run_B.sh v2r0421`; `run_B.sh ohs21` (Q1+Q2, 6 threads) then `run_A_rs.sh` (Q2-only rerun for A, max_block_size=256, fresh server per layout); `W10_SUF=_bs256_rs aggregate_w10.py; aggregate_w10.py`
3. W7: `w7_explain_apr12.py`; `w7_duckdb.py v2r0421 --configs ...` (B), `w7_duckdb.py ohs21 ...`; `aggregate_w7.py`
4. W8: `build_fx.py <tag> dlt Default,B16,B128`; `TAGS="v2r0421 ohs21" run_dlt.sh`; `aggregate_w8.py`; `index_growth.py`
5. `assemble_report.py` -> results/pvldb_final_exp/REPORT.md
Raw logs: results/pvldb_final_exp/raw. Restricted data are not used; all logs are the public Exgentic/OpenHands samples.
