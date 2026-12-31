"""writes results/eab/rev10/parquet/README.md"""
import os, sys, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
D = sys.argv[1]; r = rd(os.path.join(D, "parquet_vs_ch.csv"))
W = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]; C = ["default", "p16", "p128", "p128l19", "p128l22"]
def tab(view, order="sess"):
    rows = []
    for t in W:
        d = {x["cfg"]: x for x in r if x["tag"] == t and x["view"] == view and x["order"] == order}
        ch = next((x["tuned_ch_sess_MB"] for x in r if x["tag"] == t and x["view"] == view), "")
        rows.append(dict(w=t, ch=ch, **{c: f"{d[c]['parquet_MB']} ({d[c]['parquet_over_ch']})" if c in d else "" for c in C}))
    return md(rows, ["w", "ch"] + C, ["window", "tuned CH sess (3,27) MB"] + [f"{c} MB (x CH)" for c in C])
def rng(view, cfg, order="sess"):
    v = [float(x["parquet_over_ch"]) for x in r if x["view"] == view and x["cfg"] == cfg and x["order"] == order]; return f"{min(v):.2f} to {max(v):.2f}"
s = f"""# Item 7: session-sorted Parquet with tuned page, row-group and zstd level (8 independent windows)

Script `code/eab_rev10/parquet10.py`, summary `summarize_pq_e4.py` -> `parquet_vs_ch.csv`; raw `parquet_tuned.csv`. 2026-11-04, VM (2 pinned cores, two processes, other byte jobs on other cores), pyarrow 23.0.1 (`env.json`), bytes only (`write_s` informational).

## Method
pyarrow `ParquetWriter`, compression zstd at the stated level, dictionary encoding off, `write_batch_size = 8` rows (so the page-size limit is honoured per row; the pyarrow default of 1,024 rows would produce pages far above the limit for 100 KB rows), one file per table (request view: the api table; message view: messages + requests tables, sizes summed). Configs (page size, row-group bytes target, zstd level): `default` (1 MiB, 64 MiB, 3), `p16` (16 MiB, 64 MiB, 3), `p128` (128 MiB, 128 MiB, 3), `p128l19` (128 MiB, 128 MiB, 19), `p128l22` (128 MiB, 128 MiB, 22). Rows in session order (`sess`) are the staged order; `real` writes the same rows in real arrival order (only p128 and p128l22). Each file is read back; row counts and body / content byte totals equal the staged table (`verified` = 1 in all {len(r)} rows). zstd matches only inside its window (level 3: 2 MiB, level 19: 8 MiB, level 22: up to 128 MiB for large inputs) and Parquet compresses each page as an independent frame, so a page bounds the reach. The reference is the tuned ClickHouse session-key table (128 MiB blocks, `ZSTD(3, 27)`, FINAL, rev9 `tuned_cells.csv`; reproduced by E2 within 0.04%).
Settings recorded: no DuckDB in this item (the earlier Parquet baselines used DuckDB); no memory limit set beyond the VM's 125 GB; this raises the memory available compared with the macOS rev6/rev7 DuckDB runs (4 GB DuckDB limit).

## Request view, session order: Parquet MB (ratio to tuned ClickHouse)
{tab('req')}
## Message view, session order
{tab('msg')}
## Real arrival order (not sorted), request view
{tab('req', 'real')}
## Message view, real arrival order
{tab('msg', 'real')}
## Reading
* Ratio to tuned ClickHouse, request view, session order: p128l22 {rng('req','p128l22')}, p128l19 {rng('req','p128l19')}, p128 (level 3) {rng('req','p128')}, p16 {rng('req','p16')}, default {rng('req','default')}. Message view: p128l22 {rng('msg','p128l22')}, p128l19 {rng('msg','p128l19')}, p128 {rng('msg','p128')}, default {rng('msg','default')}.
* Session-sorted Parquet at zstd level 22 with 128 MiB pages is smaller than the tuned ClickHouse table (level 3, window 2^27) on all 8 windows in the request view and on all 8 in the message view; the level-19 file is smaller on {sum(float(x['parquet_over_ch'])<1 for x in r if x['cfg']=='p128l19' and x['order']=='sess' and x['view']=='req')} of 8 (request) and {sum(float(x['parquet_over_ch'])<1 for x in r if x['cfg']=='p128l19' and x['order']=='sess' and x['view']=='msg')} of 8 (message). The difference is mostly the zstd level, not the container: at level 3 with the same 128 MiB pages (`p128`) Parquet is larger than tuned ClickHouse in {sum(float(x['parquet_over_ch'])>1 for x in r if x['cfg']=='p128' and x['order']=='sess')} of 16 (window, view) pairs (the exception is the 0.6 MB message view of v2r0125). ClickHouse was not run at level 19 or 22 in this item, so the comparison is not level-matched.
* Parquet has no sort-key freedom after the fact: the same rows in arrival order (`real`) are far larger (compare the tables above), so the key matters for Parquet exactly as for ClickHouse; the order cost is not removed by tuning the writer.
* Compression effort: `write_s` grows with the level (level 22 up to about three minutes for the 3.3 GB window); Parquet is a file format without point lookup or merge, so these bytes are not queryable in the sense of the ClickHouse table. Query cost was not measured for Parquet in this revision.

## Caveats
* Page-size semantics: pyarrow honours `data_page_size` as a limit checked every `write_batch_size` rows; the number of pages per file was not extracted.
* Row-group size is set by a bytes target converted to rows with the table's average row size.
* Exgentic v2 windows have no licence: only byte totals leave the VM; the Parquet files were deleted after reading them back.
"""
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
