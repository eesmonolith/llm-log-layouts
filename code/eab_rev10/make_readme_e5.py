"""writes README.md for an E5 directory (run summarize_e5.py first). usage: python -I make_readme_e5.py <dir> <mode: quantile|rows|span>"""
import os, sys, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
D = sys.argv[1]; MODE = sys.argv[2]; S = rd(os.path.join(D, "e5_summary.csv")); raw = rd(os.path.join(D, "e5_queries.csv"))
RN = [x for x in dict.fromkeys(r["range"] for r in raw if r.get("range")) if x != "whole"] + ["whole"]
def g(t, k, sc): return next(x for x in S if x["tag"] == t and x["key"] == k and x["scope"] == sc)
tags = sorted({r["tag"] for r in S})
desc = {"quantile": "ranges of 15 min and 1 h starting at the 25 / 50 / 75 % quantile of the request timestamps (every range holds at least one request), and the whole window",
        "rows": "selectivity-defined ranges holding 0.1 %, 1 % and 10 % of the window's requests (by count), each at the 25 / 50 / 75 % quantile of the request timestamps, and the whole window",
        "span": "ranges of 15 min and 1 h starting at 25 / 50 / 75 % of the time SPAN of the window (anchors can be empty in sparse windows; empty anchors are excluded from the aggregates and counted in the n_empty columns of `e5_summary.csv`), and the whole window. SUPERSEDED by the quantile run, kept because it holds the only highly selective ranges (a few dozen requests)"}[MODE]
s = f"""# E5 ({MODE}): time-range read cost under three sort keys and two scopes (request view, TIMED, quiet VM)

Script `code/eab_rev10/e5_readcost.py --anchor {MODE}`, summary `summarize_e5.py` -> `e5_summary.csv`; raw `e5_queries.csv` (one row per query and anchor), `e5_tables.csv`, `e5_build_cells*.csv` (build log, same schema as E2). 2026-11-04.

## What ran
Windows {' and '.join(tags)} (request view, real arrival order). Tables: ORDER BY `(ts, sid, turn)` (time), `(sid, turn)` (sess), `(toStartOfHour(toDateTime(ts)), sid, turn)` (hour) x scope default (`ZSTD(3)` every column, default blocks) and tuned (128 MiB blocks, `ZSTD(3, 27)` every column), FINAL (single part). Queries: Q1 (byte-exact body by (sid, turn), 50 probes, 5 reps each), Q4a `select sum(tokens), count() where ts in [lo, hi)`, Q4b `select body where ts in [lo, hi)` streamed as RowBinary and read completely by the client; {desc}. Table cells below = median over anchors of the per-anchor p50 (ms); each anchor: 1 warm-up + 5 timed repetitions, no cache dropping (as rev8 `i5_queries`, so warm-cache numbers). Server-side read_rows / read_bytes / SelectedMarks from `system.query_log` (by `log_comment`). Every answer is verified before timing (Q1 body bytes; Q4a sum and count against numpy over `ws.api`; Q4b stream length against varint-framed body lengths); unverified results: {sum(int(x['unverified']) for x in S)}.
Quiet machine: before each table the harness waited up to 5 min for the 1-minute load average < 1 (`loadavg_start` is stored per row); one server on cores 0-15 (`taskset`), nothing else running on the VM. Server: default `background_pool_size` 16, default merge thresholds, `max_server_memory_usage` 60 GiB (macOS rev9 8.5 GB; raised), per-query `max_memory_usage` 24 GB (macOS 6 GB; raised). DuckDB not used.

"""
for t in tags:
    rows = []
    for k in ("time", "hour", "sess"):
        for sc in ("default", "tuned"):
            x = g(t, k, sc); r = dict(k=k, sc=sc, mb=num(float(x["table_bytes"]) / 1e6, 2), q1=f"{x['q1_p50_ms']} / {x['q1_p95_ms']}", q1r=x.get("q1_read_rows", ""))
            for rn in RN:
                r[f"b_{rn}"] = x.get(f"q4b_{rn}_p50_ms", ""); r[f"a_{rn}"] = x.get(f"q4a_{rn}_p50_ms", ""); r[f"m_{rn}"] = x.get(f"q4b_{rn}_marks", ""); r[f"rd_{rn}"] = x.get(f"q4b_{rn}_read_MB", ""); r[f"n_{rn}"] = x.get(f"q4b_{rn}_rows_in_range", "")
            rows.append(r)
    cols = ["k", "sc", "mb", "q1", "q1r"] + [f"{p}_{rn}" for rn in RN for p in ("a", "b", "n", "rd", "m")]
    hdr = ["key", "scope", "table MB", "Q1 p50 / p95 ms", "Q1 rows read"] + [f"{lab} {rn}" for rn in RN for lab in ("Q4a ms", "Q4b ms", "rows", "Q4b read MB", "marks")]
    s += f"## {t}\n" + md(rows, cols, hdr) + "\n"
ratios = []
for t in tags:
    for sc in ("default", "tuned"):
        a, b = g(t, "sess", sc), g(t, "time", sc); h = g(t, "hour", sc); row = dict(t=t, sc=sc, q1=num(float(b["q1_p50_ms"]) / float(a["q1_p50_ms"]), 1), bytes=num(float(a["table_bytes"]) / float(b["table_bytes"]), 3), hb=num(float(h["table_bytes"]) / float(b["table_bytes"]), 3))
        for rn in RN:
            try: row[f"b_{rn}"] = num(float(a[f"q4b_{rn}_p50_ms"]) / float(b[f"q4b_{rn}_p50_ms"]), 2); row[f"a_{rn}"] = num(float(a[f"q4a_{rn}_p50_ms"]) / float(b[f"q4a_{rn}_p50_ms"]), 2)
            except Exception: row[f"b_{rn}"] = row[f"a_{rn}"] = ""
        ratios.append(row)
cols = ["t", "sc"] + [f"{p}_{rn}" for rn in RN for p in ("a", "b")] + ["q1", "bytes", "hb"]
hdr = ["window", "scope"] + [f"{lab} {rn}" for rn in RN for lab in ("Q4a sess/time", "Q4b sess/time")] + ["Q1 time/sess", "table bytes sess/time", "hour/time bytes"]
s += "## Session key over time key (p50 ratio; > 1 means the session key is slower), Q1 the other way round, and table bytes\n" + md(ratios, cols, hdr)
s += """
## Reading
(Statements are limited to what the tables above show; see REPORT.md for the verdict.)
* Q1 (point lookup): with the time key the lookup scans every mark (`Q1 rows read` = all rows); with the session key it reads one range. Time over session p50 ratio is in the last columns above.
* Whether the session key slows time-range reads depends on how selective the range is: compare the ratio columns of the ranges from the smallest to the whole window. The whole-window query is dominated by transferring the body column to the client.
* Hour-first key: its table bytes relative to the time key are in the last column; its range pruning is visible in the `marks` columns.
* Tuned (128 MiB blocks) tables decompress whole 128 MiB blocks for every touched block; this shows on Q1 and on small ranges.

## Caveats
* Warm cache (no drop_caches); cold-cache numbers for the session-key table are in `latency/`.
* Q4b transfers bodies over HTTP to a local client; the whole-window rows include transferring the full body column.
* The harness windows are bursty (a 15-minute range can hold a quarter of the requests), so minute-defined ranges are not selectivity-controlled; that is why the `rows` mode exists.
* Only the request view and two windows (v2d0224, ohs21), as in the design. Timestamps are harness logging instants, not server write times. Exgentic v2 (v2d0224): aggregates only leave the VM.
"""
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
