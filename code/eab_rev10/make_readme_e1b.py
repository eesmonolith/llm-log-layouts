"""writes results/eab/rev10/e1b/README.md from e1b/e1_summary_slot0.csv and the default-scope references of results/eab/linux/v2_all/inflation.csv"""
import os, sys, csv
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
R = sys.argv[1]; D = os.path.join(R, "e1b"); S = rd(os.path.join(D, "e1_summary_slot0.csv")); inf = rd(os.path.join(R, "..", "linux", "v2_all", "inflation.csv"))
def ref(view, layout, col="bytes_real_order"): return next(int(x[col]) for x in inf if x["view"] == view and x["layout"] == layout)
F = {(r["view"], r["key"], r["cfg"]): r for r in S}
G = 2 ** 30
rows = []
for r in S:
    fb = int(r["final_bytes"]); rows.append(dict(cell=f"{r['view']} / {r['key']} / {r['cfg']}", logical=num(int(r["logical_bytes"]) / 1e9, 2), final=num(fb / 1e6, 1), settled=num(int(r["settled_bytes"]) / fb, 3), parts=r["settled_parts"], aw=num(int(r["live_merge_written_B"]) / fb, 2), ar=num(int(r["live_merge_read_logical_B"]) / max(1, int(r["live_inserted_uncompressed_B"])), 2),
                                                 mp=num(int(r["live_merge_peak_B"]) / G, 2), rss=num(int(r["peak_rss_B"]) / G, 1), du=num(int(r["peak_du_B"]) / fb, 2), nm=r["live_n_merges"], fail=r["live_failed_merges"], ing=r["ingest_s"], pace=r["pace_ratio"], opt=r["optimize_s"], ld=r["loadavg_mean"], to=r["settle_timeout"]))
s = f"""# E1b: 21-day Exgentic v2 log (30 GB logical), tuned ClickHouse, live merges, real order (serial, quiet VM)

Script `code/eab_rev10/e1_live.py` with window `v2all` (`launch_e1b_sync.sh`, `summarize` here: `make_readme_e1b.py`); raw `e1_summary_slot0.csv`, `raw/series_*.csv` (1 Hz), `raw/merges_slot0.csv` (every merge). 2026-11-04. Derived data stayed on the VM (`~/llm-log-layouts/work/v2all`); Exgentic v2 has no licence, so only aggregate byte counts and timings leave the VM.

## What ran
All 21 UTC days of Exgentic agent-llm-traces-v2 as ONE log in true call-time order (9,078 sessions, 206,915 calls, 102.9-day span, mean N_a 18.8, see `results/eab/linux/v2_all/README.md`), real order only. Live merges (never stopped), harness batches paced at 20 MiB/s of request-body bytes (about 25 minutes of ingest per request-view cell), then settle (poll every 2 s, up to 1 h) and one `OPTIMIZE FINAL`. Cells: tuned (128 MiB blocks, `ZSTD(3, 27)` every column) x {{req, msg}} x {{sess, time}}, plus `tunedpart` (= tuned session key, request view, `PARTITION BY toDate(toDateTime(ts))`). Nothing else ran on the VM (all 32 cores available to the one server, `taskset 0-31`); `loadavg_mean` per cell below. Server: default `background_pool_size` 16 and default merge thresholds, `max_server_memory_usage` 40 GiB (macOS rev9 about 8.5 GB; raised; the harness process holds the 30 GB window in memory next to the server), per-query limit 24 GB, `EAB_CH_PARTS_LIMIT` = 1,000,000 (raises the insert part-count limits only; with live merges the part count is reported as `peak_parts` in the raw summary), `old_parts_lifetime` 1 s. DuckDB not used.

## Result per cell
""" + md(rows, ["cell", "logical", "final", "settled", "parts", "aw", "ar", "mp", "rss", "du", "nm", "fail", "ing", "pace", "opt", "ld", "to"],
        ["cell", "logical GB", "FINAL MB", "settled / FINAL", "parts at settle", "A_w", "A_r", "peak merge GiB (tracker)", "peak RSS GiB (kernel HWM)", "peak du / FINAL", "merges", "failed merges", "ingest s", "pace_ratio", "OPTIMIZE s", "load avg mean", "settle timeout"])
def fb(v, k, c):
    r = F.get((v, k, c)); return int(r["final_bytes"]) if r else None
rq, ms = fb("req", "sess", "tuned"), fb("msg", "sess", "tuned"); rt, mt = fb("req", "time", "tuned"), fb("msg", "time", "tuned"); rp = fb("req", "sess", "tunedpart")
s += "\n## Kill test: does the request / message collapse and the substitution hold at 30 GB?\n"
lines = []
if rq and ms: lines.append(f"* Tuned session key, request / message FINAL bytes: {rq/1e6:.1f} MB / {ms/1e6:.1f} MB = {rq/ms:.2f}x. Default scope at the same log (`results/eab/linux/v2_all/inflation.csv`, CH session key FINAL, real order): request {ref('req','CH session key, final')/1e6:.1f} MB, message {ref('msg','CH session key, final')/1e6:.1f} MB = {ref('req','CH session key, final')/ref('msg','CH session key, final'):.2f}x. Scope gain (default / tuned) at this size: request {ref('req','CH session key, final')/rq:.2f}x, message {ref('msg','CH session key, final')/ms:.2f}x.")
if rt and rq: lines.append(f"* Tuned time key over tuned session key: request {rt/rq:.2f}x" + (f", message {mt/ms:.2f}x" if mt and ms else "") + f" (default scope at this log: request {ref('req','CH time key, final')/ref('req','CH session key, final'):.2f}x, message {ref('msg','CH time key, final')/ref('msg','CH session key, final'):.2f}x).")
if rp and rq: lines.append(f"* `PARTITION BY toDate(ts)` over unpartitioned tuned session key (request view): {rp/rq:.3f}x ({rp/1e6:.1f} MB versus {rq/1e6:.1f} MB).")
lines.append(f"* References at the same log (bytes only, `results/eab/linux/v2_all`): stream `zstd-3 long27` request {ref('req','zstd-3 long27')/1e6:.1f} MB, message {ref('msg','zstd-3 long27')/1e6:.1f} MB; `long31` request {ref('req','zstd-3 long31')/1e6:.1f} MB, message {ref('msg','zstd-3 long31')/1e6:.1f} MB.")
s += "\n".join(lines) + "\n"
s += """
Memory: the merge-tracker peak and the kernel high-water RSS of the server are in the table (RSS includes the idle server and the part metadata). Failed merges are counted per cell; a failure at this size would be a finding and is listed in REPORT.md.

## Caveats
* One run per cell (no repetition: 3 to 4 hours of VM time per cell group); the E1 repetitions on the small windows show A_w ratios varying by about +-0.07.
* Real order only; the session-order counterpart at 30 GB is not run for the tuned scope, so the kill condition of E1 is not tested at this size (only the byte collapse is).
* Timestamps are harness logging instants (call end times), not server write times; the 102.9-day span has 21 active days, so the 20 MiB/s pace is a replay speed, not the original rate.
* Exgentic v2: no licence, aggregates only.
"""
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
