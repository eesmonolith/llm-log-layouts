"""writes results/eab/rev10/e7/README.md"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
D = sys.argv[1]; r = rd(os.path.join(D, "e7_ratios.csv"))
G = {}
for x in r: G.setdefault((x["tag"], x["order"], x["mean_active"], x["view"]), {})[x["window"]] = x
rows = []
for (tag, order, na, view), d in sorted(G.items(), key=lambda kv: (kv[0][0], float(kv[0][2] or 0), kv[0][3])):
    f = lambda w, k: d[w][k] if w in d else ""
    rows.append(dict(tag=tag, order=order, na=na or "(session order)" if order == "bulk" else na or "slot N=1000", view=view, s27=f("W27", "sess_MB"), t27=f("W27", "time_MB"), r27=f("W27", "time_over_sess"), r24=f("W24", "time_over_sess"), r21=f("W21", "time_over_sess")))
s = f"""# E7: crossover of tuned time key vs tuned session key at high concurrency (SEMI-SYNTHETIC)

Script `code/eab_rev10/e7_crossover.py`; summary `summarize_e7.py` -> `e7_ratios.csv`; raw `e7_cells_slot{{0,1,2}}.csv` (+ `_merges.csv`, `_parts.csv`). 2026-11-04, three byte lanes in parallel on the VM (cores 0-29), ClickHouse 26.10.2.103, limits as E2 (30 GiB server limit per lane, pool 4 with zero thresholds, query limit 24 GB; macOS rev9 used 8.5 GB / 6 GB).

## Labels (read this first)
All rows are **semi-synthetic or synthetic**. Content: public SWE-agent trajectories (`swe_agent/full3g_r4`, 3 GB) and SWE-rebench (`swe_rebench/full3g_v2`, 3 GB). Timing for `na25 / na100 / na400`: real intra-session gap sequences of GitHub-Copilot agent sessions (GHCP trace, 1 s resolution, `processed/eab_rev5/ghcp_0601.npz`) assigned to the trajectory sessions as in rev5 (`eab_rev5/replay_ts.py`, seed 1), with a synthetic Poisson session-start process whose rate is bisected so that the mean number of active sessions equals N_a (25.0, 100.0, 400.0 as logged). `n1000`: the synthetic slot model with 1,000 slots (`eab_arrival.core.arrival_order`, Exp(1) gaps). `bulk`: session order (N = 1). No row in this directory is a measurement of a production gateway.

## Cells
Per workload and order: view (req, msg) x key (sess, time) x window W in {{2^21, 2^24, 2^27}} (`ZSTD(3, W)` on every column, 128 MiB blocks, table-level), batch protocol (merges stopped during load, released, settled, `OPTIMIZE FINAL`); `bulk` only at W = 2^27. Total cells: {len({(x['tag'], x['order'], x['view'], x['window']) for x in r})} pairs (each pair = a session-key and a time-key table), no failed merges (`failed` column in `e7_ratios.csv` is 0 everywhere). Reproduction: the SWE-rebench n1000 request view at W = 2^27 gives session 12.81 MB and time 100.15 MB, the values quoted in the design note (12.8 and 100.1).

## Result: time-key bytes over session-key bytes (FINAL; `r27` = W 2^27, `r24`, `r21`)
"""
s += md(rows, ["tag", "na", "view", "s27", "t27", "r27", "r24", "r21"], ["workload", "N_a / order", "view", "sess MB (W27)", "time MB (W27)", "time/sess W=2^27", "W=2^24", "W=2^21"])
req = {x["mean_active"]: x for x in r if x["view"] == "req" and x["window"] == "W27" and x["tag"] == "full3g_r4"}
msg = [float(x["time_over_sess"]) for x in r if x["view"] == "msg"]
s += f"""
## Kill condition E7
Design falsifier: "time / sess stays under 2 at N_a = 400". Request view at the 128 MiB window: N_a = 25 -> {req['25.0']['time_over_sess']}, 100 -> {req['100.0']['time_over_sess']}, 400 -> {req['400.0']['time_over_sess']}; session order -> {[x['time_over_sess'] for x in r if x['order']=='bulk' and x['view']=='req' and x['tag']=='full3g_r4'][0]}. At N_a = 400 the ratio is above 2, so the falsifier does not fire for the request view; a crossover exists, and it grows monotonically with N_a and shrinks with the window (at W = 2^21 the ratio is {req['25.0'] and [x['time_over_sess'] for x in r if x['order']=='na25' and x['view']=='req' and x['window']=='W21'][0]} / {[x['time_over_sess'] for x in r if x['order']=='na100' and x['view']=='req' and x['window']=='W21'][0]} / {[x['time_over_sess'] for x in r if x['order']=='na400' and x['view']=='req' and x['window']=='W21'][0]}). The synthetic slot model N = 1000 gives {[x['time_over_sess'] for x in r if x['order']=='n1000' and x['view']=='req' and x['window']=='W27'][0]} at W = 2^27.
Limits of this verdict, stated plainly: (1) a long window (128 MiB) keeps the time key under 2x up to N_a = 100 in this replay, so at moderate concurrency the result is "set a long window"; (2) the factor 2.55 at N_a = 400 is modest and rests on one content set (SWE-agent, 2,097 sessions) and one seed; (3) **in the message view no crossover appears**: time/sess is {min(msg):.2f} to {max(msg):.2f} over every workload and window (maximum at W = 2^21, N_a = 400), so a gateway that stores deduplicated messages does not need the session key for bytes in this replay; (4) timing is GHCP gaps with a synthetic start process, N_a is a controlled parameter, not an observed production concurrency.
Eq. 5 prediction against these points (Figure B): not computed; the per-cell inputs (arrival distances) are not exported here.

## Caveats
* Bytes only; `*_s` columns in the raw CSVs are informational (three lanes ran concurrently).
* The sess key table is nearly constant across arrival orders (e.g. request view W27: 14.80 MB for bulk, na25, na100, na400), as in rev9.
* Timestamps: replay timestamps are synthetic (start process) or GHCP gap sequences; not server write time.
"""
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
