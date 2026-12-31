"""writes results/eab/rev10/e1/README.md (run summarize_e1.py first)"""
import os, sys, statistics as st, csv, glob
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
D = sys.argv[1]; pairs = rd(os.path.join(D, "e1_pairs.csv")); ver = rd(os.path.join(D, "e1_verdict.csv")); traj = rd(os.path.join(D, "e1_trajectory.csv"))
summ = [r for f in sorted(glob.glob(os.path.join(D, "e1_summary_slot?.csv"))) for r in csv.DictReader(open(f))]
f20 = [v for v in ver if float(v["mibps"]) == 20]
def V(view, key, cfg): return next((v for v in f20 if v["view"] == view and v["key"] == key and v["cfg"] == cfg), None)
pr = [V("req", "sess", "tuned"), V("msg", "sess", "tuned")]
allaw = [float(p["Aw_ratio"]) for p in pairs if float(p["mibps"]) == 20]
tune_all = [float(p["Aw_ratio"]) for p in pairs if float(p["mibps"]) == 20 and p["cfg"] == "tuned"]
fired = [v for v in f20 if float(v["Aw_ratio_median"]) > 1.5]
s = f"""# E1: live merges, real order versus session order (rewrite bytes, convergence, size trajectory)

Script `code/eab_rev10/e1_live.py` (harness `common10.py`), summaries `summarize_e1.py` -> `e1_pairs.csv`, `e1_verdict.csv`, `e1_trajectory.csv`; raw: `e1_summary_slot{{0,1,2}}.csv` (one row per cell), `raw/series_<cell>.csv` (1 Hz series: inserted MiB, active / inactive bytes, du, tmp bytes, parts, running merges, merge tracker, RSS, loadavg), `raw/merges_slot*.csv` (every merge from `system.part_log`). 2026-11-04.

## What ran
{len(summ)} cells in total. Merges were never stopped. Replay: harness batches (<= 1000 requests or 4 MiB of bodies) paced at 20 MiB/s of request-body bytes for both views (`pace_ratio` = ingest seconds over the ideal; it is between {min(float(r['pace_ratio']) for r in summ if r['pace_ratio']):.3f} and {max(float(r['pace_ratio']) for r in summ if r['pace_ratio']):.3f} over all cells; values above 1.0 mean the inserts were slower than the pace; see `e1_summary_slot*.csv`), real arrival order (`calls.parquet` timestamps, as rev9) versus session order ('bulk'). 8 windows x {{req, msg}} x {{sess, time}} x {{default, tuned}} x {{real, bulk}} = 128 cells at 20 MiB/s, plus 8 cells at 2 MiB/s (v2d0224 and ohs21, real order, session key, default and tuned, both views). default = `ZSTD(3)` every column, default blocks; tuned = 128 MiB blocks, `ZSTD(3, 27)` every column (rev9 tuned). After the last insert the harness polls every 2 s until no merge runs and (bytes, parts) are unchanged for three polls, records that state ('settled'), then runs `OPTIMIZE FINAL` once. A_w = compressed bytes written by merges before `OPTIMIZE FINAL` (failed attempts excluded) over FINAL bytes; A_r = logical (uncompressed) bytes read by those merges over logical bytes inserted (`part_log`, by table UUID).

## Environment, limits, contention (state of what changed against macOS rev9)
GCP n2-standard-32 (32 vCPU Xeon 2.80 GHz, 125 GB), ClickHouse 26.10.2.103, `results/eab/rev10/env.json`. Three lanes ran at the same time on private servers pinned to cores 0-9, 10-19, 20-29 (nothing else on the VM; byte jobs were not started while E1 ran). Because the lanes shared the machine, timing columns include the contention of the other two lanes; the 1-minute load average during cells is in `loadavg_mean` (`e1_pairs.csv`: `loadavg_real`, `loadavg_bulk`). Real and bulk cells of a pair ran in the same lane back to back, so they saw the same load pattern, but not at the same time.
Server settings: default `background_pool_size` 16 and default merge thresholds (production-like; E2 used pool 4), `max_server_memory_usage` 30 GiB per lane (macOS rev9: about 8.5 GB; raised), per-query `max_memory_usage` 24 GB (macOS 6 GB; raised), `old_parts_lifetime = 1` s so `du` measures transients. DuckDB is not used. Failed merges (code 241) in this experiment: {sum(int(float(r['live_failed_merges'] or 0)) for r in summ)} (`live_failed_merges`).

## KILL CONDITION E1
Statement: if live real-order merge rewrite exceeds session order by more than 1.5x at the median, the reorganization-budget claim regains its causal clause.
Median over the 8 windows of A_w(real) / A_w(session order) at 20 MiB/s (`e1_verdict.csv`; full table below):
"""
rows = [dict(v, mn=v["Aw_ratio_min"], mx=v["Aw_ratio_max"]) for v in f20]
s += md(rows, ["view", "key", "cfg", "n_windows", "Aw_ratio_median", "mn", "mx", "n_over_1p5", "Ar_ratio_median", "n_not_converged_real", "n_not_converged_bulk", "final_ratio_median"], ["view", "key", "config", "windows", "median A_w real/bulk", "min", "max", "windows > 1.5", "median A_r real/bulk", "windows never within 1.05x FINAL (real)", "(bulk)", "median FINAL bytes real/bulk"])
if pr[0] and pr[1]:
    s += f"\nPrimary rows (tuned, session key): request view median {pr[0]['Aw_ratio_median']} (range {pr[0]['Aw_ratio_min']} to {pr[0]['Aw_ratio_max']}, {pr[0]['n_over_1p5']} of {pr[0]['n_windows']} windows above 1.5), message view median {pr[1]['Aw_ratio_median']} (range {pr[1]['Aw_ratio_min']} to {pr[1]['Aw_ratio_max']}, {pr[1]['n_over_1p5']} of {pr[1]['n_windows']} windows above 1.5). "
s += f"Over all {len(allaw)} real/bulk pairs at 20 MiB/s the median ratio is {st.median(allaw):.3f} (min {min(allaw):.3f}, max {max(allaw):.3f}); {sum(x > 1.5 for x in allaw)} pairs exceed 1.5. "
s += ("**Verdict: the kill condition does NOT fire for the primary rows or for any (view, key, config) median" if not fired else f"**Verdict: the kill condition FIRES in {len(fired)} (view, key, config) group(s): " + "; ".join(f"{v['view']}/{v['key']}/{v['cfg']} median {v['Aw_ratio_median']}" for v in fired) + ". The earlier causal clause is not removed for those groups") + " (see the table for per-group medians; the single-window spread is large and is listed per window below).**\n"

s += "\n## Beyond the pre-stated condition: size during ingest and settled state (20 MiB/s; medians over the 8 windows)\n"
rows = []
for v in ("req", "msg"):
    for k in ("sess", "time"):
        for c in ("default", "tuned"):
            tx = [float(r["ratio_median"]) for r in traj if float(r["mibps"]) == 20 and r["view"] == v and r["key"] == k and r["cfg"] == c]
            px = [r for r in pairs if float(r["mibps"]) == 20 and r["view"] == v and r["key"] == k and r["cfg"] == c]
            if tx and px: rows.append(dict(v=v, k=k, c=c, t=num(st.median(tx), 3), tmax=num(max(float(r["ratio_max"]) for r in traj if float(r["mibps"]) == 20 and r["view"] == v and r["key"] == k and r["cfg"] == c), 2),
                                            sr=num(st.median(float(r["settled_over_final_real"]) for r in px), 3), sb=num(st.median(float(r["settled_over_final_bulk"]) for r in px), 3),
                                            pr=num(st.median(float(r["peak_active_over_final_real"]) for r in px), 2), pb=num(st.median(float(r["peak_active_over_final_bulk"]) for r in px), 2),
                                            mr=num(st.median(float(r["peak_merge_GiB_real"]) for r in px), 2), mb=num(st.median(float(r["peak_merge_GiB_bulk"]) for r in px), 2)))
s += md(rows, ["v", "k", "c", "t", "tmax", "sr", "sb", "pr", "pb", "mr", "mb"], ["view", "key", "config", "active bytes real/bulk at equal inserted MiB (median of per-window medians)", "max over windows of the per-pair maximum", "settled / FINAL real", "bulk", "peak active / FINAL real", "bulk", "peak merge GiB real", "bulk"])
aw = {(v["view"], v["key"], v["cfg"]): v["Aw_ratio_median"] for v in f20}
s += f"\nReading (descriptive; the only verdict claimed is the pre-stated condition above): the merge tracker peak is the same in both orders (last two columns), as in the rev9 batch data. The compressed rewrite A_w is larger in real order for the tuned session-key tables (median ratio {aw[('req','sess','tuned')]} request view, {aw[('msg','sess','tuned')]} message view) and about equal for the tuned time key ({aw[('req','time','tuned')]} / {aw[('msg','time','tuned')]}) and for the default tables ({aw[('req','sess','default')]} / {aw[('msg','sess','default')]} session key); the logical rewrite A_r is not larger in real order. The size during ingest (active bytes) is above the session-order trajectory for the tuned request tables, and live merges in the request view more often stop above 1.05 x FINAL in real order (column 'windows never within 1.05x FINAL' above).\n"
s += "\n## Per window, tuned session key (20 MiB/s)\n"
rows = [dict(p, tr=f"{p['t105_real_s']}/{p['t105_bulk_s']}") for p in pairs if float(p["mibps"]) == 20 and p["cfg"] == "tuned" and p["key"] == "sess"]
s += md(rows, ["tag", "view", "final_real_B", "final_bulk_B", "Aw_real", "Aw_bulk", "Aw_ratio", "Ar_ratio", "tr", "settled_over_final_real", "settled_over_final_bulk", "peak_merge_GiB_real", "peak_merge_GiB_bulk", "peak_rss_GiB_real", "failed_real"],
        ["window", "view", "FINAL real B", "FINAL bulk B", "A_w real", "A_w bulk", "ratio", "A_r ratio", "t1.05 real/bulk s", "settled / FINAL real", "bulk", "peak merge GiB real", "bulk", "peak RSS GiB real", "failed"])
s += "\nt1.05 = seconds after the last insert until active bytes stay <= 1.05 x FINAL until the settle point; empty (nan) = the settled state never reached 1.05 x FINAL (live merges stop at a state that `OPTIMIZE FINAL` still reduces).\n"
s += "\n## Size trajectory: active bytes real / bulk at equal inserted MiB (median over 50 points, per pair; `e1_trajectory.csv`)\n"
rows = [t for t in traj if float(t["mibps"]) == 20 and t["key"] == "sess"]
s += md(rows, ["tag", "view", "cfg", "ratio_median", "ratio_min", "ratio_max"], ["window", "view", "config", "median", "min", "max"])
slow = [r for r in summ if float(r["mibps"]) == 2]
if slow:
    fast = {(r["tag"], r["view"], r["key"], r["cfg"], r["order"]): r for r in summ if float(r["mibps"]) == 20}
    rows = []
    for r in slow:
        f = fast.get((r["tag"], r["view"], r["key"], r["cfg"], r["order"]))
        if f: rows.append(dict(tag=r["tag"], view=r["view"], cfg=r["cfg"], aw2=num(float(r["live_merge_written_B"]) / float(r["final_bytes"]), 2), aw20=num(float(f["live_merge_written_B"]) / float(f["final_bytes"]), 2), set2=num(float(r["settled_bytes"]) / float(r["final_bytes"]), 3), set20=num(float(f["settled_bytes"]) / float(f["final_bytes"]), 3), n2=r["live_n_merges"], n20=f["live_n_merges"], pm2=num(float(r["live_merge_peak_B"]) / 2**30, 2), pm20=num(float(f["live_merge_peak_B"]) / 2**30, 2), pace=r["pace_ratio"]))
    s += "\n## Rate dependence (real order, session key): 2 MiB/s versus 20 MiB/s\n" + md(rows, ["tag", "view", "cfg", "aw2", "aw20", "set2", "set20", "n2", "n20", "pm2", "pm20", "pace"], ["window", "view", "config", "A_w 2 MiB/s", "A_w 20 MiB/s", "settled/FINAL 2", "20", "merges 2", "merges 20", "peak merge GiB 2", "20", "pace_ratio (2 MiB/s)"])
s += """
## Caveats
* A_w uses compressed bytes of merge outputs from `system.part_log`; the FINAL `OPTIMIZE` merge is excluded from A_w (counted separately as `fin_*` in the raw summary).
* Convergence time is dominated by the 2 s polling and the 3-poll stability rule (about 8 s floor); the real information is whether 1.05 x FINAL is reached at all.
* The memory columns are the merge tracker (`peak_memory_usage`) and sampled RSS (1 Hz, whole server tree); see E2 for why they differ.
* Lanes were concurrent, so absolute seconds are not comparable with a quiet single-lane run; ratios between real and bulk of the same lane are.
* The 8 windows have 0.06 to 3.3 GB logical; all bytes small, as in the design note.
* Timestamps of the windows are harness logging instants (`calls.parquet ts`), not server write times. Exgentic v2: aggregates only.
"""
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
