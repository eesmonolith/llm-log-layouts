"""Collect the per-window results of run_real_agent / analyze_real_agent / predict_ghcp_style into results/eab/rev6/real_agent/summary_{windows,inflation,predictors}.csv and print markdown tables.
usage: python -I code/eab_rev6/summarize_real_agent.py <real_agent_dir> <tag> [<tag> ...]"""
import csv, json, os, sys
D = sys.argv[1]; tags = sys.argv[2:]
W, I, PR = [], [], []
LAY = [("zstd-3 default (2 MiB)", ("api", "zstd_stream", "z3_default", "stream")), ("zstd-3 long27 (128 MiB)", ("api", "zstd_stream", "z3_long27", "stream")),
       ("zstd-3 long31 (2 GiB)", ("api", "zstd_stream", "z3_long31", "stream")), ("Parquet 16 MiB", ("api", "parquet", "F16MiB", "files")),
       ("CH time key final", ("api", "clickhouse", "timekey", "final")), ("CH session key final", ("api", "clickhouse", "sidkey", "final")),
       ("PostgreSQL pglz", ("api", "postgresql", "pglz", "heap+toast+index")), ("msg view zstd-3 default", ("norm", "zstd_stream", "z3_default", "stream")),
       ("msg view CH time key final", ("norm", "clickhouse", "timekey", "final"))]
for t in tags:
    d = os.path.join(D, t)
    if not os.path.exists(os.path.join(d, "real_inflation.csv")): print("missing", t); continue
    modes = list(csv.DictReader(open(os.path.join(d, "modes.csv"))))[0]
    st = [r for r in csv.DictReader(open(os.path.join(d, "arrival_stats.csv"))) if r["N"] == "0"]
    sc = {r["N"]: r for r in csv.DictReader(open(os.path.join(d, "mechanism", "scope_direct.csv")))}
    ls = {}
    for base in ("exgentic", "openhands"):
        p = f"processed/eab/{base}/{t}/loader_stats.json"
        if os.path.exists(p): ls = json.load(open(p)); break
    s0, s1 = sc["0"], sc["1"]
    W.append(dict(tag=t, sessions=int(s0["sessions"]), requests=int(s0["requests"]), api_GB=round(float(s0["api_body_bytes"]) / 1e9, 3), F_api_over_msg=round(float(s0["F_api_over_msg"]), 2),
                  resent_frac=round(float(s0["resent_frac"]), 3), mean_active_real=float(modes["mean_active_sessions"]), matched_slot_N=modes["matched_synthetic_N"],
                  gap_bytes_wp50_MB_real=round(float(st[0]["gap_bytes_wp50"]) / 1e6, 2) if st else "", inscope_2MiB_real=round(float(s0["inscope_z2M"]), 3), inscope_2MiB_bulk=round(float(s1["inscope_z2M"]), 3),
                  inscope_128MiB_real=round(float(s0["inscope_z128M"]), 3), **{k: v for k, v in ls.items() if k in ("dropped_failed_or_empty", "mutated_history", "inherited_ts", "non_monotone_fixed")}))
    R = list(csv.DictReader(open(os.path.join(d, "real_inflation.csv"))))
    key = lambda r: (r["view"], r["layout"], r["config"], r["state"])
    for name, k in LAY:
        row = dict(tag=t, layout=name)
        for lab in ("real", "slot_matched"):
            x = [r for r in R if r["label"] == lab and key(r) == k]
            if x: row[f"infl_{lab}"] = round(float(x[0]["inflation"]), 3); row[f"MB_{lab}"] = round(float(x[0]["bytes"]) / 1e6, 2)
            if x and x[0].get("pred_theta1"): row[f"eq5_theta1_{lab}"] = round(float(x[0]["pred_theta1"]), 3)
        b = [r for r in R if r["label"] == "bulk" and key(r) == k]
        if b: row["MB_bulk"] = round(float(b[0]["bytes"]) / 1e6, 2)
        I.append(row)
    p = os.path.join(d, "ghcp_style_vs_measured.csv")
    if os.path.exists(p):
        for r in csv.DictReader(open(p)):
            PR.append(dict(tag=t, mode=r["mode"], b=r["b_label"], layout=r["layout"], pred=round(float(r["pred_inflation_ghcp_style"]), 3), meas=round(float(r["measured_inflation"]), 3),
                           ratio=round(float(r["ratio_pred_over_meas"]), 3), eq5_exact_bytes=round(float(r["pred_from_bytes_exact"]), 3), F_pred=round(float(r["F_pred"]), 2)))
def wr(name, rows):
    if not rows: return
    keys = []
    for r in rows:
        for k in r:
            if k not in keys: keys.append(k)
    with open(os.path.join(D, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, keys); w.writeheader(); w.writerows(rows)
wr("summary_windows.csv", W); wr("summary_inflation.csv", I); wr("summary_predictors.csv", PR)
for r in W: print(r)
for r in I: print(r)
for r in PR: print(r)
