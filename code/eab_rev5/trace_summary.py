"""Collect trace_scope outputs into one headline table. usage: python -I code/eab_rev5/trace_summary.py <trace_scope_dir>"""
import csv, glob, os, sys
D = sys.argv[1]
def rd(pat):
    out = []
    for f in sorted(glob.glob(os.path.join(D, pat))):
        out += list(csv.DictReader(open(f)))
    return out
A, S, E = rd("arrival_*_*.csv") + rd("arrival_qwen.csv") + rd("arrival_mooncake_burst.csv"), None, None
A = {(r["trace"], r["b"]): r for r in rd("arrival_*.csv")}
S = {}
for r in rd("scope_*.csv"):
    S[(r["trace"], r["b"], r["scope"])] = r
E = {}
for r in rd("eq5_*.csv"):
    E[(r["trace"], r["b"], r["layout"], r["theta_set"])] = r
rows = []
f = lambda x, n=3: "" if x in ("", None) else round(float(x), n)
for (tr, b), a in A.items():
    if "@" in tr:
        continue
    row = dict(trace=tr, b=b, conversations=a["conversations"], requests=a["requests"], span_h=f(float(a["span_s"]) / 3600, 2), MB_per_s=f(a["MB_per_s"]),
               Na_mean=f(a["Na_mean"], 1), Nrecent60=f(a.get("Nrecent60_mean"), 1), F=f(a.get("F"), 2), resent_share=f(a.get("resent_share")),
               gap_p50_s=f(a.get("gap_s_p50"), 1), d_wp50_MB=f(float(a["d_wp50_B"]) / 1e6, 2) if a.get("d_wp50_B") else "")
    for sc in ("64KiB", "1MiB", "2MiB", "16MiB", "128MiB", "2GiB"):
        s = S.get((tr, b, sc))
        row["inscope_N_" + sc] = f(s["inscope_N"]) if s else ""
    s = S.get((tr, b, "2MiB")); row["inscope_bulk_2MiB"] = f(s["inscope_1"]) if s else ""
    for lay, nm in (("zstd3_default_2MiB", "z2M"), ("zstd3_long27_128MiB", "z128M"), ("zstd3_long31_2GiB", "z2G"), ("clickhouse_timekey_1MiB_soft", "chtk")):
        for th in ("one", "agent_min"):
            e = E.get((tr, b, lay, th))
            row[f"I_{nm}_{th}"] = f(e["pred_inflation"], 2) if e else ""
    rows.append(row)
keys = list(rows[0].keys())
with open(os.path.join(D, "headline_traces.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys); w.writeheader(); w.writerows(rows)
for r in rows:
    if r["b"] == "4":
        print(r["trace"], {k: r[k] for k in ("Na_mean", "Nrecent60", "F", "resent_share", "inscope_N_2MiB", "inscope_N_128MiB", "inscope_N_2GiB", "I_z2M_one", "I_z2M_agent_min", "I_z128M_one", "I_z2G_one")})
