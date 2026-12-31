"""Aggregate DuckDB W7 raw logs -> results/pvldb_final_exp/w7_{q1,q2,qstar,bytes_ratio}.csv. Same statistics as W10 (per-run mean/p50/p95, median over runs)."""
import csv, os, math, statistics as st, collections
import common_fx as F
RAW, OUT = F.RAW, F.OUT
def rd(n):
    p = os.path.join(RAW, n); return list(csv.DictReader(open(p))) if os.path.exists(p) else []
def pct(xs, q): s = sorted(xs); return s[max(0, math.ceil(q / 100 * len(s)) - 1)]
def w(name, rows):
    if rows:
        with open(os.path.join(OUT, name), "w", newline="") as f: wr = csv.DictWriter(f, fieldnames=list(rows[0])); wr.writeheader(); wr.writerows(rows)
f = lambda x: round(x, 3)
g = collections.defaultdict(lambda: collections.defaultdict(list))
for r in rd("w7_q1_obs.csv"): g[(r["log"], r["config"], r["layout"])][int(r["run"])].append(float(r["wall_ms"]))
Q1 = {}; rows = []
for k, br in sorted(g.items()):
    m = [st.mean(v) for v in br.values()]; Q1[k] = st.median(m)
    rows.append(dict(log=k[0], config=k[1], layout=k[2], runs=len(br), obs_per_run=len(next(iter(br.values()))), mean_ms=f(st.median(m)), mean_ms_min_run=f(min(m)), mean_ms_max_run=f(max(m)), p50_ms=f(st.median([st.median(v) for v in br.values()])), p95_ms=f(st.median([pct(v, 95) for v in br.values()]))))
w("w7_q1.csv", rows)
g2 = collections.defaultdict(lambda: collections.defaultdict(list)); bad = 0
for r in rd("w7_q2_obs.csv"):
    if r["equals_oracle"] != "1" or r["verify_equals_oracle"] != "1": bad += 1
    for sc in ("all", "lit" + r["lit"]): g2[(r["log"], r["config"], r["layout"], r["klass"], sc)][int(r["run"])].append(float(r["wall_ms"]))
Q2 = {}; rows = []
for k, br in sorted(g2.items()):
    m = [st.mean(v) for v in br.values()]; Q2[k] = st.median(m)
    if k[4] in ("all", "lit0"): rows.append(dict(log=k[0], config=k[1], layout=k[2], klass=k[3], scope=k[4], runs=len(br), obs_per_run=len(next(iter(br.values()))), mean_ms=f(st.median(m)), mean_ms_min_run=f(min(m)), mean_ms_max_run=f(max(m)), p50_ms=f(st.median([st.median(v) for v in br.values()])), p95_ms=f(st.median([pct(v, 95) for v in br.values()]))))
w("w7_q2.csv", rows); open(os.path.join(OUT, "w7_oracle_mismatches.txt"), "w").write(f"DuckDB Q2 observations not equal to oracle: {bad}\n")
rows = []
for (lg, cfg, lay), _ in sorted(Q1.items()):
    if lay != "req": continue
    for kl in ("rare", "medium", "common"):
        for sc in ("lit0", "all"):
            kx, ky = (lg, cfg, "req", kl, sc), (lg, cfg, "msg", kl, sc)
            if (lg, cfg, "msg") in Q1 and kx in Q2 and ky in Q2:
                a = Q1[(lg, cfg, "msg")] - Q1[(lg, cfg, "req")]; b = Q2[kx] - Q2[ky]
                s = "ok" if a > 0 and b > 0 else ("msg_dominates" if a <= 0 else "req_dominates")
                rows.append(dict(log=lg, config=cfg, klass=kl, scope=sc, status=s, a_ms=f(a), b_ms=f(b), qstar_pct=f(100 * a / (a + b)) if s == "ok" else "", q1_req=f(Q1[(lg, cfg, "req")]), q1_msg=f(Q1[(lg, cfg, "msg")]), q2_req=f(Q2[kx]), q2_msg=f(Q2[ky])))
w("w7_qstar.csv", rows)
