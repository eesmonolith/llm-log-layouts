"""Aggregate W8 (prefix-delta) raw logs -> results/pvldb_final_exp/w8_{q1_paper50,q1_by_depth,q2,qstar}.csv"""
import csv, os, math, statistics as st, collections
import common_fx as F
RAW, OUT = F.RAW, F.OUT; LOG = {"v2r0421": "B", "ohs21": "A"}
def rd(n):
    p = os.path.join(RAW, n); return list(csv.DictReader(open(p))) if os.path.exists(p) else []
def pct(xs, q): s = sorted(xs); return s[max(0, math.ceil(q / 100 * len(s)) - 1)]
def w(name, rows):
    if rows:
        with open(os.path.join(OUT, name), "w", newline="") as f: wr = csv.DictWriter(f, fieldnames=list(rows[0])); wr.writeheader(); wr.writerows(rows)
f = lambda x: round(x, 3)
q1 = rd("w8_q1_obs.csv"); g = collections.defaultdict(lambda: collections.defaultdict(list)); gd = collections.defaultdict(lambda: collections.defaultdict(list))
for r in q1:
    k = (LOG[r["tag"]], r["setting"], r["variant"]); v = float(r["wall_ms"])
    if r["target_set"].startswith("paper50"): g[k][int(r["run"])].append(v)
    if "strat" in r["target_set"]: gd[k + (int(r["depth"]),)][int(r["run"])].append(v)
Q1 = {}; rows = []
for k, br in sorted(g.items()):
    m = [st.mean(v) for v in br.values()]; Q1[k] = st.median(m)
    rows.append(dict(log=k[0], setting=k[1], variant=k[2], runs=len(br), obs_per_run=len(next(iter(br.values()))), mean_ms=f(st.median(m)), mean_ms_min_run=f(min(m)), mean_ms_max_run=f(max(m)), p50_ms=f(st.median([st.median(v) for v in br.values()])), p95_ms=f(st.median([pct(v, 95) for v in br.values()]))))
w("w8_q1_paper50.csv", rows); rows = []
for k, br in sorted(gd.items()):
    m = [st.mean(v) for v in br.values()]
    rows.append(dict(log=k[0], setting=k[1], variant=k[2], depth=k[3], runs=len(br), obs_per_run=len(next(iter(br.values()))), mean_ms=f(st.median(m)), p50_ms=f(st.median([st.median(v) for v in br.values()])), p95_ms=f(st.median([pct(v, 95) for v in br.values()]))))
w("w8_q1_by_depth.csv", rows)
# Q2: dlt from w8_q2_obs; req/msg from W10 files (B: q2_obs.csv, A: q2_obs_bs256_rs.csv are different block settings; reported separately in W10)
g2 = collections.defaultdict(lambda: collections.defaultdict(list)); bad = 0
for r in rd("w8_q2_obs.csv"):
    if r["equals_oracle"] != "1" or r["verify_equals_oracle"] != "1": bad += 1
    for sc in ("all", "lit" + r["lit"]): g2[(LOG[r["tag"]], r["setting"], "dlt", r["klass"], sc)][int(r["run"])].append(float(r["wall_ms"]))
Q2 = {}; rows = []
for k, br in sorted(g2.items()):
    m = [st.mean(v) for v in br.values()]; Q2[k] = st.median(m)
    if k[4] in ("all", "lit0"): rows.append(dict(log=k[0], setting=k[1], layout=k[2], klass=k[3], scope=k[4], runs=len(br), obs_per_run=len(next(iter(br.values()))), mean_ms=f(st.median(m)), p50_ms=f(st.median([st.median(v) for v in br.values()])), p95_ms=f(st.median([pct(v, 95) for v in br.values()]))))
w("w8_q2.csv", rows); open(os.path.join(OUT, "w8_oracle_mismatches.txt"), "w").write(f"W8 Q2 observations not equal to oracle: {bad}\n")
