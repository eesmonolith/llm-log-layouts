"""Aggregate W10 raw logs -> results/pvldb_final_exp/w10_{bytes,q1,q2,qstar}.csv. Per-run statistic first (mean/p50/p95 over that run's observations), then median over the 3 fresh-server runs.
Q1: 50 targets x 5 reps = 250 observations per run. Q2: per literal 5 reps; class rows pool the 3 literals (15 obs/run); 'lit0' is the paper's literal (Table 6 protocol: one literal, 5 calls)."""
import csv, os, math, statistics as st, collections, sys
import common_fx as F
RAW, OUT = F.RAW, F.OUT
def rd(n):
    p = os.path.join(RAW, n); return list(csv.DictReader(open(p))) if os.path.exists(p) else []
def pct(xs, q): s = sorted(xs); return s[max(0, math.ceil(q / 100 * len(s)) - 1)]
def w(name, rows):
    if rows:
        with open(os.path.join(OUT, name), "w", newline="") as f: wr = csv.DictWriter(f, fieldnames=list(rows[0])); wr.writeheader(); wr.writerows(rows)
f = lambda x: round(x, 3)
LOG = {"v2r0421": "B", "ohs21": "A"}
SUF = os.environ.get("W10_SUF", "")  # "_t2": A Q2 rerun with max_threads=2
# bytes
byt = []
for r in rd("build_cells.csv"):
    if r["state"] == "final" and r.get("layout"):
        byt.append(dict(log=LOG[r["tag"]], setting=r["setting"], layout=r["layout"], bytes=int(r["bytes"]), uncompressed_B=int(r["uncompressed_B"]), rows=r["rows"], failed_merges=r["failed_all"], merge_peak_all_B=r["merge_peak_all_B"], parts=r["parts"]))
bb = {(b["log"], b["setting"], b["layout"]): b["bytes"] for b in byt}
for b in byt:
    b["ratio_to_msg"] = f(b["bytes"] / bb[(b["log"], b["setting"], "msg")]) if (b["log"], b["setting"], "msg") in bb else ""
    b["ratio_to_req"] = f(b["bytes"] / bb[(b["log"], b["setting"], "req")]) if (b["log"], b["setting"], "req") in bb else ""
w("w10_bytes.csv", sorted(byt, key=lambda b: (b["log"], b["setting"], b["layout"])))
# Q1
g = collections.defaultdict(lambda: collections.defaultdict(list))
for r in rd("q1_obs.csv"): g[(LOG[r["tag"]], r["setting"], r["variant"])][int(r["run"])].append(float(r["wall_ms"]))
Q1 = {}; rows = []
for k, byrun in sorted(g.items()):
    means = [st.mean(v) for v in byrun.values()]; p50 = [st.median(v) for v in byrun.values()]; p95 = [pct(v, 95) for v in byrun.values()]
    Q1[k] = st.median(means); rows.append(dict(log=k[0], setting=k[1], variant=k[2], runs=len(byrun), obs_per_run=len(next(iter(byrun.values()))), mean_ms=f(st.median(means)), mean_ms_min_run=f(min(means)), mean_ms_max_run=f(max(means)), p50_ms=f(st.median(p50)), p95_ms=f(st.median(p95))))
w("w10_q1.csv", rows)
# Q2
g2 = collections.defaultdict(lambda: collections.defaultdict(list)); bad = collections.Counter()
for r in rd(f"q2_obs{SUF}.csv"):
    if r["equals_oracle"] != "1" or r["verify_equals_oracle"] != "1": bad[(r["tag"], r["setting"], r["layout"])] += 1
    g2[(LOG[r["tag"]], r["setting"], r["layout"], r["klass"], "all")][int(r["run"])].append(float(r["wall_ms"]))
    g2[(LOG[r["tag"]], r["setting"], r["layout"], r["klass"], "lit" + r["lit"])][int(r["run"])].append(float(r["wall_ms"]))
Q2 = {}; rows = []
for k, byrun in sorted(g2.items()):
    means = [st.mean(v) for v in byrun.values()]; p50 = [st.median(v) for v in byrun.values()]; p95 = [pct(v, 95) for v in byrun.values()]
    Q2[k] = st.median(means)
    if k[4] in ("all", "lit0"): rows.append(dict(log=k[0], setting=k[1], layout=k[2], klass=k[3], scope=k[4], runs=len(byrun), obs_per_run=len(next(iter(byrun.values()))), mean_ms=f(st.median(means)), mean_ms_min_run=f(min(means)), mean_ms_max_run=f(max(means)), p50_ms=f(st.median(p50)), p95_ms=f(st.median(p95))))
w(f"w10_q2{SUF}.csv", rows)
with open(os.path.join(OUT, f"w10_oracle_mismatches{SUF}.txt"), "w") as fh: fh.write(f"Q2 observations not equal to oracle: {sum(bad.values())} {dict(bad)}\n")
# break-even: X = layout with cheaper Q1, Y = cheaper Q2
def qs(a_q1, a_q2, b_q1, b_q2):
    a = b_q1 - a_q1; b = a_q2 - b_q2  # X=a-layout, Y=b-layout
    if a <= 0: return "Y_dominates", a, b, ""
    if b <= 0: return "X_dominates", a, b, ""
    return "ok", a, b, 100 * a / (a + b)
PAIRS = [("req_py", "req", "msg_py", "msg"), ("typ_py", "typ", "msg_py", "msg"), ("typ_sql", "typ", "msg_py", "msg"), ("req_py", "req", "typ_py", "typ")]
rows = []
for (lg, s, v), _ in sorted(Q1.items()):
    pass
for lg in LOG.values():
    for s in ("Default", "B16", "B128"):
        for xq, xl, yq, yl in PAIRS:
            if (lg, s, xq) not in Q1 or (lg, s, yq) not in Q1: continue
            for kl in ("rare", "medium", "common"):
                for sc in ("lit0", "all"):
                    kx, ky = (lg, s, xl, kl, sc), (lg, s, yl, kl, sc)
                    if kx in Q2 and ky in Q2:
                        stt, a, b, q = qs(Q1[(lg, s, xq)], Q2[kx], Q1[(lg, s, yq)], Q2[ky])
                        rows.append(dict(log=lg, setting=s, X=xq, Y=yq, klass=kl, scope=sc, status=stt, a_ms=f(a), b_ms=f(b), qstar_pct=f(q) if q != "" else ""))
w(f"w10_qstar{SUF}.csv", rows)
print("done", len(byt), "bytes rows")
