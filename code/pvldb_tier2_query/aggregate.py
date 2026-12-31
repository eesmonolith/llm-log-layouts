"""Aggregate raw logs -> results/pvldb_tier2_query/{q1_summary,q2_summary,qstar,index_storage}.csv and summary.json.
Within-run spread: SD over the 50 target means (Q1) / over timed repetitions (Q2). Across-run spread: min/max/SD of the per-run means (3 fresh-server runs).
q* = a/(a+b), a = Q1_msg - Q1_req > 0, b = Q2_req - Q2_msg > 0 (the paper's definition); a<=0 -> 'msg_dominates', b<=0 -> 'req_dominates' (no break-even)."""
import csv, os, json, math, statistics as st, collections, re
import common as X
RAW, OUT = X.RAW, X.OUT
def rd(n):
    p = os.path.join(RAW, n); return list(csv.DictReader(open(p))) if os.path.exists(p) else []
def pct(xs, q):
    s = sorted(xs); return s[max(0, math.ceil(q / 100 * len(s)) - 1)]
def wcsv(name, rows):
    if not rows: return
    keys = list(rows[0].keys())
    with open(os.path.join(OUT, name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys); w.writeheader(); w.writerows(rows)
f2 = lambda x: round(x, 3) if isinstance(x, float) else x
q1 = rd("q1_obs.csv"); q2 = rd("q2_obs.csv"); gr = rd("q2_granules.csv"); ql = rd("q2_querylog.csv")
runs = sorted({int(r["run"]) for r in q1 + q2})
# ---------------------------------------------------------------- Q1
g = collections.defaultdict(lambda: collections.defaultdict(list))
for r in q1: g[(r["tag"], r["setting"], r["variant"])][int(r["run"])].append((int(r["probe"]), float(r["wall_ms"])))
Q1M = {}  # (tag, setting, variant, run) -> mean
q1rows = []
for (tag, s, v), byrun in sorted(g.items()):
    means, p50s, p95s, sds, loads = [], [], [], [], []
    for run, obs in sorted(byrun.items()):
        vals = [x[1] for x in obs]; tm = collections.defaultdict(list)
        for p, x in obs: tm[p].append(x)
        tmeans = [st.mean(z) for z in tm.values()]
        Q1M[(tag, s, v, run)] = st.mean(vals); means.append(st.mean(vals)); p50s.append(st.median(vals)); p95s.append(pct(vals, 95)); sds.append(st.stdev(tmeans))
    q1rows.append({"log": X.TAGS[tag], "setting": s, "variant": v, "runs": len(means), "obs_per_run": len(next(iter(byrun.values()))),
                   "mean_ms_median_over_runs": f2(st.median(means)), "mean_ms_min_run": f2(min(means)), "mean_ms_max_run": f2(max(means)), "mean_ms_sd_across_runs": f2(st.stdev(means)) if len(means) > 1 else "",
                   "p50_ms_median_over_runs": f2(st.median(p50s)), "p95_ms_median_over_runs": f2(st.median(p95s)), "within_run_sd_of_target_means_median": f2(st.median(sds))})
wcsv("q1_summary.csv", q1rows)
# ---------------------------------------------------------------- Q2
g2 = collections.defaultdict(lambda: collections.defaultdict(list)); meta = {}
for r in q2:
    k = (r["tag"], r["setting"], r["view"], r["variant"], r["klass"], int(r["lit"]))
    g2[k][int(r["run"])].append(float(r["wall_ms"]))
    m = meta.setdefault(k, dict(form=r["form"], result=set(), oracle=set(), eq=set(), veq=set(), loads=[])); m["result"].add(int(r["result_sessions"])); m["oracle"].add(int(r["oracle_sessions"])); m["eq"].add(r["equals_oracle"]); m["veq"].add(r["verify_equals_oracle"])
gran = collections.defaultdict(list)
for r in gr:
    d = {}
    for part in r["explain"].split("|"):
        if part:
            n, v = part.rsplit(":", 1); a, b = v.split("/"); d[n] = (int(a), int(b))
    k = (r["tag"], r["setting"], r["view"], r["variant"], r["klass"], int(r["lit"]))
    gran[k].append(d)
tsz = {(r["db"], r["table"]): r for r in rd("table_sizes.csv") if int(r["run"]) == (runs[0] if runs else 1)}
Q2M = {}
q2rows = []
for k, byrun in sorted(g2.items()):
    tag, s, view, v, kl, lit = k
    rm = {run: st.mean(xs) for run, xs in byrun.items()}
    for run, x in rm.items(): Q2M[k + (run,)] = x
    allv = [x for xs in byrun.values() for x in xs]
    ixname = "ix_" + v
    gsel = [d[ixname][0] for d in gran[k] if ixname in d]; gtot = [d[ixname][1] for d in gran[k] if ixname in d]
    if v.startswith("base"):
        tb = "arr_api" if view == "req" else "arr_msg"; gtot_ = int(tsz.get((X.dbname(tag, s, view), tb), {}).get("marks", 0) or 0); gsel_ = ""
    else: gtot_ = st.median(gtot) if gtot else ""; gsel_ = st.median(gsel) if gsel else ""
    m = meta[k]
    q2rows.append({"log": X.TAGS[tag], "setting": s, "view": view, "variant": v, "form": m["form"], "class": kl, "literal_id": lit, "matched_sessions": "/".join(map(str, sorted(m["result"]))), "oracle_sessions": "/".join(map(str, sorted(m["oracle"]))),
                   "all_timed_equal_oracle": int(m["eq"] == {"1"} and m["veq"] == {"1"}), "n_runs": len(rm), "reps_per_run": len(next(iter(byrun.values()))),
                   "mean_ms_median_over_runs": f2(st.median(rm.values())), "mean_ms_min_run": f2(min(rm.values())), "mean_ms_max_run": f2(max(rm.values())),
                   "within_run_sd_ms_median": f2(st.median(st.stdev(xs) for xs in byrun.values() if len(xs) > 1)) if any(len(xs) > 1 for xs in byrun.values()) else "",
                   "p50_ms_pooled": f2(st.median(allv)), "p95_ms_pooled": f2(pct(allv, 95)), "granules_selected_after_index": gsel_, "granules_total": gtot_})
wcsv("q2_summary.csv", q2rows)
# index storage (run-independent; first run)
isz = [r for r in rd("index_sizes.csv") if int(r["run"]) == (runs[0] if runs else 1)]
rows = []
for r in isz:
    base = tsz.get((r["db"], r["table"]), {})
    rows.append({"db": r["db"], "table": r["table"], "index": r["index"], "type": r["type"], "index_compressed_B": r["compressed_B"], "index_uncompressed_B": r["uncompressed_B"], "index_marks_B": r["marks_B"],
                 "table_bytes_on_disk_incl_all_indexes": base.get("bytes_on_disk", ""), "table_data_compressed_B": base.get("compressed_B", "")})
wcsv("index_storage.csv", rows)
# ---------------------------------------------------------------- q*
def qstar(a, b):
    if a <= 0: return "msg_dominates", 0.0
    if b <= 0: return "req_dominates", None
    return "ok", 100 * a / (a + b)
SCEN = [("a_original", "msg_py", "base_position", "base_position"), ("b_server_q1", "msg_sql_map", "base_position", "base_position"), ("b2_server_q1_join", "msg_sql_join", "base_position", "base_position")]
IDXV = sorted({k[3] for k in g2 if not k[3].startswith("base")})
for v in IDXV: SCEN += [(f"c_indexed_{v}", "msg_py", v, v), (f"d_both_{v}", "msg_sql_map", v, v)]
SCEN += [("c_like_noindex", "msg_py", "base_like", "base_like"), ("d_like_noindex_server_q1", "msg_sql_map", "base_like", "base_like")]
qrows = []
for tag in X.TAGS:
    for s in X.SCOPES:
        for sc, q1v, rv, mv in SCEN:
            for kl in ("rare", "medium", "common"):
                perrun = collections.defaultdict(list); status = collections.Counter()
                for lit in range(3):
                    for run in runs:
                        try: a = Q1M[(tag, s, q1v, run)] - Q1M[(tag, s, "req_py", run)]; qr = Q2M[(tag, s, "req", rv, kl, lit, run)]; qm = Q2M[(tag, s, "msg", mv, kl, lit, run)]
                        except KeyError: continue
                        stt, q = qstar(a, qr - qm); status[stt] += 1
                        perrun[run].append((q, stt, a, qr - qm, lit))
                if not perrun: continue
                allq = [x[0] for z in perrun.values() for x in z if x[0] is not None]
                lit0 = [x[0] for z in perrun.values() for x in z if x[4] == 0 and x[0] is not None]
                medq_per_run = [st.median([x[0] for x in z if x[0] is not None]) for z in perrun.values() if any(x[0] is not None for x in z)]
                qrows.append({"log": X.TAGS[tag], "setting": s, "scenario": sc, "class": kl, "q1_msg_variant": q1v, "q2_variant_req": rv, "q2_variant_msg": mv,
                              "cells(literal x run)": sum(status.values()), "status_ok": status["ok"], "req_dominates": status["req_dominates"], "msg_dominates": status["msg_dominates"],
                              "qstar_pct_median": f2(st.median(allq)) if allq else "", "qstar_pct_min": f2(min(allq)) if allq else "", "qstar_pct_max": f2(max(allq)) if allq else "",
                              "qstar_pct_literal0_median_over_runs": f2(st.median(lit0)) if lit0 else "",
                              "qstar_across_run_range_of_literal_medians": (f"{f2(min(medq_per_run))}-{f2(max(medq_per_run))}" if medq_per_run else ""),
                              "a_ms_median": f2(st.median([x[2] for z in perrun.values() for x in z])), "b_ms_median": f2(st.median([x[3] for z in perrun.values() for x in z]))})
wcsv("qstar.csv", qrows)
json.dump({"runs": runs, "n_q1_obs": len(q1), "n_q2_obs": len(q2), "q2_results_not_equal_oracle": sorted({(k[0], k[1], k[2], k[3]) for k, m in meta.items() if not (m["eq"] == {"1"} and m["veq"] == {"1"})})}, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
print("ok", len(q1rows), len(q2rows), len(qrows))
