"""rev7 item 1: collect arrival_bytes.csv of every window (rev6 outputs for d0224, d0128, v2d0224, v2d0503, ohs21, ohs22; rev7 outputs for v2d0423, v2d0128 and the random windows) into
results/eab/rev7/matrix_all.csv (long format: tag, state in {bulk, real}, view in {req, msg}, layout, config, ckstate, MB), matrix_inflation.csv (real / bulk), smallest.csv (best layout per window and state),
msg_vs_req.csv (msg/req byte ratio per layout family) and model_error.csv (Eq. 5 theta=1 prediction vs measured inflation per layout, request view; message view prediction = 1 because no re-sent bytes remain).
usage: python -I code/eab_rev7/summarize_matrix.py"""
import csv, os, sys, json
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
R6 = os.path.join(ROOT, "results/eab/rev6/real_agent"); R7 = os.path.join(ROOT, "results/eab/rev7/matrix"); OUT = os.path.join(ROOT, "results/eab/rev7")
WIN = [("d0224", R6), ("d0128", R6), ("v2d0224", R6), ("v2d0503", R6), ("ohs21", R6), ("ohs22", R6), ("v2d0423", R7), ("v2d0128", R7), ("v2r0125", R7), ("v2r0412", R7), ("v2r0421", R7)]
FAM = {("zstd_stream", "z3_default", "stream"): "zstd-3 default (2 MiB)", ("zstd_stream", "z3_long27", "stream"): "zstd-3 long27", ("zstd_stream", "z3_long31", "stream"): "zstd-3 long31",
       ("parquet", "F16MiB", "files"): "Parquet 16 MiB", ("parquet", "F128MiB", "files"): "Parquet 128 MiB",
       ("clickhouse", "sidkey", "premerge"): "CH session key, pre-merge", ("clickhouse", "sidkey", "merged"): "CH session key, merged", ("clickhouse", "sidkey", "final"): "CH session key, OPTIMIZE FINAL",
       ("clickhouse", "timekey", "premerge"): "CH time key, pre-merge", ("clickhouse", "timekey", "merged"): "CH time key, merged", ("clickhouse", "timekey", "final"): "CH time key, OPTIMIZE FINAL",
       ("postgresql", "pglz", "heap+toast+index"): "PostgreSQL pglz"}
STORE = {k for k, v in FAM.items() if not v.startswith("zstd")}
long, infl, best, mvr, err = [], [], [], [], []
for tag, base in WIN:
    d = os.path.join(base, tag)
    if not os.path.exists(os.path.join(d, "arrival_bytes.csv")): print("missing", tag); continue
    rows = list(csv.DictReader(open(os.path.join(d, "arrival_bytes.csv"))))
    R = {}
    for r in rows:
        if r["N"] not in ("0", "1"): continue
        k = (r["layout"], r["config"], r["state"])
        if k not in FAM or r["bytes"] in ("", "-1"): continue
        R[("bulk" if r["N"] == "1" else "real", "req" if r["view"] == "api" else "msg", k)] = float(r["bytes"])
    for (st, vw, k), b in R.items(): long.append(dict(tag=tag, order=st, view=vw, layout=FAM[k], MB=round(b / 1e6, 3)))
    for vw in ("req", "msg"):
        for k in FAM:
            if ("bulk", vw, k) in R and ("real", vw, k) in R: infl.append(dict(tag=tag, view=vw, layout=FAM[k], MB_bulk=round(R[("bulk", vw, k)] / 1e6, 3), MB_real=round(R[("real", vw, k)] / 1e6, 3), inflation=round(R[("real", vw, k)] / R[("bulk", vw, k)], 3)))
    for st in ("bulk", "real"):
        cand = sorted((b, vw, k) for (s, vw, k), b in R.items() if s == st)
        stores = [c for c in cand if c[2] in STORE]
        b0, v0, k0 = cand[0]; b1, v1, k1 = stores[0]
        best.append(dict(tag=tag, order=st, best_overall=f"{v0} {FAM[k0]}", best_MB=round(b0 / 1e6, 3), second=f"{cand[1][1]} {FAM[cand[1][2]]}", second_MB=round(cand[1][0] / 1e6, 3),
                         best_store=f"{v1} {FAM[k1]}", best_store_MB=round(b1 / 1e6, 3), best_req_overall_MB=round(min(b for b, v, k in cand if v == "req") / 1e6, 3), best_msg_overall_MB=round(min(b for b, v, k in cand if v == "msg") / 1e6, 3),
                         msg_best_over_req_best=round(min(b for b, v, k in cand if v == "msg") / min(b for b, v, k in cand if v == "req"), 3)))
        for k in FAM:
            if (st, "req", k) in R and (st, "msg", k) in R: mvr.append(dict(tag=tag, order=st, layout=FAM[k], req_MB=round(R[(st, "req", k)] / 1e6, 3), msg_MB=round(R[(st, "msg", k)] / 1e6, 3), msg_over_req=round(R[(st, "msg", k)] / R[(st, "req", k)], 3)))
    # Eq. 5 (theta = 1) from real_inflation.csv for the layouts where scope_direct defines the in-scope fraction
    p = os.path.join(d, "real_inflation.csv")
    if os.path.exists(p):
        for r in csv.DictReader(open(p)):
            if r["label"] == "real" and r.get("pred_theta1"):
                err.append(dict(tag=tag, view="req", layout=FAM.get((r["layout"], r["config"], r["state"]), r["layout"] + "/" + r["config"]), eq5_theta1=round(float(r["pred_theta1"]), 3), measured=round(float(r["inflation"]), 3), pred_over_meas=round(float(r["pred_over_meas"]), 3), signed_err_pct=round(100 * (float(r["pred_over_meas"]) - 1), 1)))
        for r in csv.DictReader(open(p)):
            if r["label"] == "real" and r["view"] == "norm" and (r["layout"], r["config"], r["state"]) in FAM:
                err.append(dict(tag=tag, view="msg", layout=FAM[(r["layout"], r["config"], r["state"])], eq5_theta1=1.0, measured=round(float(r["inflation"]), 3), pred_over_meas=round(1.0 / float(r["inflation"]), 3), signed_err_pct=round(100 * (1.0 / float(r["inflation"]) - 1), 1), note="R=0 after per-session dedup, Eq. 5 gives 1"))
        for r in csv.DictReader(open(p)):
            if r["label"] == "real" and r["view"] == "api" and r["layout"] == "clickhouse" and r["config"] == "sidkey" and r["state"] == "final" or (r["label"] == "real" and r["view"] == "api" and r["layout"] == "postgresql"):
                err.append(dict(tag=tag, view="req", layout=FAM.get((r["layout"], r["config"], r["state"]), "?"), eq5_theta1=1.0, measured=round(float(r["inflation"]), 3), pred_over_meas=round(1.0 / float(r["inflation"]), 3), signed_err_pct=round(100 * (1.0 / float(r["inflation"]) - 1), 1), note="order-independent layout, Eq. 5 gives 1"))
def wr(name, rows):
    keys = []
    for r in rows:
        for k in r:
            if k not in keys: keys.append(k)
    with open(os.path.join(OUT, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(rows)
wr("matrix_all.csv", long); wr("matrix_inflation.csv", infl); wr("smallest.csv", best); wr("msg_vs_req.csv", mvr); wr("model_error.csv", err)
for r in best: print(r)
