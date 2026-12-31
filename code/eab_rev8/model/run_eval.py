"""rev8 W6 evaluation: predicted (theta = 1, no fitted constant) vs measured inflation for the message and request views on all 11 agent windows.
Measured inflation: results/eab/rev7/matrix_inflation.csv (read-only). Old model error: results/eab/rev7/model_error.csv (read-only).
usage: python -I code/eab_rev8/model/run_eval.py [tag ...]
Output: results/eab/rev8/model/{model_xsess.csv, model_xsess_runtime.csv, model_xsess_scopes.csv}"""
import csv, json, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import numpy as np
import xsess as X
import xchunk as XC
GS = (64, 32, 256)   # g = 64 is the primary granularity (fixed before any result was seen); 32 / 256 are sensitivity
GREQ = (64, 256)
from orders import orders, WINDOWS

ROOT = X.ROOT
OUT = os.path.join(ROOT, "results", "eab", "rev8", "model"); os.makedirs(OUT, exist_ok=True)
R7 = os.path.join(ROOT, "results", "eab", "rev7")
LAYOUT = {"zstd-3 default (2 MiB)": "z2M", "zstd-3 long27": "z128M", "zstd-3 long31": "z2G", "Parquet 16 MiB": "pq16", "Parquet 128 MiB": "pq128",
          "CH time key, OPTIMIZE FINAL": "tk_soft"}
ORDER_FREE = ["CH session key, OPTIMIZE FINAL", "PostgreSQL pglz"]   # session-key order = session order in every arrival order; TOAST: pi = 0 across values
meas = {(r["tag"], r["view"], r["layout"]): float(r["inflation"]) for r in csv.DictReader(open(os.path.join(R7, "matrix_inflation.csv")))}
old = {(r["tag"], r["view"], r["layout"]): float(r["eq5_theta1"]) for r in csv.DictReader(open(os.path.join(R7, "model_error.csv")))}
tags = sys.argv[1:] or [t for _, t in WINDOWS]


def index_raw(win, perm):
    """raw bytes of the request-index stream of the message view (layouts.zstd_norm), counted as framing"""
    ts = win.req.column("ts").to_pylist(); tok = win.req.column("tokens").to_pylist()
    return sum(len((json.dumps({"sid": win.sids[win.req_sess[r]], "t": int(win.req_turn[r]), "ts": ts[r], "tok": tok[r], "ords": win.ords[r].tolist()},
                               ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")) for r in range(len(ts)))


rows, rt, sc = [], [], []
for w, tag in WINDOWS:
    if tag not in tags: continue
    win = X.Win(w, tag)
    od = orders(win)
    idx = index_raw(win, od["bulk"])
    res = {}
    for oname, perm in od.items():
        for view in ("msg", "req"):
            for mode in ("sess", "glob"):
                res[(oname, view, mode)] = X.scope_pass(win, perm, view, mode)
    tch = {}
    for g in GS:
        cs = XC.chunk_window(win, g); tch[g] = cs["t_chunk"]
        for oname, perm in od.items():
            for view in ("msg", "req"):
                if view == "req" and g not in GREQ: continue
                r_ = XC.vector_pass(win, cs, perm, view)
                r_["stream_bytes"] = res[(oname, view, "sess")]["stream_bytes"]
                res[(oname, view, f"c{g}")] = r_
        del cs
    rt.append(dict(tag=tag, sessions=len(win.sids), requests=len(win.ords), messages=len(win.mlen), occurrences=win.n_occ, distinct_hashes=win.n_hash,
                   U_MB=round(win.U / 1e6, 3), Dx_MB=round(win.Dx / 1e6, 3), Dx_over_U=round(win.Dx / win.U, 3), mean_open_sessions=round(win.mean_active, 2),
                   t_load_s=round(win.t_load, 2), t_serialize_s=round(win.t_serialize, 2), t_hash_s=round(win.t_hash, 2),
                   **{f"t_pass_{v}_{m}_{o}_s": round(res[(o, v, m)]["t_pass"], 3) for o in ("bulk", "real") for v in ("msg", "req") for m in ("sess", "glob")},
                   **{f"t_chunk_g{g}_s": round(tch[g], 2) for g in GS},
                   **{f"t_pass_{v}_c{g}_{o}_s": round(res[(o, v, f"c{g}")]["t_pass"], 3) for g in GS for o in ("bulk", "real") for v in ("msg", "req") if (o, v, f"c{g}") in res},
                   **{f"n_chunk_occ_{v}_c{g}": res[("real", v, f"c{g}")]["n_occ"] for g in GS for v in ("msg", "req") if ("real", v, f"c{g}") in res}))
    print(rt[-1], flush=True)
    for view in ("msg", "req"):
        for mode in [m_ for (o_, v_, m_) in res if o_ == "bulk" and v_ == view]:
            b, r = res[("bulk", view, mode)], res[("real", view, mode)]
            fr = (b["stream_bytes"] - b["T"]) + (idx if view == "msg" else 0)    # line headers, separators (+ request index): order-independent raw bytes
            for s in X.SCOPES:
                sc.append(dict(tag=tag, view=view, mode=mode, scope=s, T_MB=round(b["T"] / 1e6, 3), copy_MB_bulk=round(b["copy_bytes"] / 1e6, 3), copy_MB_real=round(r["copy_bytes"] / 1e6, 3),
                               inscope_MB_bulk=round(b["C"][s] / 1e6, 3), inscope_MB_real=round(r["C"][s] / 1e6, 3)))
    for view in ("msg", "req"):
        for lay, s in LAYOUT.items():
            m = meas.get((tag, view, lay))
            if m is None: continue
            pr = {}
            for mode in [m_ for (o_, v_, m_) in res if o_ == "bulk" and v_ == view]:
                b, r = res[("bulk", view, mode)], res[("real", view, mode)]
                fr = (b["stream_bytes"] - b["T"]) + (idx if view == "msg" else 0)
                pr[mode] = (b["T"] - r["C"][s]) / (b["T"] - b["C"][s])
                pr[mode + "_fr"] = (b["T"] + fr - r["C"][s]) / (b["T"] + fr - b["C"][s])
                pr[mode + "_cb"] = b["C"][s] / b["copy_bytes"] if b["copy_bytes"] else float("nan")
                pr[mode + "_cr"] = r["C"][s] / r["copy_bytes"] if r["copy_bytes"] else float("nan")
            o = old.get((tag, view, lay))
            rows.append(dict(tag=tag, view=view, layout=lay, scope=s, mean_open_sessions=round(win.mean_active, 2), measured=m,
                             old_pred_paper=o, old_ratio_paper=round(o / m, 3) if o else "", old_pred_repro=round(pr["sess"], 3), old_ratio_repro=round(pr["sess"] / m, 3),
                             new_pred=round(pr["glob"], 3), new_ratio=round(pr["glob"] / m, 3), new_pred_framing=round(pr["glob_fr"], 3), new_ratio_framing=round(pr["glob_fr"] / m, 3),
                             inscope_copy_frac_bulk=round(pr["glob_cb"], 4), inscope_copy_frac_real=round(pr["glob_cr"], 4),
                             chunk_pred=round(pr["c64"], 3), chunk_ratio=round(pr["c64"] / m, 3), chunk_pred_framing=round(pr["c64_fr"], 3), chunk_ratio_framing=round(pr["c64_fr"] / m, 3),
                             chunk_copy_frac_inscope_bulk=round(pr["c64_cb"], 4), chunk_copy_frac_inscope_real=round(pr["c64_cr"], 4),
                             **{f"chunk{g}_ratio": round(pr[f"c{g}"] / m, 3) for g in GS if f"c{g}" in pr and g != 64}))
        for lay in ORDER_FREE:
            m = meas.get((tag, view, lay))
            if m is None: continue
            rows.append(dict(tag=tag, view=view, layout=lay, scope="order-free", mean_open_sessions=round(win.mean_active, 2), measured=m, old_pred_paper=1.0, old_ratio_paper=round(1 / m, 3),
                             old_pred_repro=1.0, old_ratio_repro=round(1 / m, 3), new_pred=1.0, new_ratio=round(1 / m, 3), new_pred_framing=1.0, new_ratio_framing=round(1 / m, 3),
                             chunk_pred=1.0, chunk_ratio=round(1 / m, 3)))
    for r in rows[-20:]:
        if r["tag"] == tag and r["layout"] in ("zstd-3 default (2 MiB)", "Parquet 16 MiB", "CH time key, OPTIMIZE FINAL"):
            print(" ", r["view"], r["layout"], "meas", r["measured"], "old", r["old_pred_repro"], "(paper", r["old_pred_paper"], ") new", r["new_pred"], "ratio", r["new_ratio"], "chunk", r["chunk_pred"], "ratio", r["chunk_ratio"], flush=True)


def wr(name, rr):
    keys = []
    for r in rr:
        for k in r:
            if k not in keys: keys.append(k)
    p = os.path.join(OUT, name)
    with open(p, "w", newline="") as fh:
        wd = csv.DictWriter(fh, keys, restval=""); wd.writeheader(); wd.writerows(rr)


suf = "" if not sys.argv[1:] else "_" + "_".join(tags)
wr(f"model_xsess{suf}.csv", rows); wr(f"model_xsess_runtime{suf}.csv", rt); wr(f"model_xsess_scopes{suf}.csv", sc)
