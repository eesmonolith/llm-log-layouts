"""E1 summary: live merges, real vs session ('bulk') order. usage: python -I summarize_e1.py <results/eab/rev10/e1 dir> [min_mibps_filter]
Writes e1_pairs.csv (one row per (tag, view, key, cfg, mibps)), e1_verdict.csv (kill-condition statistics), e1_trajectory.csv (active-bytes ratio real/bulk at equal inserted MiB).
A_w = live merge written compressed bytes / FINAL bytes; A_r = live merge logical read bytes / logical inserted bytes (part_log, merges before OPTIMIZE). t1.05 = first time after the last insert from which active bytes stay <= 1.05 x FINAL until the settle point."""
import csv, glob, os, sys, statistics as st
import numpy as np
D = sys.argv[1]; RAW = os.path.join(D, "raw")
rows = [r for f in sorted(glob.glob(os.path.join(D, "e1_summary_slot?.csv"))) for r in csv.DictReader(open(f))]
def fl(x, d=float("nan")):
    try: return float(x)
    except Exception: return d
def series(r):
    tag = f"{r['tag']}_{r['view']}_{r['key']}_{r['cfg']}_{r['order']}_r{float(r['mibps']):g}"
    p = os.path.join(RAW, f"series_{tag}.csv")
    return np.array([[float(x) for x in l] for l in list(csv.reader(open(p)))[1:]]) if os.path.exists(p) else None
def t105(r, S):
    if S is None: return float("nan")
    fb = fl(r["final_bytes"]); tl = fl(r["t_last_insert_s"]); ts = fl(r["t_settled_s"])
    m = (S[:, 0] >= tl) & (S[:, 0] <= ts + 1e-9) & (S[:, 1] >= 0)
    t, a = S[m, 0], S[m, 2]
    ok = a <= 1.05 * fb
    if not len(t) or not ok[-1]: return float("nan")
    i = len(ok) - 1
    while i > 0 and ok[i - 1]: i -= 1
    return round(float(t[i] - tl), 1)
G = {}
for r in rows: G.setdefault((r["tag"], r["view"], r["key"], r["cfg"], float(r["mibps"])), {})[r["order"]] = r
out = []; traj = []
for k, d in sorted(G.items()):
    if "real" not in d or "bulk" not in d: continue
    a, b = d["real"], d["bulk"]; Sa, Sb = series(a), series(b)
    f = lambda r: dict(Aw=fl(r["live_merge_written_B"]) / fl(r["final_bytes"]), Ar=fl(r["live_merge_read_logical_B"]) / max(1.0, fl(r["live_inserted_uncompressed_B"])), t105=t105(r, series(r)),
                       settled=fl(r["settled_bytes"]) / fl(r["final_bytes"]), peakmem=fl(r["live_merge_peak_B"]) / 2**30, peakrss=fl(r["peak_rss_B"]) / 2**30, fail=int(fl(r["live_failed_merges"], 0)), nm=int(fl(r["live_n_merges"], 0)),
                       peakdu=fl(r["peak_du_B"]) / fl(r["final_bytes"]), peak_active=fl(r["peak_active_B"]) / fl(r["final_bytes"]), final=fl(r["final_bytes"]))
    A, B = f(a), f(b)
    row = dict(tag=k[0], view=k[1], key=k[2], cfg=k[3], mibps=k[4], final_real_B=int(A["final"]), final_bulk_B=int(B["final"]), Aw_real=round(A["Aw"], 3), Aw_bulk=round(B["Aw"], 3), Aw_ratio=round(A["Aw"] / B["Aw"], 3),
               Ar_real=round(A["Ar"], 3), Ar_bulk=round(B["Ar"], 3), Ar_ratio=round(A["Ar"] / B["Ar"], 3), t105_real_s=A["t105"], t105_bulk_s=B["t105"], settled_over_final_real=round(A["settled"], 3), settled_over_final_bulk=round(B["settled"], 3),
               peak_merge_GiB_real=round(A["peakmem"], 2), peak_merge_GiB_bulk=round(B["peakmem"], 2), peak_rss_GiB_real=round(A["peakrss"], 2), peak_rss_GiB_bulk=round(B["peakrss"], 2), failed_real=A["fail"], failed_bulk=B["fail"],
               merges_real=A["nm"], merges_bulk=B["nm"], peak_du_over_final_real=round(A["peakdu"], 2), peak_du_over_final_bulk=round(B["peakdu"], 2), peak_active_over_final_real=round(A["peak_active"], 2), peak_active_over_final_bulk=round(B["peak_active"], 2),
               pace_real=a["pace_ratio"], pace_bulk=b["pace_ratio"], loadavg_real=a["loadavg_mean"], loadavg_bulk=b["loadavg_mean"], settle_timeout=a["settle_timeout"] + "/" + b["settle_timeout"])
    out.append(row)
    if Sa is not None and Sb is not None:   # active bytes ratio at equal inserted MiB
        ma, mb = Sa[Sa[:, 1] >= 0], Sb[Sb[:, 1] >= 0]; x = np.linspace(0.1, min(ma[:, 1].max(), mb[:, 1].max()), 50)
        ia = np.interp(x, ma[:, 1], ma[:, 2]); ib = np.interp(x, mb[:, 1], mb[:, 2]); ok = ib > 0
        if ok.any(): traj.append(dict(tag=k[0], view=k[1], key=k[2], cfg=k[3], mibps=k[4], ratio_median=round(float(np.median(ia[ok] / ib[ok])), 3), ratio_max=round(float(np.max(ia[ok] / ib[ok])), 3), ratio_min=round(float(np.min(ia[ok] / ib[ok])), 3)))
def wr(name, tb):
    if tb:
        w = csv.DictWriter(open(os.path.join(D, name), "w", newline=""), list(tb[0])); w.writeheader(); w.writerows(tb)
wr("e1_pairs.csv", out); wr("e1_trajectory.csv", traj)
ver = []
for mibps in sorted({r["mibps"] for r in out}):
    for view in ("req", "msg"):
        for key in ("sess", "time"):
            for cfg in ("default", "tuned", "tunedpart"):
                xs = [r for r in out if r["mibps"] == mibps and r["view"] == view and r["key"] == key and r["cfg"] == cfg]
                if not xs: continue
                aw = [r["Aw_ratio"] for r in xs]; ar = [r["Ar_ratio"] for r in xs]; tc = [(r["t105_real_s"], r["t105_bulk_s"]) for r in xs]
                ver.append(dict(mibps=mibps, view=view, key=key, cfg=cfg, n_windows=len(xs), Aw_ratio_median=round(st.median(aw), 3), Aw_ratio_min=min(aw), Aw_ratio_max=max(aw), n_over_1p5=sum(x > 1.5 for x in aw),
                                Ar_ratio_median=round(st.median(ar), 3), Ar_ratio_max=max(ar), t105_real_median_s=round(float(np.nanmedian([a for a, b in tc])), 1) if any(a == a for a, b in tc) else "", t105_bulk_median_s=round(float(np.nanmedian([b for a, b in tc])), 1) if any(b == b for a, b in tc) else "",
                                n_not_converged_real=sum(a != a for a, b in tc), n_not_converged_bulk=sum(b != b for a, b in tc), final_ratio_median=round(st.median(r["final_real_B"] / r["final_bulk_B"] for r in xs), 4)))
wr("e1_verdict.csv", ver)
print("KILL CONDITION E1: Aw real / Aw session order, median over windows (> 1.5 regains the causal clause)")
for r in ver: print(*r.values(), sep=" | ")
print("rows", len(rows), "pairs", len(out))
