"""Ranges of predicted/measured inflation, old model vs message-hash term (Alg. 1') vs chunk term (Alg. 1''), per view, layout and window group.
usage: python -I code/eab_rev8/model/summarize.py -> results/eab/rev8/model/model_xsess_summary.csv"""
import csv, math, os
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
D = os.path.join(ROOT, "results", "eab", "rev8", "model")
rows = list(csv.DictReader(open(os.path.join(D, "model_xsess.csv"))))
PEAK = {"d0224", "v2d0224"}
LAY = ["zstd-3 default (2 MiB)", "Parquet 16 MiB", "CH time key, OPTIMIZE FINAL", "zstd-3 long27", "zstd-3 long31", "Parquet 128 MiB", "CH session key, OPTIMIZE FINAL", "PostgreSQL pglz"]
COLS = [("old", "old_ratio_repro"), ("msghash", "new_ratio"), ("chunk64", "chunk_ratio"), ("chunk32", "chunk32_ratio"), ("chunk256", "chunk256_ratio"), ("chunk64_framing", "chunk_ratio_framing")]
out = []
for view in ("msg", "req"):
    for lay in LAY:
        for grp, sel in (("all11", lambda t: True), ("peak2", lambda t: t in PEAK), ("other9", lambda t: t not in PEAK)):
            rr = [r for r in rows if r["view"] == view and r["layout"] == lay and sel(r["tag"])]
            if not rr: continue
            o = dict(view=view, layout=lay, group=grp, n=len(rr))
            for name, c in COLS:
                v = [float(r[c]) for r in rr if r.get(c) not in (None, "")]
                if not v: continue
                o[f"{name}_min"], o[f"{name}_max"] = round(min(v), 3), round(max(v), 3)
                o[f"{name}_gmean_abs_log_err"] = round(math.exp(sum(abs(math.log(x)) for x in v) / len(v)), 3)   # geometric mean of max(r, 1/r)
            out.append(o)
keys = []
for r in out:
    for k in r:
        if k not in keys: keys.append(k)
with open(os.path.join(D, "model_xsess_summary.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(out)
for r in out:
    if r["layout"] in LAY[:3]:
        print(r["view"], r["layout"][:22].ljust(22), r["group"].ljust(6), " | ".join(f"{n} {r.get(n+'_min')}..{r.get(n+'_max')} (x{r.get(n+'_gmean_abs_log_err')})" for n, _ in COLS[:5]))
