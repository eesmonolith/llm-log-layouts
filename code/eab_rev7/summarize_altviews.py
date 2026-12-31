"""rev7 item 2: collect results/eab/rev7/altviews/<tag>/altviews.csv and the request-view bytes of matrix_all.csv into altviews_summary.csv:
per window and layout: MB of the session-keyed message view (sess), per-thread view (thread), content-addressed view (glob) in bulk (N=1) and real (N=0) order, inflation real/bulk, and the ratio to the sess view.
Also altviews_rows.csv: stored rows of each view (and thread statistics)."""
import csv, glob, json, os, collections
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); OUT = os.path.join(ROOT, "results/eab/rev7")
LAY = {("zstd_stream", "z3_default", "stream"): "zstd-3 default (2 MiB)", ("zstd_stream", "z3_long27", "stream"): "zstd-3 long27", ("zstd_stream", "z3_long31", "stream"): "zstd-3 long31", ("parquet", "F16MiB", "files"): "Parquet 16 MiB",
       ("clickhouse", "sidkey", "merged"): "CH session key, merged", ("clickhouse", "sidkey", "final"): "CH session key, final", ("clickhouse", "timekey", "merged"): "CH time key, merged", ("clickhouse", "timekey", "final"): "CH time key, final",
       ("clickhouse", "sidkey", "premerge"): "CH session key, pre-merge", ("clickhouse", "timekey", "premerge"): "CH time key, pre-merge"}
rows, rr = [], []
for f in sorted(glob.glob(os.path.join(OUT, "altviews/*/altviews.csv"))):
    tag = os.path.basename(os.path.dirname(f)); R = list(csv.DictReader(open(f))); B = {}
    for r in R:
        k = (r["layout"], r["config"], r["state"])
        if k in LAY: B[(LAY[k], r["view"], r["N"])] = int(r["bytes"])
        if r["layout"] == "zstd_stream" and r["config"] == "z3_default": rr.append(dict(tag=tag, N=r["N"], view=r["view"], rows=r["rows"]))
    for lay in dict.fromkeys(LAY.values()):
        o = dict(tag=tag, layout=lay)
        for v in ("sess", "thread", "glob"):
            b, a = B.get((lay, v, "1")), B.get((lay, v, "0"))
            if b is not None: o[f"{v}_MB_bulk"] = round(b / 1e6, 3)
            if a is not None: o[f"{v}_MB_real"] = round(a / 1e6, 3)
            if a is not None and b: o[f"{v}_inflation"] = round(a / b, 3)
        if "sess_MB_real" in o and "glob_MB_real" in o: o["glob_over_sess_real"] = round(o["glob_MB_real"] / o["sess_MB_real"], 3)
        if "sess_MB_real" in o and "thread_MB_real" in o: o["thread_over_sess_real"] = round(o["thread_MB_real"] / o["sess_MB_real"], 3)
        if len(o) > 2: rows.append(o)
def wr(name, rs):
    keys = []
    for r in rs:
        for k in r:
            if k not in keys: keys.append(k)
    with open(os.path.join(OUT, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(rs)
wr("altviews_summary.csv", rows); wr("altviews_rows.csv", rr)
for r in rows: print(r)
