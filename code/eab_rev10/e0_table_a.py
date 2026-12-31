"""E0: Table A (2x2 scope x key at 128 MiB blocks, FINAL, real order) for BOTH views, from results/eab/rev9/i1_tuned/tuned_cells.csv (read only).
W 2 MiB = ZSTD(3) (default 64 KiB-ish window, zstd level-3 window of 2 MiB), W 128 MiB = ZSTD(3, 27). Output results/eab/rev10/e0/table_a.csv"""
import csv, os
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "results", "eab")
rows = list(csv.DictReader(open(os.path.join(R, "rev9/i1_tuned/tuned_cells.csv"))))
IND = "v2d0224 v2d0128 v2d0503 v2d0423 v2r0125 v2r0412 v2r0421 ohs21".split()
def g(tag, view, order, key, codec):
    v = [int(r["bytes"]) for r in rows if (r["tag"], r["view"], r["order"], r["key"], r["codec"], r["state"], r["block_MiB"]) == (tag, view, order, key, codec, "final", "128")]
    assert len(v) == 1, (tag, view, order, key, codec, v)
    return v[0] / 1e6
out = []
for view in ("req", "msg"):
    for t in IND:
        a = g(t, view, "real", "time", "ZSTD(3)"); b = g(t, view, "real", "sess", "ZSTD(3)"); c = g(t, view, "real", "time", "ZSTD(3, 27)"); d = g(t, view, "real", "sess", "ZSTD(3, 27)")
        out.append(dict(view=view, window=t, W2_time=round(a, 2), W2_sess=round(b, 2), W128_time=round(c, 2), W128_sess=round(d, 2), key_gain_W2=round(a / b, 2), window_gain_time=round(a / c, 2),
                        window_gain_sess=round(b / d, 2), both_over_neither=round(a / d, 2)))
with open(os.path.join(R, "rev10/e0/table_a.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, list(out[0])); w.writeheader(); w.writerows(out)
for r in out: print(*r.values(), sep=" | ")
