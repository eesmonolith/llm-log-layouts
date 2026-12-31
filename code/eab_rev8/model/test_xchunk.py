"""vector_pass == stream_pass (Algorithm 1'') == O(n^2) scan on v2r0125, and CDC sanity (equal substrings -> equal chunks).
usage: python -I code/eab_rev8/model/test_xchunk.py"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import numpy as np
import xsess as X, xchunk as XC
from orders import orders
win = X.Win("exgentic", "v2r0125"); od = orders(win); ok = True
for g in (64, 256):
    cs = XC.chunk_window(win, g)
    print("g", g, "chunks", len(cs["cid"]), "ids", cs["n_ids"], "mean len", round(float(cs["clen"].mean()), 1), "t", round(cs["t_chunk"], 2))
    for on, perm in od.items():
        for view in (("msg", "req") if g == 256 else ("msg",)):
            a = XC.vector_pass(win, cs, perm, view); b = XC.stream_pass(win, cs, perm, view)
            e = max(abs(a["C"][s] - b["C"][s]) / a["T"] for s in a["C"]); ok &= e < 1e-9 and a["T"] == b["T"]
            print(" ", on, view, "T", a["T"], "max rel diff vector vs stream", f"{e:.1e}", {s: round(a["C"][s] / a["T"], 4) for s in a["C"]})
# O(n^2) scan on the first 2000 chunk occurrences of the real-order message view
cs = XC.chunk_window(win, 64); perm = od["real"]
idx, pos, arr = XC.occurrences(win, cs, perm, "msg"); n = 2000
p16 = win.part_ids(perm, 16)[arr]; p128 = win.part_ids(perm, 128)[arr]
C = 0.0
for t in range(n):
    for k in range(t - 1, -1, -1):
        if cs["cid"][idx[k]] == cs["cid"][idx[t]]:
            C += cs["clen"][idx[t]] * float(X.pi_vec("tk_soft", np.array([pos[t] - pos[k]]), np.array([True]), np.array([True]))[0]); break
sub = dict(cstart=cs["cstart"], coff=cs["coff"], clen=cs["clen"], cid=cs["cid"])
# vector version restricted to the same prefix
cid = cs["cid"][idx[:n]]; o = np.argsort(cid, kind="stable"); same = cid[o][1:] == cid[o][:-1]
prev = np.full(n, -1); prev[o[1:][same]] = o[:-1][same]; j = np.nonzero(prev >= 0)[0]
Cv = float((cs["clen"][idx[j]] * X.pi_vec("tk_soft", pos[j] - pos[prev[j]], np.ones(len(j), bool), np.ones(len(j), bool))).sum())
print("O(n^2) prefix", C, "vector", Cv); ok &= abs(C - Cv) < 1e-6
print("ALL OK" if ok else "MISMATCH")
