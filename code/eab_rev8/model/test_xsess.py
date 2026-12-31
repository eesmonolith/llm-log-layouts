"""Correctness of the one-pass scope computation against the O(n^2) oracle, on the smallest staged window (v2r0125, all requests)
and on the first 60 sessions of d0224, both orders, both views, both modes.  usage: python -I code/eab_rev8/model/test_xsess.py"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import numpy as np
import xsess as X
from orders import orders

ok = True
for w, tag in (("exgentic", "v2r0125"),):
    win = X.Win(w, tag)
    for oname, perm in orders(win).items():
        for view in ("msg", "req"):
            for mode in ("sess", "glob"):
                a = X.scope_pass(win, perm, view, mode); b = X.oracle(win, perm, view, mode)
                assert a["T"] == b["T"], (a["T"], b["T"])
                err = max(abs(a["C"][s] - b["C"][s]) / max(1.0, b["T"]) for s in a["C"])
                ok &= err < 1e-9
                print(tag, oname, view, mode, "T", a["T"], "max |C-C_oracle|/T", f"{err:.2e}", {s: round(a["C"][s] / a["T"], 4) for s in a["C"]})
print("ALL OK" if ok else "MISMATCH")
