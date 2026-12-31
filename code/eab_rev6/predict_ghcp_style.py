"""Validate the GHCP-style predictor on a staged real-order agent log: the predictor sees only what the GHCP trace has (arrival time, session id,
prompt tokens per call, and a cached-token-like count), assumes b bytes per token, and applies Eq. 5 (theta = 1) through code/eab_rev5/trace_scope.py.
Modes of the re-sent tokens R_i (previous call of the same session = parent):
  cachedlike : prompt_tokens_i * (bytes of the message prefix shared with the previous call) / (request bytes_i)   (analogue of cached tokens)
  upper      : min(prompt_tokens_i, prompt_tokens_parent)                                                           (structural, as GHCP 'upper')
b: 4 (assumed, as in the GHCP analysis) and b_meas = mean request bytes / mean prompt tokens of this log (calibrated, reported separately).
Measured side: real_inflation.csv (stored bytes real order / bulk) from analyze_real_agent.py and mechanism/scope_direct.csv.
usage: python -I code/eab_rev6/predict_ghcp_style.py <tag> <out_dir> [workload=exgentic]  -> <out_dir>/ghcp_style_vs_measured.csv, ghcp_style_streams.csv"""
import csv, os, sys, importlib.util
import numpy as np
import pyarrow.parquet as pq
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
tag, out = sys.argv[1:3]
WORKLOAD = sys.argv[3] if len(sys.argv) > 3 else "exgentic"
spec = importlib.util.spec_from_file_location("trace_scope", os.path.join(CODE, "eab_rev5", "trace_scope.py"))
TS = importlib.util.module_from_spec(spec); spec.loader.exec_module(TS)
from eab_arrival import core as C  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402
ws = C.WS(WORKLOAD, tag)
calls = pq.read_table(os.path.join(ws.d, "calls.parquet")).to_pandas()
assert len(calls) == len(ws.ords) and (calls["sid"].values == np.array(ws.req.column("sid").to_pylist())).all()
ptok = calls["input_tokens"].values.astype(np.int64)
body = ws.body_len.astype(np.int64)
ptok = np.where(ptok > 0, ptok, body // 4)            # calls without usage: fallback to bytes/4 (counted below)
n_fallback = int((calls["input_tokens"].values <= 0).sum())
mj, _, _ = ws.mj()
mlen = np.array([len(x.encode("utf-8")) for x in mj], dtype=np.int64)
# shared message prefix with previous request of the same session (staged order); bytes of the prefix inside the request body
pref_b = np.zeros(len(ws.ords), dtype=np.int64)
for s in range(len(ws.sids)):
    a, b = int(ws.off[s]), int(ws.off[s + 1]); base = int(ws.moff[s])
    for r in range(a + 1, b):
        p, q = ws.ords[r - 1], ws.ords[r]
        k = 0
        m = min(len(p), len(q))
        while k < m and p[k] == q[k]: k += 1
        pref_b[r] = sum(int(mlen[base + o]) for o in q[:k]) + max(k - 1, 0) + (1 if k else 0)
perm, tt, active = RO.real_order(ws)
b_meas = float(body.mean() / ptok.mean())
print("requests", len(perm), "mean active", float(active.mean()), "b_meas", b_meas, "prompt-token fallback", n_fallback, flush=True)
sess = ws.req_sess[perm]
parent = np.full(len(perm), -1, dtype=np.int64)
last = {}
for i, r in enumerate(perm.tolist()):
    s = int(ws.req_sess[r]); parent[i] = last.get(s, -1); last[s] = i
def mk(mode):
    size = ptok[perm]
    if mode == "cachedlike":
        r = np.rint(size * (pref_b[perm] / np.maximum(body[perm], 1))).astype(np.int64)
    else:
        r = np.where(parent >= 0, size[np.maximum(parent, 0)], 0)
    r = np.where(parent >= 0, np.minimum(np.minimum(r, size), size[np.maximum(parent, 0)]), 0)
    return TS.Stream(f"{tag}_{mode}", tt, sess.astype(np.int64), size, parent, r.astype(np.int64))
meas = {}
for r in csv.DictReader(open(os.path.join(out, "real_inflation.csv"))):
    if r["label"] == "real" and r["view"] == "api" and r.get("pred_theta1"):
        meas[(r["layout"], r["config"], r["state"])] = r
NAME = {"zstd3_default_2MiB": ("zstd_stream", "z3_default", "stream"), "zstd3_long27_128MiB": ("zstd_stream", "z3_long27", "stream"),
        "zstd3_long31_2GiB": ("zstd_stream", "z3_long31", "stream"), "parquet16MiB_pq16": ("parquet", "F16MiB", "files"),
        "clickhouse_timekey_1MiB_soft": ("clickhouse", "timekey", "final")}
rows_a, rows_s, rows_e, res = [], [], [], []
for mode in ("cachedlike", "upper"):
    S = mk(mode)
    for bname, b in (("4", 4.0), ("meas", b_meas)):
        a, s, ur = TS.metrics(S, b)
        e = [x for x in TS.eq5_rows(S, b, s, ur) if x["theta_set"] == "one"]
        a.update(mode=mode, b_label=bname); rows_a.append(a)
        for x in e:
            if x["layout"] not in NAME: continue
            m = meas[NAME[x["layout"]]]
            res.append(dict(mode=mode, b_label=bname, b=b, layout=x["layout"], pred_inflation_ghcp_style=x["pred_inflation"], measured_inflation=float(m["inflation"]),
                            pred_from_bytes_exact=float(m["pred_theta1"]), ratio_pred_over_meas=x["pred_inflation"] / float(m["inflation"]),
                            miss_N=x["miss_N"], miss_1=x["miss_1"], F_pred=a["F"], resent_share_pred=a["resent_share"], Na_mean=a["Na_mean"]))
keys = []
for r in res:
    for k in r:
        if k not in keys: keys.append(k)
with open(os.path.join(out, "ghcp_style_vs_measured.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys); w.writeheader(); w.writerows(res)
keys = []
for r in rows_a:
    for k in r:
        if k not in keys: keys.append(k)
with open(os.path.join(out, "ghcp_style_streams.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys); w.writeheader(); w.writerows(rows_a)
for r in res:
    print(r["mode"], r["b_label"], r["layout"], "pred", round(r["pred_inflation_ghcp_style"], 3), "meas", round(r["measured_inflation"], 3), "ratio", round(r["ratio_pred_over_meas"], 3))
