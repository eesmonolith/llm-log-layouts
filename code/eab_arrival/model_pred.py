"""Copy-scope model (code/eab_model, constants NOT refitted, model code NOT modified) applied to arrival-order streams.

Inputs the model needs and how they are produced here: the same segment extraction (eab_model.streams.SegWriter
two-level identity, byte distances) over the stream each layout actually writes, i.e. in the log order of the
arrival model instead of the (session, turn) order. rho features are measured on the novel bytes of these streams
with the same code as features.one (zstd level 3 chunked, lz4 chunked; the level-19 curves are not needed because only
level-3 / lz4 layouts are predicted). Constants: results/eab_model/model_params.json["all"] (4 global constants,
lambdas, engine overheads), exactly as results/eab/scale_v3/model_check.csv.

Physical streams (api_col / norm_col are the column bytes of a table in storage order):
  arrival       Parquet partitions, ClickHouse ORDER BY arrival rank, zstd streams
  batch_sorted  ClickHouse ORDER BY (sid, turn) before merges: every insert part is sorted by key, parts in insert order
  sorted        ClickHouse after merges / OPTIMIZE FINAL, PostgreSQL value scope: (sid, turn) / (sid, ord) order
"""
from __future__ import annotations

import json
import math
import os
import struct
import sys

import numpy as np
import pandas as pd

from .core import CODE, ROOT

sys.path.insert(0, CODE)
from eab_model import features as F  # noqa: E402
from eab_model import model as MD  # noqa: E402
from eab_model import streams as SM  # noqa: E402
from eab.scale3_feat import LeanSeg, patch_model  # noqa: E402

patch_model()      # memory-lean, result-identical Stream.__init__ / WL.renewal (as used for scale_v3)

PARAMS = json.load(open(os.path.join(ROOT, "results", "eab_model", "model_params.json")))["all"]
P = {"c": np.array([PARAMS["c_blk"], PARAMS["c_run"]]),
     "lam": {(int(k[1:k.index("_")]), int(k[-1])): v for k, v in PARAMS["lam"].items()},
     "eng": {tuple(k.split("|")): np.array(v) for k, v in PARAMS["eng"].items()}}


def _ords_text(o):
    return ",".join(map(str, o))


def build_arrays(ws, which, req_order, msg_order=None, sorted_key=False):
    """segments of one stream. req_order: global request rows in physical order; msg_order: message rows in physical
    order (norm streams)."""
    mj, content, extra = ws.mj()
    sids = ws.sids
    w = LeanSeg(True)
    if which == "api_jsonl":
        for r in req_order.tolist():
            s = int(ws.req_sess[r])
            base = int(ws.moff[s])
            w.raw(('{"sid":%s,"t":%d,"messages":[' % (json.dumps(sids[s], ensure_ascii=False), int(ws.req_turn[r]))).encode("utf-8"))
            for k, o in enumerate(ws.ords[r]):
                if k:
                    w.raw(b",")
                w.message(mj[base + o], content[base + o])
            w.raw(b"]}\n")
    elif which == "api_col":
        for r in req_order.tolist():
            s = int(ws.req_sess[r])
            base = int(ws.moff[s])
            w.vstart = w.pos
            w.raw(b"[")
            for k, o in enumerate(ws.ords[r]):
                if k:
                    w.raw(b",")
                w.message(mj[base + o], content[base + o])
            w.raw(b"]")
    elif which == "norm_jsonl":
        msid = ws.msg.column("sid").to_pylist()
        for m in msg_order.tolist():
            w.raw(('{"sid":%s,"ord":%d,"m":' % (json.dumps(msid[m], ensure_ascii=False), int(ws.msg_ord[m]))).encode("utf-8"))
            w.message(mj[m], content[m])
            w.raw(b"}\n")
        prev = {}
        for r in req_order.tolist():
            s = int(ws.req_sess[r])
            o = ws.ords[r]
            head = ('{"sid":%s,"t":%d,"ts":0.0,"tok":0,"ords":[' % (json.dumps(sids[s]), int(ws.req_turn[r]))).encode()
            w.raw(head)
            pv = prev.get(s)
            if pv is not None and len(pv[0]) and o[:len(pv[0])] == pv[0]:
                rep = _ords_text(pv[0]).encode()
                w.copy(len(rep), w.pos - pv[1])
                rest = o[len(pv[0]):]
                start = w.pos - len(rep)
                w.raw(((("," if rest else "") + _ords_text(rest)) + "]}\n").encode())
            else:
                start = w.pos
                w.raw((_ords_text(o) + "]}\n").encode())
            prev[s] = (o, start)
    elif which == "norm_col":
        for m in msg_order.tolist():
            w.content_value(content[m])
        for m in msg_order.tolist():
            if extra[m] is not None:
                w.content_value(extra[m])
        prev = {}
        for r in req_order.tolist():
            s = int(ws.req_sess[r])
            o = ws.ords[r]
            pv = prev.get(s)
            start = w.pos
            if pv is not None and len(pv[0]) and o[:len(pv[0])] == pv[0]:
                n = 4 * len(pv[0])
                w.copy(n, w.pos - pv[1])
                rest = o[len(pv[0]):]
            else:
                rest = o
            w.raw(struct.pack("<%di" % len(rest), *rest))
            prev[s] = (o, start)
    return w


def stream_feats(w, name):
    """scalar features of one stream (same keys as features.one, level-19 curve skipped) + segment arrays"""
    L, D, V = w.arrays()
    Pp, Kk, K2, CO = w.key_arrays()
    arrs = {f"{name}_L": L, f"{name}_D": D, f"{name}_V": V, f"{name}_P": Pp, f"{name}_K": Kk, f"{name}_K2": K2,
            f"{name}_CO": CO}
    row = {}
    S = int(L.sum())
    rep = D >= 0
    R = int(L[rep].sum())
    row[f"{name}_S"], row[f"{name}_U"], row[f"{name}_repfrac"] = S, S - R, R / S if S else 0.0
    nov = w.novel_bytes()
    w.novel = None
    for lab, ch in F.CHUNKS:
        row[f"{name}_rho_z3_{lab}"] = F.zchunks(nov, 3, ch) / max(len(nov), 1)
    for lab, ch in [("2K", 2 << 10), ("8K", 8 << 10), ("32K", 32 << 10), ("128K", 128 << 10), ("1M", 1 << 20)]:
        row[f"{name}_rho_lz4_{lab}"] = F.lz4chunks(nov, ch) / max(len(nov), 1)
    return row, arrs


def value_sizes(ws):
    """(api body sizes, message content sizes, #context occurrences, extra sizes): order independent, cached on ws"""
    if getattr(ws, "_vs", None) is None:
        mj, content, extra = ws.mj()
        bl = np.array([len(m.encode("utf-8")) for m in mj], dtype=np.int64)
        api = np.empty(len(ws.ords), dtype=np.int64)
        for r, o in enumerate(ws.ords):
            base = int(ws.moff[int(ws.req_sess[r])])
            api[r] = 2 + int(bl[np.asarray(o, dtype=np.int64) + base].sum()) + max(len(o) - 1, 0)
        norm = np.array([len(c.encode("utf-8")) for c in content if c is not None], dtype=np.int64)
        ex = np.array([len(x.encode("utf-8")) for x in extra if x is not None], dtype=np.int64)
        ws._vs = (api, norm, sum(len(o) for o in ws.ords), ex)
    return ws._vs


class WLX(MD.WL):
    """model.WL built from in-memory arrays instead of processed/eab_model/feat files"""

    def __init__(self, frow, arrs, ws):
        self.f = frow
        self.z = arrs
        self.st = {}
        for s in {k.rsplit("_", 1)[0] for k in arrs if k.endswith("_L")}:
            self.st[s] = MD.Stream(arrs[f"{s}_L"], arrs[f"{s}_D"], arrs[f"{s}_V"], s == "api_col")
        self.vs = value_sizes(ws)
        api, norm = self.vs[0], self.vs[1]
        self.nreq, self.nmsg = float(len(ws.ords)), float(ws.msg.num_rows)
        # mean_body / mean_content as in model.WL (taken from the sorted api_col stream S, which is order independent)
        self.mean_body = float(np.mean(api))
        self.mean_content = float(norm.sum() / self.nmsg)
        self._ren, self._keys = {}, {}


def predict_cell(wl, c):
    c = dict(c)
    c["pgroup"] = c.get("param") if c["family"] == "pg" else (c["scope_kind"] if c["family"] == "parquet_arrow" else "")
    c["ldm"] = c.get("ldm", 1 if c["family"] == "zstd_stream" else np.nan)
    fam_final = c["family"]
    c_core = dict(c)
    if c.get("block_override") is not None:      # Parquet written by DuckDB: scope = column chunk bytes of a file
        c_core["family"] = "zstd_block"
        c_core["scope_bytes"] = c["block_override"]
    t = MD.core(wl, c_core)
    c["family"] = fam_final
    t["X"] = MD.design(wl, c, t["units"])
    df = pd.DataFrame([dict(c, **t)])
    pred = float(MD.predict(df, P)[0])
    return pred, float(t["coverage"]), float(t["scope_eff"])
