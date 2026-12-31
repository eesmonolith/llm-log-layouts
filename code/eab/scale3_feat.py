"""Memory-lean, semantics-identical versions of the codec-scope model's feature extraction and of two model
helpers, so that the model (code/eab_model, constants unchanged) can be evaluated at 8x-16x.

Differences to eab_model.features.one / model.WL / model.Stream are memory only:
  * segment lists are typed arrays (array('q')) instead of Python int lists;
  * the four streams are built one at a time and freed after their scalars are computed;
  * Stream.__init__ run detection and WL.renewal iterate the arrays in chunks instead of one .tolist().
The arithmetic, ordering, hashing and output keys are the same; on scale_1x/2x/4x the lean extraction is
checked against the original (scale3_feat.check).
"""
from __future__ import annotations

import os
import sys
import time
from array import array

import numpy as np

from .common import CODE

if CODE not in sys.path:
    sys.path.insert(0, CODE)

from eab_model import features as F  # noqa: E402
from eab_model import model as MD  # noqa: E402
from eab_model import streams as SM  # noqa: E402

CH = 1 << 21


class LeanSeg(SM.SegWriter):
    def __init__(self, keep_novel=True):
        super().__init__(keep_novel)
        self.L, self.D, self.V = array("q"), array("q"), array("q")
        self.P, self.K, self.K2, self.CO = array("q"), array("q"), array("q"), array("q")

    def arrays(self):
        return (np.frombuffer(self.L, dtype=np.int64).copy(), np.frombuffer(self.D, dtype=np.int64).copy(),
                np.frombuffer(self.V, dtype=np.int64).copy())

    def key_arrays(self):
        return tuple(np.frombuffer(x, dtype=np.int64).copy() for x in (self.P, self.K, self.K2, self.CO))


def lean_one(w, tag):
    SM.SegWriter_orig = getattr(SM, "SegWriter_orig", SM.SegWriter)
    SM.SegWriter = LeanSeg          # build_streams instantiates SegWriter by module-global name
    try:
        d = SM.stage_dir(w, tag)
        t0 = time.time()
        ses = SM.load(d, with_extra=True)
        row = {"workload": w, "tag": tag}
        nreq = np.array([len(s[3]) for s in ses])
        nmsg = np.array([len(s[1]) for s in ses])
        body = []
        for sid, ms, cs, rq, *_ in ses:
            bl = [len(m.encode("utf-8")) for m in ms]
            for o in rq:
                body.append(2 + sum(bl[i] for i in o) + max(len(o) - 1, 0))
        body = np.array(body)
        row.update(sessions=len(ses), requests=int(nreq.sum()), messages=int(nmsg.sum()),
                   req_per_sess_p50=float(np.median(nreq)), req_per_sess_p90=float(np.percentile(nreq, 90)),
                   req_per_sess_mean=float(nreq.mean()), msgs_per_sess_p50=float(np.median(nmsg)),
                   req_bytes_mean=float(body.mean()), req_bytes_p50=float(np.median(body)),
                   req_bytes_p90=float(np.percentile(body, 90)), req_bytes_p99=float(np.percentile(body, 99)))
        del body
        arrs = {}
        for name in F.STREAMS:
            sw = SM.build_streams(ses, which=(name,))[name]
            L, D, V = sw.arrays()
            P, Kk, K2, CO = sw.key_arrays()
            arrs[f"{name}_L"], arrs[f"{name}_D"], arrs[f"{name}_V"] = L, D, V
            arrs[f"{name}_P"], arrs[f"{name}_K"], arrs[f"{name}_K2"], arrs[f"{name}_CO"] = P, Kk, K2, CO
            sw.L = sw.D = sw.V = sw.P = sw.K = sw.K2 = sw.CO = None
            sw.last_m = sw.last_c = None
            S = int(L.sum())
            rep = D >= 0
            R = int(L[rep].sum())
            row[f"{name}_S"] = S
            row[f"{name}_U"] = S - R
            row[f"{name}_repfrac"] = R / S if S else 0.0
            for q, v in zip(["p10", "p50", "p90", "p99"], F.wq(D[rep], L[rep], [0.1, 0.5, 0.9, 0.99])):
                row[f"{name}_dq_{q}"] = v
            for lab, x in [("64K", 64 << 10), ("1M", 1 << 20), ("2M", 2 << 20), ("8M", 8 << 20), ("128M", 128 << 20)]:
                row[f"{name}_cov_{lab}"] = float(L[rep & (D <= x)].sum() / R) if R else 1.0
            nov = sw.novel_bytes()
            sw.novel = None
            del sw
            for lab, ch in F.CHUNKS:
                row[f"{name}_rho_z3_{lab}"] = F.zchunks(nov, 3, ch) / max(len(nov), 1)
            s19 = nov[:F.SAMPLE19]
            for lab, ch in F.CHUNKS:
                if lab in F.CHUNKS19:
                    row[f"{name}_rho_z19_{lab}"] = F.zchunks(s19, 19, ch) / max(len(s19), 1)
            for lab, ch in [("2K", 2 << 10), ("8K", 8 << 10), ("32K", 32 << 10), ("128K", 128 << 10), ("1M", 1 << 20)]:
                row[f"{name}_rho_lz4_{lab}"] = F.lz4chunks(nov, ch) / max(len(nov), 1)
            del nov, s19
        row["api_over_msg"] = row["api_jsonl_S"] / row["norm_jsonl_S"]
        row["unique_z3_ratio"] = 1.0 / row["api_col_rho_z3_inf"]
        row["feat_s"] = round(time.time() - t0, 1)
        os.makedirs(os.path.join(SM.OUT_PROC, "feat"), exist_ok=True)
        np.savez_compressed(os.path.join(SM.OUT_PROC, "feat", f"{w}__{tag}.npz"), **arrs)
        del arrs
        # value sizes (model.value_sizes cache) from the already loaded sessions
        p = os.path.join(SM.OUT_PROC, "feat", f"{w}__{tag}__values.npz")
        if not os.path.exists(p):
            api, norm, nctx, extra = [], [], 0, []
            for sid, ms, cs, rq, ex in ses:
                extra += [len(x.encode("utf-8")) for x in ex if x is not None]
                nctx += sum(len(o) for o in rq)
                bl = [len(m.encode("utf-8")) for m in ms]
                for o in rq:
                    api.append(2 + sum(bl[i] for i in o) + max(len(o) - 1, 0))
                norm += [len(c.encode("utf-8")) for c in cs if c is not None]
            np.savez_compressed(p, api=np.array(api, dtype=np.int64), norm=np.array(norm, dtype=np.int64),
                                nctx=nctx, extra=np.array(extra, dtype=np.int64))
        return row
    finally:
        SM.SegWriter = SM.SegWriter_orig


# ---------------------------------------------------------------- lean model helpers (same results)
def _stream_init(self, L, D, V, has_values=False):
    self.S = int(L.sum())
    rep = D >= 0
    self.U = int(L[~rep].sum())
    d, l = D[rep].astype(np.float64), L[rep].astype(np.float64)
    o = np.argsort(d)
    self.d, self.l = d[o], l[o]
    del d, l, o
    self.cl = np.concatenate([[0], np.cumsum(self.l)])
    self.cld = np.concatenate([[0], np.cumsum(self.l * self.d)])
    self.R = float(self.cl[-1])
    last_d = -2
    st = array("b")
    for a in range(0, len(D), CH):
        Dl, Ll = D[a:a + CH].tolist(), L[a:a + CH].tolist()
        for i in range(len(Dl)):
            if Dl[i] < 0:
                if Ll[i] > 8:
                    last_d = -2
                continue
            st.append(Dl[i] != last_d)
            last_d = Dl[i]
    st = np.frombuffer(st, dtype=np.int8).astype(bool)
    dr = D[rep].astype(np.float64)[st]
    self.rd = np.sort(dr)
    self.crd = np.concatenate([[0], np.cumsum(self.rd)])
    self.intra = float(L[rep & (D <= V)].sum()) if has_values else 0.0


def _renewal(self, s, W):
    if (s, W) in self._ren:
        return self._ren[(s, W)]
    z = self.z
    A = [z[f"{s}_{x}"] for x in ("P", "L", "D", "K", "K2", "CO")]
    lit, nov = {}, 0
    for a in range(0, len(A[0]), CH):
        P, L, D, K, K2, CO = (x[a:a + CH].tolist() for x in A)
        for p, l, d, k, k2, co in zip(P, L, D, K, K2, CO):
            if d < 0:
                if k:
                    lit[k] = p
                if k2 and co >= 0:
                    lit[k2] = p + co
                nov += l
            elif k == 0:
                if d > W:
                    nov += l
            else:
                lp = lit.get(k)
                if lp is None or p - lp > W:
                    lc = lit.get(k2) if (k2 and co >= 0) else None
                    if lc is not None and (p + co) - lc <= W:
                        continue
                    nov += l
                    lit[k] = p
                    if k2 and co >= 0:
                        lit[k2] = p + co
    self._ren[(s, W)] = nov
    return nov


def patch_model():
    MD.Stream.__init__ = _stream_init
    MD.WL.renewal = _renewal
