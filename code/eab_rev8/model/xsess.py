"""rev8 W6: one-pass in-scope fraction with a cross-session (global content hash) term.

Extends Algorithm 1 (paper Sec. III) from "last position of the session's previous request" to "last position of each global message hash".
For every byte that repeats earlier content of the same view stream we take the NEAREST earlier copy (most recent occurrence of the same hash,
or of the same session message for the non-hashed fields) and evaluate the layout's scope probability pi on its distance.  With theta = 1:

    S_L(V, sigma)  ~  rho * [ T_V - C_L(V, sigma) ]          T_V = all message bytes of view V, C_L = expected in-scope copy bytes
    I_L(V, sigma)  ~  (T_V - C_L(V, sigma)) / (T_V - C_L(V, sigma_1))

mode "sess"  : only same-session copies (the rev3-rev7 model; reproduces Eq. (2)/(5), msg view -> 1)
mode "glob"  : same-session copies plus copies of the same global hash (role|tool_name|content|extra, blake2b-64, as code/eab_rev7/alt_views.py)

Views and stream positions (byte offsets in the serialization of code/eab_arrival/layouts.py):
  req : API stream, line = {"sid":..,"t":..,"messages":[m1,m2,...]}\\n, message j starts at line start + hdr + 1 + sum_{k<j}(|m_k|+1)
  msg : message stream of the per-session message view, line = {"sid":..,"ord":..,"m":m}\\n, rows in order of first occurrence
Scopes (same mapping as code/eab_rev6/analyze_real_agent.py so that old and new differ only by the cross-session term):
  z2M / z128M / z2G : stream, d <= 2^21 / 2^27 / 2^31
  pq16 / pq128      : same time partition (16 / 128 MiB of API bodies) and d <= 2^21
  tk_soft           : (1 - d / 2^20)^+  (ClickHouse time key after OPTIMIZE FINAL, 1 MiB compression block, random phase)
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(os.path.dirname(HERE))
ROOT = os.path.dirname(CODE)
if CODE not in sys.path:
    sys.path.insert(0, CODE)
from eab.common import PROCESSED, join_msg, mjson  # noqa: E402

MIB = 1 << 20
SCOPES = {  # name -> (W, B or None, partition key or None, soft)
    "z2M": (1 << 21, None, None), "z128M": (1 << 27, None, None), "z2G": (1 << 31, None, None),
    "pq16": (1 << 21, None, 16), "pq128": (1 << 21, None, 128),
    "tk_soft": (1 << 20, 1 << 20, None),
}


def pi_vec(name, d, same16, same128):
    W, B, part = SCOPES[name]
    p = (d <= W).astype(np.float64)
    if B is not None:
        p = p * np.clip(1.0 - d / B, 0.0, 1.0)
    if part == 16:
        p = p * same16
    elif part == 128:
        p = p * same128
    return p


class Win:
    """staged window: message rows, request ords, serialized sizes, global hash ids (one-time preprocessing, timed separately)"""

    def __init__(self, w, tag):
        t0 = time.perf_counter()
        self.w, self.tag = w, tag
        self.d = os.path.join(PROCESSED, w, tag)
        rd = lambda n, cols=None: pq.read_table(os.path.join(self.d, n + ".parquet"), columns=cols)
        ses, msg, req = rd("sessions"), rd("messages"), rd("requests")
        self.req = req
        self.sids = ses.column("sid").to_pylist()
        self.n_req = np.asarray(ses.column("n_requests").to_numpy(), dtype=np.int64)
        self.off = np.concatenate([[0], np.cumsum(self.n_req)]).astype(np.int64)
        self.req_sess = np.repeat(np.arange(len(self.sids)), self.n_req)
        self.req_turn = np.asarray(req.column("turn").to_numpy(), dtype=np.int64)
        cnt = {}
        msid = msg.column("sid").to_pylist()
        for s in msid:
            cnt[s] = cnt.get(s, 0) + 1
        self.n_msg = np.array([cnt.get(s, 0) for s in self.sids], dtype=np.int64)
        self.moff = np.concatenate([[0], np.cumsum(self.n_msg)]).astype(np.int64)
        self.ords = [np.asarray(o, dtype=np.int64) for o in req.column("ords").to_pylist()]
        c = {k: msg.column(k).to_pylist() for k in ("role", "content", "tool_name", "tokens", "ts", "user", "extra", "ord")}
        nm = msg.num_rows
        self.t_load = time.perf_counter() - t0
        t1 = time.perf_counter()
        mj = [mjson(join_msg(c["role"][i], c["content"][i], c["tool_name"][i], c["tokens"][i], c["ts"][i], c["user"][i], c["extra"][i])) for i in range(nm)]
        self.mlen = np.array([len(m.encode("utf-8", "surrogatepass")) for m in mj], dtype=np.int64)
        self.body_len = np.array([2 + int(self.mlen[o + self.moff[self.req_sess[r]]].sum()) + max(len(o) - 1, 0) for r, o in enumerate(self.ords)], dtype=np.int64)
        a = pq.read_table(os.path.join(self.d, "api.parquet"), columns=["body"])
        assert (pc.binary_length(a.column("body")).to_numpy() == self.body_len).all(), "body_len mismatch"
        # request-stream header (layouts.zstd_api) and message-stream header (layouts.zstd_norm)
        self.hdr_req = np.array([len(('{"sid":%s,"t":%d,"messages":' % (json.dumps(self.sids[s], ensure_ascii=False), t)).encode("utf-8"))
                                 for s, t in zip(self.req_sess.tolist(), self.req_turn.tolist())], dtype=np.int64)
        self.hdr_msg = np.array([len(('{"sid":%s,"ord":%d,"m":' % (json.dumps(msid[i], ensure_ascii=False), c["ord"][i])).encode("utf-8")) for i in range(nm)], dtype=np.int64)
        self.t_serialize = time.perf_counter() - t1
        # global content hash (same key as alt_views.build_glob) and the serialized bytes of the hashed fields
        t2 = time.perf_counter()
        H = [hashlib.blake2b(f"{c['role'][i]}\x00{c['tool_name'][i]}\x00{c['content'][i]}\x00{c['extra'][i]}".encode("utf-8", "surrogatepass"), digest_size=8).digest() for i in range(nm)]
        ids = {}
        self.hid = np.array([ids.setdefault(h, len(ids)) for h in H], dtype=np.int64)
        self.n_hash = len(ids)
        wh = []
        for i in range(nm):
            m = {"role": c["role"][i], "content": c["content"][i]}
            if c["tool_name"][i] is not None:
                m["tool_name"] = c["tool_name"][i]
            if c["extra"][i]:
                m.update(json.loads(c["extra"][i]))
            wh.append(len(mjson(m).encode("utf-8", "surrogatepass")))
        self.wh = np.minimum(np.array(wh, dtype=np.int64), self.mlen)
        self.t_hash = time.perf_counter() - t2
        # order-independent byte counts
        self.U = int(self.mlen.sum())                                   # unique-in-session message bytes (paper U)
        first = np.zeros(self.n_hash, dtype=bool)
        _, fi = np.unique(self.hid, return_index=True)
        first[:] = False
        isfirst = np.zeros(nm, dtype=bool); isfirst[fi] = True
        self.Dx = int(self.wh[~isfirst].sum())                          # bytes of hashed fields that repeat another message of the window
        self.n_occ = int(sum(len(o) for o in self.ords))

    def partitions(self, perm, F):
        """identical to eab_arrival.core.WS.partitions"""
        bl = self.body_len[perm]
        cs = np.cumsum(bl)
        out, prev = [], 0
        idx = np.searchsorted(cs, np.arange(1, int(cs[-1] // F) + 1) * F, side="left")
        for i in idx.tolist():
            i = i + 1
            if i > prev:
                out.append((prev, i)); prev = i
        if prev < len(bl):
            out.append((prev, len(bl)))
        return out

    def part_ids(self, perm, F):
        p = np.zeros(len(perm), dtype=np.int64)
        for k, (a, b) in enumerate(self.partitions(perm, F * MIB)):
            p[a:b] = k
        return p


def _prev_within(keys):
    """index of the previous element with the same key inside one request (-1 if none), and a mask of the last element of each key"""
    n = len(keys)
    prev = np.full(n, -1, dtype=np.int64)
    if n < 2:
        return prev, np.ones(n, dtype=bool)
    o = np.argsort(keys, kind="stable")
    ks = keys[o]
    same = ks[1:] == ks[:-1]
    prev[o[1:][same]] = o[:-1][same]
    last = np.ones(n, dtype=bool)
    last[o[:-1][same]] = False
    return prev, last


def scope_pass(win, perm, view, mode, scopes=tuple(SCOPES)):
    """Algorithm 1' (one pass in arrival order). Returns T (message bytes of the view), C[scope] (expected in-scope copy bytes),
    copy-byte totals and the pass time.  State: last position (and partition) per global hash and per message row."""
    t0 = time.perf_counter()
    nm, nh = len(win.mlen), win.n_hash
    p16, p128 = win.part_ids(perm, 16), win.part_ids(perm, 128)
    LPh = np.full(nh, -1, dtype=np.int64); Ph16 = np.full(nh, -1, dtype=np.int64); Ph128 = np.full(nh, -1, dtype=np.int64)
    LPr = np.full(nm, -1, dtype=np.int64); Pr16 = np.full(nm, -1, dtype=np.int64); Pr128 = np.full(nm, -1, dtype=np.int64)
    seen = np.zeros(nm, dtype=bool)
    C = {s: 0.0 for s in scopes}
    T = 0; copy_sess = 0; copy_glob = 0; P = 0
    if view == "req":
        line = win.body_len + win.hdr_req + 2
    for i, r in enumerate(perm.tolist()):
        s = int(win.req_sess[r])
        ix = win.moff[s] + win.ords[r]
        if view == "msg":
            ix = ix[~seen[ix]]
            if len(ix) > 1:                                  # a message listed twice in one request is stored once
                _, k = np.unique(ix, return_index=True); ix = ix[np.sort(k)]
            seen[ix] = True
            if len(ix) == 0:
                continue
            ln = win.mlen[ix]
            ll = win.hdr_msg[ix] + ln + 2
            start = P + np.concatenate([[0], np.cumsum(ll)[:-1]])
            pos = start + win.hdr_msg[ix]
            P += int(ll.sum())
        else:
            ln = win.mlen[ix]
            st = 1 + np.cumsum(ln + 1) - (ln + 1)
            pos = P + win.hdr_req[r] + st
            P += int(line[r])
        T += int(ln.sum())
        q16, q128 = p16[i], p128[i]
        # nearest earlier copy of the same session message (non-hashed fields need this copy)
        prv, lastr = _prev_within(ix)
        lr = np.where(prv >= 0, pos[np.maximum(prv, 0)], LPr[ix])
        r16 = np.where(prv >= 0, q16, Pr16[ix]); r128 = np.where(prv >= 0, q128, Pr128[ix])
        has_r = lr >= 0
        dr = pos - lr
        cin = {s_: np.zeros(len(ix)) for s_ in scopes}
        if mode == "sess":
            w_r = np.where(has_r, ln, 0)
            for s_ in scopes:
                cin[s_] = w_r * pi_vec(s_, dr, r16 == q16, r128 == q128)
            copy_sess += int(w_r.sum())
        else:
            h = win.hid[ix]
            prvh, lasth = _prev_within(h)
            lh = np.where(prvh >= 0, pos[np.maximum(prvh, 0)], LPh[h])
            h16 = np.where(prvh >= 0, q16, Ph16[h]); h128 = np.where(prvh >= 0, q128, Ph128[h])
            has_h = lh >= 0
            dh = pos - lh
            wh = win.wh[ix]
            w_h = np.where(has_h, wh, 0)
            w_r = np.where(has_r, ln - wh, 0)                # remainder (ts, tokens, user) is only in an earlier copy of the same row
            for s_ in scopes:
                cin[s_] = w_h * pi_vec(s_, dh, h16 == q16, h128 == q128) + w_r * pi_vec(s_, dr, r16 == q16, r128 == q128)
            copy_glob += int(w_h.sum()) + int(w_r.sum())
            LPh[h[lasth]] = pos[lasth]; Ph16[h[lasth]] = q16; Ph128[h[lasth]] = q128
        LPr[ix[lastr]] = pos[lastr]; Pr16[ix[lastr]] = q16; Pr128[ix[lastr]] = q128
        for s_ in scopes:
            C[s_] += float(cin[s_].sum())
    return dict(T=T, C=C, copy_bytes=copy_sess if mode == "sess" else copy_glob, stream_bytes=P, t_pass=time.perf_counter() - t0)


def oracle(win, perm, view, mode, scopes=tuple(SCOPES)):
    """brute force: materialize every message occurrence of the view stream, then for each occurrence scan BACKWARDS over all earlier
    occurrences for the nearest one with the same hash (glob) / same row; O(n^2). For tests on small windows only."""
    p16, p128 = win.part_ids(perm, 16), win.part_ids(perm, 128)
    occ = []  # (row, pos, part16, part128)
    P = 0; seen = set()
    for i, r in enumerate(perm.tolist()):
        s = int(win.req_sess[r]); rows = [int(win.moff[s] + o) for o in win.ords[r]]
        if view == "msg":
            new = []
            for x in rows:
                if x not in seen:
                    seen.add(x); new.append(x)
            for x in new:
                occ.append((x, P + int(win.hdr_msg[x]), p16[i], p128[i])); P += int(win.hdr_msg[x] + win.mlen[x] + 2)
        else:
            q = P + int(win.hdr_req[r]) + 1
            for x in rows:
                occ.append((x, q, p16[i], p128[i])); q += int(win.mlen[x]) + 1
            P += int(win.body_len[r] + win.hdr_req[r] + 2)
    C = {s_: 0.0 for s_ in scopes}; T = 0
    for j, (x, pos, a16, a128) in enumerate(occ):
        T += int(win.mlen[x])
        jr = jh = None
        for k in range(j - 1, -1, -1):
            y = occ[k][0]
            if jr is None and y == x:
                jr = k
            if jh is None and win.hid[y] == win.hid[x]:
                jh = k
            if jr is not None and (jh is not None or mode == "sess"):
                break
        for s_ in scopes:
            def pi(k):
                return float(pi_vec(s_, np.array([pos - occ[k][1]]), np.array([occ[k][2] == a16]), np.array([occ[k][3] == a128]))[0])
            if mode == "sess":
                if jr is not None:
                    C[s_] += int(win.mlen[x]) * pi(jr)
            else:
                if jh is not None:
                    C[s_] += int(win.wh[x]) * pi(jh)
                if jr is not None:
                    C[s_] += int(win.mlen[x] - win.wh[x]) * pi(jr)
    return dict(T=T, C=C)
