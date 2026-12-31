"""rev8 W6, second granularity: content-defined chunks instead of whole messages.

Every message is split once (order-independent preprocessing) into content-defined chunks: a boundary is placed after byte i when a
16-byte window hash ending at i has its top bits equal to zero with probability 1/g (g = target mean chunk size; no min/max length).
Equal substrings longer than about 2g therefore yield equal interior chunks wherever they occur (other message, other session, other order).
The pass then is Algorithm 1 with key = chunk hash: for each chunk occurrence in the view stream, the distance to the nearest earlier
occurrence of the same chunk, and pi_L of that distance.  The streaming form keeps last[chunk] in a hash map (stream_pass); the
batch form computes the same nearest-previous-occurrence by a stable sort on (chunk id, stream index) (vector_pass).  Both are tested
against each other and against an O(n^2) scan (test_xchunk.py).
"""
from __future__ import annotations

import time

import numpy as np

import xsess as X

WIN = 16
_rng = np.random.default_rng(20261103)
MULT = (_rng.integers(1, 2 ** 62, size=WIN, dtype=np.int64).astype(np.uint64) * np.uint64(2) + np.uint64(1))
K = np.uint64(0x9E3779B97F4A7C15)
KINV = np.uint64(pow(int(K), -1, 1 << 64))


def _rows_bytes(win):
    from eab.common import join_msg, mjson
    import pyarrow.parquet as pq, os
    msg = pq.read_table(os.path.join(win.d, "messages.parquet"))
    c = {k: msg.column(k).to_pylist() for k in ("role", "content", "tool_name", "tokens", "ts", "user", "extra")}
    for i in range(msg.num_rows):
        yield mjson(join_msg(c["role"][i], c["content"][i], c["tool_name"][i], c["tokens"][i], c["ts"][i], c["user"][i], c["extra"][i])).encode("utf-8", "surrogatepass")


def chunk_window(win, g=64, block=32 << 20):
    """-> CSR over message rows: cstart[nm+1], coff (offset of the chunk in the row), clen, cid (dense chunk id); and timing"""
    t0 = time.perf_counter()
    nm = len(win.mlen)
    mask = np.uint64(g - 1)
    offs, lens, hashes, counts = [], [], [], np.zeros(nm, dtype=np.int64)
    it = _rows_bytes(win)
    r = 0
    while r < nm:
        buf, rl = [], []
        tot = 0
        while r < nm and (tot < block or not buf):
            b = next(it); buf.append(b); rl.append(len(b)); tot += len(b); r += 1
        a = np.frombuffer(b"".join(buf), dtype=np.uint8).astype(np.uint64)
        n = len(a)
        rl = np.asarray(rl, dtype=np.int64)
        rs = np.concatenate([[0], np.cumsum(rl)])
        # anchor hash over a WIN-byte window ending at i (positions i >= WIN-1); boundary after byte i
        h = np.zeros(n, dtype=np.uint64)
        for k in range(WIN):
            h[WIN - 1:] += a[WIN - 1 - k:n - k] * MULT[k]
        cut = np.zeros(n + 1, dtype=bool)
        ri = np.repeat(np.arange(len(rl)), rl)
        valid = (np.arange(n) - rs[ri]) >= WIN - 1          # the anchor window must lie inside one row (content-defined per row)
        cut[1:] = (((h >> np.uint64(40)) & mask) == 0) & valid
        del ri, valid
        cut[rs] = True                                     # row boundaries are chunk boundaries (row start = chunk start)
        b = np.nonzero(cut)[0]                             # chunk starts (and n)
        s, e = b[:-1], b[1:]
        # polynomial chunk hash, position independent: (P[e] - P[s]) * K^-s,  P[i] = sum_{j<i} a_j K^j
        pw = np.empty(n + 1, dtype=np.uint64); pw[0] = 1; pw[1:] = K; pw = np.cumprod(pw)
        ipw = np.empty(n + 1, dtype=np.uint64); ipw[0] = 1; ipw[1:] = KINV; ipw = np.cumprod(ipw)
        P = np.zeros(n + 1, dtype=np.uint64); P[1:] = np.cumsum(a * pw[:-1])
        hv = (P[e] - P[s]) * ipw[s] + (e - s).astype(np.uint64) * np.uint64(0xD6E8FEB86659FD93)
        row = np.searchsorted(rs, s, side="right") - 1
        offs.append((s - rs[row]).astype(np.int64)); lens.append((e - s).astype(np.int64)); hashes.append(hv)
        counts[r - len(rl):r] = np.bincount(row, minlength=len(rl))
    coff = np.concatenate(offs); clen = np.concatenate(lens)
    _, cid = np.unique(np.concatenate(hashes), return_inverse=True)
    cstart = np.concatenate([[0], np.cumsum(counts)])
    assert int(clen.sum()) == int(win.mlen.sum())
    return dict(cstart=cstart, coff=coff, clen=clen, cid=cid.astype(np.int64), n_ids=int(cid.max()) + 1, g=g, t_chunk=time.perf_counter() - t0)


def _expand(cs, rows, base):
    """chunk indices of the given rows (in order) and the base position of each row repeated per chunk"""
    n = cs["cstart"][rows + 1] - cs["cstart"][rows]
    tot = int(n.sum())
    rep = np.repeat(np.arange(len(rows)), n)
    first = np.concatenate([[0], np.cumsum(n)[:-1]])
    idx = cs["cstart"][rows][rep] + (np.arange(tot) - first[rep])
    return idx, rep


def occurrences(win, cs, perm, view):
    """stream occurrences of chunks in arrival order: (chunk index, stream position, arrival position)"""
    if view == "msg":
        mo, newc = message_order(win, perm)
        arr = np.repeat(np.arange(len(perm)), newc)
        ll = win.hdr_msg[mo] + win.mlen[mo] + 2
        start = np.concatenate([[0], np.cumsum(ll)[:-1]]) + win.hdr_msg[mo]
        idx, rep = _expand(cs, mo, start)
        pos = start[rep] + cs["coff"][idx]
        return idx, pos, arr[rep]
    # request view: row occurrences
    rows, rstart, rarr = [], [], []
    P = 0
    line = win.body_len + win.hdr_req + 2
    for i, r in enumerate(perm.tolist()):
        ix = win.moff[win.req_sess[r]] + win.ords[r]
        ln = win.mlen[ix]
        rows.append(ix); rstart.append(P + win.hdr_req[r] + 1 + np.cumsum(ln + 1) - (ln + 1)); rarr.append(np.full(len(ix), i))
        P += int(line[r])
    rows = np.concatenate(rows); rstart = np.concatenate(rstart); rarr = np.concatenate(rarr)
    idx, rep = _expand(cs, rows, rstart)
    pos = rstart[rep] + cs["coff"][idx]
    return idx, pos, rarr[rep]


def message_order(win, perm):
    seen = np.zeros(len(win.mlen), dtype=bool); out = []; newc = np.zeros(len(perm), dtype=np.int64)
    for i, r in enumerate(perm.tolist()):
        ix = win.moff[win.req_sess[r]] + win.ords[r]
        ix = ix[~seen[ix]]
        if len(ix) > 1:
            _, k = np.unique(ix, return_index=True); ix = ix[np.sort(k)]
        seen[ix] = True; out.append(ix); newc[i] = len(ix)
    return np.concatenate(out), newc


def vector_pass(win, cs, perm, view, scopes=tuple(X.SCOPES)):
    t0 = time.perf_counter()
    idx, pos, arr = occurrences(win, cs, perm, view)
    p16, p128 = win.part_ids(perm, 16)[arr], win.part_ids(perm, 128)[arr]
    cid = cs["cid"][idx]; w = cs["clen"][idx].astype(np.float64)
    o = np.argsort(cid, kind="stable")                     # stable: stream order inside every chunk id
    same = cid[o][1:] == cid[o][:-1]
    prev = np.full(len(cid), -1, dtype=np.int64)
    prev[o[1:][same]] = o[:-1][same]
    has = prev >= 0
    j, k = np.nonzero(has)[0], prev[has]
    d = pos[j] - pos[k]
    C = {s: float((w[j] * X.pi_vec(s, d, p16[j] == p16[k], p128[j] == p128[k])).sum()) for s in scopes}
    return dict(T=float(w.sum()), C=C, copy_bytes=float(w[j].sum()), n_occ=len(cid), t_pass=time.perf_counter() - t0)


def stream_pass(win, cs, perm, view, scopes=tuple(X.SCOPES)):
    """Algorithm 1'' literally: one pass, hash map last[chunk] -> (position, partitions)."""
    idx, pos, arr = occurrences(win, cs, perm, view)
    p16, p128 = win.part_ids(perm, 16)[arr], win.part_ids(perm, 128)[arr]
    last = {}; C = {s: 0.0 for s in scopes}; T = 0.0
    for t in range(len(idx)):
        c = int(cs["cid"][idx[t]]); w = float(cs["clen"][idx[t]]); T += w
        if c in last:
            q, a16, a128 = last[c]; d = np.array([pos[t] - q])
            for s in scopes:
                C[s] += w * float(X.pi_vec(s, d, np.array([a16 == p16[t]]), np.array([a128 == p128[t]]))[0])
        last[c] = (int(pos[t]), int(p16[t]), int(p128[t]))
    return dict(T=T, C=C)
