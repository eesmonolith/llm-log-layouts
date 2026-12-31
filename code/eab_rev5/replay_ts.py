"""Shared construction of the GHCP-gap replay timestamps (same algorithm and seeds as run_replay.py). build(ws, target_Na, seed, ghcp_npz) -> ts per request row."""
import numpy as np

def load_gap_seqs(npz):
    g = np.load(npz)
    t, sess, P = g["t"], g["sess"].astype(np.int64), g["prompt"]
    day = 1780272000.0
    keep = (P > 0) & (t >= day) & (t < day + 2 * 86400)
    bad = np.unique(sess[(t < day) | (t >= day + 2 * 86400)])
    keep &= ~np.isin(sess, bad)
    idx = np.flatnonzero(keep)
    o = np.lexsort((idx, t[idx], sess[idx]))
    idx = idx[o]
    ss, tt = sess[idx], t[idx]
    cut = np.flatnonzero(np.diff(ss) != 0) + 1
    seqs = [np.diff(x) for x in np.split(tt, cut) if len(x) >= 2]
    return seqs, np.array([len(x) + 1 for x in seqs])

def build(ws, RO, target, seed, npz):
    S = len(ws.sids); nreq = np.asarray(ws.n_req, dtype=np.int64); off = ws.off
    seqs, lens = load_gap_seqs(npz)
    rng = np.random.default_rng(seed)
    gaps = []
    for s in range(S):
        n = int(nreq[s]); need = n - 1
        if need <= 0:
            gaps.append(np.zeros(0)); continue
        ok = np.flatnonzero(lens >= n)
        if len(ok):
            gaps.append(seqs[int(rng.choice(ok))][:need].copy())
        else:
            parts, tot = [], 0
            while tot < need:
                q = seqs[int(rng.integers(len(seqs)))]; parts.append(q); tot += len(q)
            gaps.append(np.concatenate(parts)[:need])
    perm_s = rng.permutation(S)
    def build_ts(rate):
        r2 = np.random.default_rng(seed + 1)
        starts = np.cumsum(r2.exponential(1.0 / rate, size=S))
        ts = np.zeros(int(nreq.sum()))
        for k, s in enumerate(perm_s):
            n = int(nreq[s])
            if n == 0: continue
            ts[off[s]:off[s + 1]] = starts[k] + np.concatenate([[0.0], np.cumsum(gaps[s])])
        return ts
    lo, hi = 1e-6, 1e3
    for _ in range(40):
        mid = (lo * hi) ** 0.5
        if float(RO.real_order(ws, build_ts(mid))[2].mean()) < target: lo = mid
        else: hi = mid
    return build_ts((lo * hi) ** 0.5)
