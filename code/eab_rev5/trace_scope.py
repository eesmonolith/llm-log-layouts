"""W1 (rev5): real arrival at production concurrency. Exact one-pass in-scope fraction, copy distance, concurrency and the
Eq. 5 inflation prediction on public production LLM-serving traces that carry per-request timestamps and either session
linkage (GHCP agent trace, Qwen-Bailian chat_id/parent_chat_id, BurstGPT Session ID) or prefix identity (Mooncake hash_ids).

usage: python -I code/eab_rev5/trace_scope.py <out_dir> [trace,trace,...]

Model of the stored stream (request view = API log): the requests are appended in timestamp order; request i occupies
size_i = input_tokens_i * b bytes (b = bytes per token, assumption, default 4; sensitivity 3 and 5). A request re-sends R_i tokens
of its parent request (the previous request of the same conversation); the bytes of the re-sent run are a copy of the bytes at the
same offset inside the parent, so the copy distance (start of later copy - start of earlier copy) is
    d_i = pos_i - pos_parent(i)            (= G_i + size_parent * b, G = bytes of other requests in between)
The bulk order sigma_1 groups each conversation, so d1_i = size_parent * b. A scope S (window or block) holds the copy iff d <= S
(hard rule, as in eab_arrival/mech_scope.py); soft rule (1 - d/S)+ for blocks. In-scope fraction = sum_i R_i [d_i <= S] / sum_i R_i
(byte weighted). Eq. 5 (design_draft3 Sec. 1.5 / Statement 2, mu = 1):
    I = (U + theta*miss_N*R) / (U + theta*miss_1*R),  miss = 1 - in-scope, U = novel bytes, R = re-sent bytes.
Concurrency N_a = mean number of conversations that have started (first request <= t) and are not finished (last request >= t) at the
time of each request (same definition as eab_arrival.core.arrival_order); N_recent(W) = mean number of distinct conversations with
a request in the last W seconds (idle sessions excluded).
"""
from __future__ import annotations

import os as _os
import csv
import gzip
import json
import os
import sys
import glob
import datetime
import collections

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
DS = _os.environ.get("EAB_DATA", "data") + ""
EXT = os.path.join(DS, "external_traces")
MIB = 1 << 20
SCOPES = [("64KiB", 1 << 16), ("1MiB", MIB), ("2MiB", 2 * MIB), ("16MiB", 16 * MIB), ("128MiB", 128 * MIB), ("2GiB", 2 << 30)]
B_LIST = [3, 4, 5]

# theta fitted in rev3 per layout class and workload (results/eab/rev3/mechanism/h1_theta_fit.csv; fit on rev3 arrival cells)
THETA = {
    "zp": {"agent_min": 0.6313, "agent_max": 0.8834, "all_median": 0.8806, "one": 1.0},   # zstd + parquet
    "ch": {"agent_min": 0.2011, "agent_max": 0.5366, "all_median": 0.6807, "one": 1.0},   # ClickHouse time key
}
LAYOUTS = [  # (name, in-scope column, theta class)
    ("zstd3_default_2MiB", "2MiB", "zp"), ("zstd3_long27_128MiB", "128MiB", "zp"), ("zstd3_long31_2GiB", "2GiB", "zp"),
    ("parquet16MiB_pq16", "pq16", "zp"), ("clickhouse_timekey_1MiB_soft", "1MiB_soft", "ch"),
    ("block64KiB_soft", "64KiB_soft", "zp"),
]


class Stream:
    """requests in arrival order. sess: compact conversation id; parent: index (in arrival order) of the parent request or -1;
    rtok: tokens re-sent from the parent (0 if none)."""

    def __init__(self, name, t, sess, size_tok, parent, rtok, meta=None):
        self.name, self.meta = name, meta or {}
        self.t, self.sess, self.size, self.parent, self.rtok = t, sess, size_tok, parent, rtok
        assert (np.diff(t) >= 0).all()
        assert (parent < np.arange(len(t))).all()


def order_by_time(t, *arrs):
    o = np.lexsort((np.arange(len(t)), t))
    return (t[o],) + tuple(a[o] for a in arrs), o


def linear_session_stream(name, t, sess, size, resent_fn=None, rtok=None, meta=None, valid=None):
    """sessions given by ids, parent = previous (valid) request of the same session in (time, row) order"""
    if valid is None:
        valid = np.ones(len(t), bool)
    idx = np.flatnonzero(valid)
    t, sess, size = t[idx], sess[idx], size[idx]
    rt = None if rtok is None else rtok[idx]
    o = np.lexsort((np.arange(len(t)), t))
    t, sess, size = t[o], sess[o], size[o]
    if rt is not None:
        rt = rt[o]
    n = len(t)
    parent = np.full(n, -1, dtype=np.int64)
    # previous request of the same session: stable sort by (sess, order)
    so = np.lexsort((np.arange(n), sess))
    ss = sess[so]
    same = ss[1:] == ss[:-1]
    parent[so[1:][same]] = so[:-1][same]
    _, sess_c = np.unique(sess, return_inverse=True)
    if rt is None:
        rt = resent_fn(size, parent)
    rt = np.where(parent >= 0, np.minimum(rt, size), 0)
    rt = np.minimum(rt, np.where(parent >= 0, size[np.maximum(parent, 0)], 0))
    return Stream(name, t, sess_c.astype(np.int64), size.astype(np.int64), parent, rt.astype(np.int64), meta)


def active_counts(S):
    """number of started-and-unfinished sessions at each request (incl. itself), and 'recent' counts"""
    t, sess = S.t, S.sess
    ns = sess.max() + 1
    first = np.full(ns, np.inf)
    last = np.full(ns, -np.inf)
    np.minimum.at(first, sess, t)
    np.maximum.at(last, sess, t)
    started = np.searchsorted(np.sort(first), t, side="right")
    finished = np.searchsorted(np.sort(last), t, side="left")
    act = started - finished
    out = {}
    # next request time of the same session
    n = len(t)
    nxt = np.full(n, np.inf)
    has_par = S.parent >= 0
    nxt[S.parent[has_par]] = t[has_par]       # parent's next request is the child (first child in time if branching)
    for W in (60, 600):
        starts = t
        ends = np.minimum(nxt, t + W)
        a = np.searchsorted(np.sort(starts), t, side="right") - np.searchsorted(np.sort(ends), t, side="right")
        # 'ends <= t' counts intervals closed at or before t (a request at its own time is open)
        out[W] = np.maximum(a, 1)
    return act, out


def wq(x, w, qs):
    o = np.argsort(x)
    c = np.cumsum(w[o])
    c = c / c[-1]
    return [float(x[o][np.searchsorted(c, q)]) for q in qs]


def metrics(S, b, label_extra=None):
    """returns (row dict of arrival statistics, per-scope rows)"""
    size_b = S.size * b
    pos = np.cumsum(size_b) - size_b
    m = (S.parent >= 0) & (S.rtok > 0)
    ii = np.flatnonzero(m)
    if len(ii) == 0:
        act, rec = active_counts(S)
        span = float(S.t[-1] - S.t[0])
        row = dict(trace=S.name, b=b, requests=len(S.t), conversations=int(S.sess.max() + 1), span_s=span, req_per_s=len(S.t) / span,
                   MB_per_s=float(size_b.sum()) / span / 1e6, total_MB=float(size_b.sum()) / 1e6, requests_with_parent=0,
                   Na_mean=float(act.mean()), note="no re-sent pairs (no parent linkage in this trace)")
        return row, [], dict(U=float(size_b.sum()), R=0.0, tot=float(size_b.sum()))
    pp = S.parent[ii]
    w = (S.rtok[ii] * b).astype(np.float64)
    d = (pos[ii] - pos[pp]).astype(np.float64)
    d1 = size_b[pp].astype(np.float64)
    G = d - d1
    tot_bytes = float(size_b.sum())
    R = float(w.sum())
    U = tot_bytes - R
    act, rec = active_counts(S)
    gap = S.t[ii] - S.t[pp]
    span = float(S.t[-1] - S.t[0])
    row = dict(trace=S.name, b=b, requests=len(S.t), conversations=int(S.sess.max() + 1), span_s=span,
               req_per_s=len(S.t) / span if span > 0 else float("nan"), MB_per_s=tot_bytes / span / 1e6 if span > 0 else float("nan"),
               total_MB=tot_bytes / 1e6, F=(U + R) / U, resent_share=R / tot_bytes, requests_with_parent=int(m.sum()),
               Na_mean=float(act.mean()), Na_median=float(np.median(act)), Na_p95=float(np.quantile(act, 0.95)), Na_max=int(act.max()),
               Nrecent60_mean=float(rec[60].mean()), Nrecent600_mean=float(rec[600].mean()),
               gap_s_p50=float(np.median(gap)) if len(gap) else float("nan"), gap_s_p90=float(np.quantile(gap, 0.9)) if len(gap) else float("nan"),
               mean_req_KB=float(size_b.mean() / 1e3), G_mean_over_Nam1_m=float(G.mean() / ((act.mean() - 1) * size_b.mean())) if act.mean() > 1 else float("nan"))
    q = wq(d, w, [0.5, 0.9, 0.99])
    row.update(d_wp50_B=q[0], d_wp90_B=q[1], d_wp99_B=q[2], G_mean_B=float(np.average(G, weights=w)))
    bps = tot_bytes / span if span > 0 else float("nan")
    for sname, sc in SCOPES:       # seconds of traffic that fit in the scope at the mean byte rate, and share of re-sent bytes whose parent gap is shorter
        row["fill_s_" + sname] = sc / bps
        row["gapshare_le_fill_" + sname] = float(w[gap <= sc / bps].sum() / R)
    srows = []
    for sname, sc in SCOPES:
        r = dict(trace=S.name, b=b, scope=sname, scope_bytes=sc)
        r["inscope_N"] = float(w[d <= sc].sum() / R)
        r["inscope_1"] = float(w[d1 <= sc].sum() / R)
        r["inscope_soft_N"] = float((w * np.clip(1 - d / sc, 0, 1)).sum() / R)
        r["inscope_soft_1"] = float((w * np.clip(1 - d1 / sc, 0, 1)).sum() / R)
        srows.append(r)
    # parquet 16 MiB file + 2 MiB window
    f16 = (np.floor(pos[ii] / (16 * MIB)) == np.floor(pos[pp] / (16 * MIB)))
    f16_1 = np.ones(len(ii), bool)
    pq_N = float(w[(d <= 2 * MIB) & f16].sum() / R)
    pq_1 = float(w[d1 <= 2 * MIB].sum() / R)
    srows.append(dict(trace=S.name, b=b, scope="pq16", scope_bytes=2 * MIB, inscope_N=pq_N, inscope_1=pq_1, inscope_soft_N=pq_N, inscope_soft_1=pq_1))
    return row, srows, dict(U=U, R=R, tot=tot_bytes)


def eq5_rows(S, b, srows, ur):
    U, R = ur["U"], ur["R"]
    cols = {r["scope"]: r for r in srows}
    out = []
    for lname, key, cls in LAYOUTS:
        if key.endswith("_soft"):
            r = cols[key[:-5]]
            mN, m1 = 1 - r["inscope_soft_N"], 1 - r["inscope_soft_1"]
        else:
            r = cols[key]
            mN, m1 = 1 - r["inscope_N"], 1 - r["inscope_1"]
        for tname, th in THETA[cls].items():
            infl = (U + th * mN * R) / (U + th * m1 * R)
            out.append(dict(trace=S.name, b=b, layout=lname, miss_N=mN, miss_1=m1, theta_set=tname, theta=th, pred_inflation=infl,
                            cap_1_plus_R_over_U=1 + R / U))
    # layouts whose prediction does not depend on arrival order
    out.append(dict(trace=S.name, b=b, layout="clickhouse_sidkey_final", miss_N=0.0, miss_1=0.0, theta_set="structural", theta=float("nan"),
                    pred_inflation=1.0, cap_1_plus_R_over_U=1 + R / U))
    out.append(dict(trace=S.name, b=b, layout="postgresql_toast", miss_N=1.0, miss_1=1.0, theta_set="structural", theta=float("nan"),
                    pred_inflation=1.0, cap_1_plus_R_over_U=1 + R / U))
    return out


# ------------------------------------------------------------------ loaders
def load_ghcp_npz(path, name, rmode):
    d = np.load(path)
    P, C, CA, SL = d["prompt"], d["compl"], d["cached"], d["seglcp"]
    valid = P > 0
    sess = d["sess"].astype(np.int64)
    t = d["t"]
    # clock outliers (calls stamped 2019 .. 2026-01, or a month later): drop every session that has a call outside [day 00:00 UTC, day+2 d)
    day = datetime.datetime(2026, 6, int(name.split("_")[1][2:4]), tzinfo=datetime.timezone.utc).timestamp()
    bad_call = (t < day) | (t >= day + 2 * 86400)
    bad_sess = np.unique(sess[bad_call])
    drop = np.isin(sess, bad_sess)
    print(f"  {name}: sessions with a clock-outlier call dropped: {len(bad_sess)} of {sess.max()+1}; calls dropped {int(drop.sum())} of {len(t)}", flush=True)
    valid = valid & ~drop
    # compute re-sent tokens against the previous valid call of the same session (after time sort), by mode
    rt_seg = SL.copy()                      # segment-signature LCP with previous call (computed in time order per session in ghcp_load)

    def resent_fn_factory(arrs):
        def fn(size, parent):
            raise RuntimeError
        return fn
    S = linear_session_stream(name, t, sess, P, rtok=np.zeros(len(t), np.int64), valid=valid)
    # recompute modes on the sorted stream: need per-request attributes in the same order
    idx = np.flatnonzero(valid)
    o = np.lexsort((np.arange(len(idx)), t[idx]))
    ids = idx[o]
    par = S.parent
    ppar = np.where(par >= 0, par, 0)
    size = S.size
    if rmode == "seglcp":
        # seglcp was computed against the previous call of the session in the raw (time-sorted per session) order, which may be an
        # invalid call; recompute is not possible without segments, so valid-previous equality is checked
        r = SL[ids]
    elif rmode == "cached":
        r = np.minimum(CA[ids], size[ppar])
    elif rmode == "upper":
        r = np.minimum(size, size[ppar])
    else:
        raise ValueError(rmode)
    S.rtok = np.where(par >= 0, np.minimum(np.minimum(r, size), size[ppar]), 0).astype(np.int64)
    S.meta = dict(rmode=rmode, invalid_calls_dropped=int((~valid).sum()), tokens_prompt_sum=int(P[valid].sum()))
    return S


def load_burst(path, name):
    import csv as _csv
    t, sid, req, resp, mod, typ = [], [], [], [], [], []
    with open(path) as f:
        rd = _csv.reader(f)
        next(rd)
        ids = {}
        for r in rd:
            t.append(float(r[0])); sid.append(r[1]); req.append(int(r[4])); resp.append(int(r[5])); mod.append(r[3]); typ.append(r[7])
    return (np.array(t), np.array(sid), np.array(req), np.array(resp), np.array(mod), np.array(typ))


def load_hash_trace(path, block_tok):
    R = [json.loads(l) for l in open(path)]
    return R


def qwen_stream(path, name, block=16):
    R = [json.loads(l) for l in open(path)]
    n = len(R)
    t = np.array([r["timestamp"] for r in R], dtype=np.float64)
    cid = np.array([r["chat_id"] for r in R], dtype=np.int64)
    pid = np.array([r["parent_chat_id"] for r in R], dtype=np.int64)
    il = np.array([r["input_length"] for r in R], dtype=np.int64)
    o = np.lexsort((np.arange(n), t))
    pos_of = {int(cid[i]): k for k, i in enumerate(o)}
    t2 = t[o]
    size = il[o]
    parent = np.array([pos_of.get(int(pid[i]), -1) if pid[i] >= 0 else -1 for i in o], dtype=np.int64)
    missing = int(sum(1 for i in o if pid[i] >= 0 and int(pid[i]) not in pos_of))
    # parent must come before the child in time order
    bad = int(((parent >= np.arange(n)) & (parent >= 0)).sum())
    parent = np.where(parent >= np.arange(n), -1, parent)
    hs = [R[i]["hash_ids"] for i in o]
    rtok = np.zeros(n, dtype=np.int64)
    for k in range(n):
        p = parent[k]
        if p >= 0:
            a, bb = hs[k], hs[p]
            m = min(len(a), len(bb))
            if m:
                eq = np.asarray(a[:m]) == np.asarray(bb[:m])
                l = m if eq.all() else int(np.argmin(eq))
                # the parent's last block may be a padded block whose hash changes when the first output token arrives (README Q2);
                # a shared prefix of l full blocks is counted as l * block tokens, capped by the parent input length
                rtok[k] = min(l * block, size[parent[k]], size[k])
    # conversation id = root of the parent chain
    root = np.arange(n)
    for k in range(n):
        if parent[k] >= 0:
            root[k] = root[parent[k]]
    _, sess = np.unique(root, return_inverse=True)
    S = Stream(name, t2, sess.astype(np.int64), size, parent, rtok,
               meta=dict(missing_parent=missing, parent_after_child=bad, types=dict(collections.Counter(R[i]["type"] for i in o))))
    return S, hs


def mooncake_stream(path, name, block=512, pop_max=128):
    R = [json.loads(l) for l in open(path)]
    n = len(R)
    t = np.array([r["timestamp"] for r in R], dtype=np.float64) / 1000.0
    il = np.array([r["input_length"] for r in R], dtype=np.int64)
    hs = [r["hash_ids"] for r in R]
    assert (np.diff(t) >= 0).all()
    cnt = collections.Counter(h for x in hs for h in x)
    tips = {}
    parent = np.full(n, -1, dtype=np.int64)
    rtok = np.zeros(n, dtype=np.int64)
    for i in range(n):
        h = hs[i]
        full = len(h) if il[i] % block == 0 else len(h) - 1
        for j in range(len(h) - 1, -1, -1):
            p = tips.get(h[j])
            if p is not None:
                if cnt[h[j]] <= pop_max and j + 1 >= 2:
                    parent[i] = p
                    rtok[i] = (j + 1) * block
                break
        if full > 0:
            tips[h[full - 1]] = i
    root = np.arange(n)
    for k in range(n):
        if parent[k] >= 0:
            root[k] = root[parent[k]]
    _, sess = np.unique(root, return_inverse=True)
    rtok = np.minimum(rtok, il)
    S = Stream(name, t, sess.astype(np.int64), il, parent, rtok, meta=dict(pop_max=pop_max))
    return S, hs


def any_copy_metrics(S, hs, block, b):
    """nearest earlier copy of every block (any request): blocks whose hash was seen before are re-sent, at distance
    pos(block, now) - pos(block, previous occurrence). Returns byte-weighted in-scope for scopes and the re-sent share."""
    size_b = S.size * b
    pos = np.cumsum(size_b) - size_b
    mx = max(max(h) for h in hs if len(h)) + 1
    last = np.full(mx, -1, dtype=np.int64)
    bb = block * b
    ds = []
    novel = 0
    for i, h in enumerate(hs):
        a = np.asarray(h, dtype=np.int64)
        p = pos[i] + np.arange(len(a), dtype=np.int64) * bb
        lp = last[a]
        m = lp >= 0
        ds.append(p[m] - lp[m])
        novel += int((~m).sum())
        last[a] = p
    d = np.concatenate(ds)
    R = len(d) * bb
    tot_full = (len(d) + novel) * bb
    out = dict(trace=S.name, b=b, resent_blocks=len(d), novel_blocks=novel, resent_share_blocks=len(d) / (len(d) + novel), F_blocks=(len(d) + novel) / max(novel, 1))
    for sname, sc in SCOPES:
        out["inscope_anycopy_" + sname] = float((d <= sc).mean())
    out["d_p50_B"] = float(np.quantile(d, 0.5)); out["d_p90_B"] = float(np.quantile(d, 0.9))
    return out


# ------------------------------------------------------------------ driver
def write_csv(path, rows):
    keys = []
    for r in rows:
        for k in r:
            if k not in keys:
                keys.append(k)
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, keys)
        w.writeheader()
        w.writerows(rows)


def thin(S, frac, seed=0):
    """uniform random subsample of conversations (emulates a lower sampling rate of the same production stream)"""
    rng = np.random.default_rng(seed)
    keep = rng.random(S.sess.max() + 1) < frac
    km = keep[S.sess]
    idx = np.flatnonzero(km)
    newpos = np.full(len(S.t), -1, dtype=np.int64)
    newpos[idx] = np.arange(len(idx))
    par = np.where(S.parent[idx] >= 0, newpos[np.maximum(S.parent[idx], 0)], -1)
    _, sess = np.unique(S.sess[idx], return_inverse=True)
    return Stream(S.name + f"@{frac:g}", S.t[idx], sess.astype(np.int64), S.size[idx], par, S.rtok[idx], S.meta)


def run_stream(S, rows_a, rows_s, rows_e, bs=B_LIST):
    for b in bs:
        a, s, ur = metrics(S, b)
        rows_a.append(a)
        rows_s.extend(s)
        rows_e.extend((eq5_rows(S, b, s, ur) if s else []))
        print(f"  {S.name} b={b}: Na={a['Na_mean']:.1f} F={a.get('F', float('nan')):.2f} resent={a.get('resent_share', 0):.3f} "
              + (f"in-scope 2MiB N/1 = {[r['inscope_N'] for r in s if r['scope']=='2MiB'][0]:.3f}/{[r['inscope_1'] for r in s if r['scope']=='2MiB'][0]:.3f}" if s else "no pairs"), flush=True)


def main():
    out = sys.argv[1]
    which = sys.argv[2].split(",") if len(sys.argv) > 2 else ["ghcp0601", "ghcp0606", "qwen", "mooncake", "burst"]
    os.makedirs(out, exist_ok=True)
    rows_a, rows_s, rows_e, rows_x = [], [], [], []
    cache = os.path.join(ROOT, "processed", "eab_rev5")
    for key in which:
        print("==", key, flush=True)
        if key.startswith("ghcp"):
            day = {"ghcp0601": "0601", "ghcp0606": "0606"}[key]
            for rmode in ("seglcp", "cached", "upper"):
                S = load_ghcp_npz(os.path.join(cache, f"ghcp_{day}.npz"), f"ghcp_{day}_{rmode}", rmode)
                run_stream(S, rows_a, rows_s, rows_e)
                if rmode == "cached":
                    for frac in (0.5, 0.2, 0.1, 0.05, 0.02, 0.01):
                        for seed in range(3):
                            St = thin(S, frac, seed)
                            St.name = f"ghcp_{day}_{rmode}@{frac:g}_s{seed}"
                            run_stream(St, rows_a, rows_s, rows_e, bs=[4])
        elif key == "qwen":
            for f, nm in (("qwen_traceA_blksz_16", "qwen_A_chat"), ("qwen_traceB_blksz_16", "qwen_B_api"),
                          ("qwen_thinking_blksz_16", "qwen_thinking"), ("qwen_coder_blksz_16", "qwen_coder")):
                S, hs = qwen_stream(os.path.join(EXT, "qwen_bailian", f + ".jsonl"), nm)
                print(" meta", S.meta)
                run_stream(S, rows_a, rows_s, rows_e)
                for b in B_LIST:
                    rows_x.append(any_copy_metrics(S, hs, 16, b))
        elif key == "mooncake":
            for f, nm in (("traces/conversation_trace", "mooncake_conversation"), ("traces/toolagent_trace", "mooncake_toolagent"),
                          ("traces/synthetic_trace", "mooncake_synthetic"), ("arxiv-trace/mooncake_trace", "mooncake_arxiv")):
                for pm in (128, 10 ** 9):
                    S, hs = mooncake_stream(os.path.join(DS, "Mooncake_traces", f + ".jsonl"), nm + ("" if pm == 128 else "_anyparent"), 512, pm)
                    run_stream(S, rows_a, rows_s, rows_e)
                    if pm == 128:
                        for b in B_LIST:
                            rows_x.append(any_copy_metrics(S, hs, 512, b))
        elif key == "burst":
            t, sid, req, resp, mod, typ = load_burst(os.path.join(EXT, "burstgpt", "BurstGPT_3.csv"), "burst")
            conv = (typ == "Conversation log") & (req > 0)
            has = np.array([len(x) > 0 and x != "" for x in sid])
            sel = conv & has
            # re-sent tokens: assume the request carries the previous request and response (upper); also lower: previous request only
            for rmode in ("upper_req_resp", "lower_req_only"):
                if rmode == "upper_req_resp":
                    fn = lambda size, parent, resp_sorted=None: None
                S = None
                # build stream, then compute rtok on the sorted stream using sizes only
                S = linear_session_stream("burstgpt_conv_" + rmode, t, sid, req, rtok=np.zeros(len(t), np.int64), valid=sel)
                par = S.parent
                pp = np.maximum(par, 0)
                if rmode == "upper_req_resp":
                    # previous request + previous response, capped by this request's length (resp tokens of the parent via row lookup)
                    idx = np.flatnonzero(sel)
                    o = np.lexsort((np.arange(len(idx)), t[idx]))
                    resp_s = resp[idx][o]
                    r = np.minimum(S.size, S.size[pp] + resp_s[pp])
                else:
                    r = np.minimum(S.size, S.size[pp])
                S.rtok = np.where(par >= 0, r, 0).astype(np.int64)
                run_stream(S, rows_a, rows_s, rows_e)
    tag = "_".join(which) if len(which) < 5 else "all"
    write_csv(os.path.join(out, f"arrival_{tag}.csv"), rows_a)
    write_csv(os.path.join(out, f"scope_{tag}.csv"), rows_s)
    write_csv(os.path.join(out, f"eq5_{tag}.csv"), rows_e)
    if rows_x:
        write_csv(os.path.join(out, f"anycopy_{tag}.csv"), rows_x)


if __name__ == "__main__":
    main()
