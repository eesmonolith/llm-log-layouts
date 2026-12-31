"""rev8 item 1 (W2/Q1): independence of windows. For each staged window computes (sid -> n_requests), per-message 64-bit content hash (blake2b of role + 0x00 + content),
per-request body hash (blake2b-64 of api.parquet body) and per-request message-sequence hash. Then reports overlap fractions for
 (a) v1 d0224 vs v2 d0224, v1 d0128 vs v2 d0128, (b) OpenHands ohs21 vs ohs22, (c) all pairs of the 11 windows (message-byte overlap).
Only aggregates are written. Read-only on processed/eab/<workload>/<tag>.  usage: python -I code/eab_rev8/i1_overlap.py"""
import os, sys, json, hashlib, csv, itertools
import numpy as np, pyarrow.parquet as pq
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT = os.path.join(ROOT, "results/eab/rev8/i1_overlap"); CACHE = os.path.join(ROOT, "processed/eab/rev8/i1_cache"); os.makedirs(CACHE, exist_ok=True)
WIN = {"d0224": "exgentic", "d0128": "exgentic", "v2d0224": "exgentic", "v2d0503": "exgentic", "v2d0423": "exgentic", "v2d0128": "exgentic", "v2r0125": "exgentic", "v2r0412": "exgentic",
       "v2r0421": "exgentic", "ohs21": "openhands", "ohs22": "openhands"}
def h64(b): return int.from_bytes(hashlib.blake2b(b, digest_size=8).digest(), "little")
def load(tag):
    d = os.path.join(ROOT, "processed/eab", WIN[tag], tag); cp = os.path.join(CACHE, tag + ".npz")
    if os.path.exists(cp):
        z = np.load(cp, allow_pickle=True); return {k: z[k] for k in z.files}
    ss = pq.read_table(os.path.join(d, "sessions.parquet")).to_pydict()
    mh, mb, msid, mord = [], [], [], []
    pf = pq.ParquetFile(os.path.join(d, "messages.parquet"))
    for b in pf.iter_batches(batch_size=20000, columns=["sid", "ord", "role", "content"]):
        for s, o, r, c in zip(*(b.column(i).to_pylist() for i in range(4))):
            c = c or ""; bb = c.encode(); mh.append(h64(r.encode() + b"\0" + bb)); mb.append(len(bb)); msid.append(s); mord.append(o)
    req = pq.read_table(os.path.join(d, "requests.parquet")).to_pydict()
    # message hash lookup (sid, ord) -> index
    idx = {(s, o): i for i, (s, o) in enumerate(zip(msid, mord))}
    mh_a = np.array(mh, dtype=np.uint64)
    seqh = []
    for s, ords in zip(req["sid"], req["ords"]):
        seqh.append(h64(mh_a[[idx[(s, o)] for o in ords]].tobytes()))
    bh = []
    pf = pq.ParquetFile(os.path.join(d, "api.parquet"))
    for b in pf.iter_batches(batch_size=50, columns=["body"]):
        for x in b.column(0).to_pylist(): bh.append(h64(x.encode()))
    z = dict(sess_sid=np.array(ss["sid"], dtype=object), sess_n=np.array(ss["n_requests"]), msg_hash=mh_a, msg_bytes=np.array(mb, dtype=np.int64), msg_sid=np.array(msid, dtype=object),
             req_sid=np.array(req["sid"], dtype=object), req_turn=np.array(req["turn"]), req_ts=np.array(req["ts"]), seq_hash=np.array(seqh, dtype=np.uint64), body_hash=np.array(bh, dtype=np.uint64))
    calls = pq.read_table(os.path.join(d, "calls.parquet")).to_pydict(); z["call_ts"] = np.array(calls["ts"]); z["call_sid"] = np.array(calls["sid"], dtype=object); z["call_turn"] = np.array(calls["turn"])
    np.savez(cp, **z); return z
def dist_bytes(z):
    u = {}
    for h, b in zip(z["msg_hash"].tolist(), z["msg_bytes"].tolist()): u.setdefault(h, b)
    return u
rows = []
def pair(a, b, label):
    A, B = load(a), load(b)
    sa, sb = set(A["sess_sid"].tolist()), set(B["sess_sid"].tolist()); com = sa & sb
    da, db = dist_bytes(A), dist_bytes(B)
    # per-occurrence message bytes of A whose hash appears anywhere in B / in the same session of B
    inB = np.array([h in db for h in A["msg_hash"].tolist()]); tot = A["msg_bytes"].sum()
    # same-sid, same-hash
    keyB = set(zip(B["msg_sid"].tolist(), B["msg_hash"].tolist()))
    same = np.array([(s, h) in keyB for s, h in zip(A["msg_sid"].tolist(), A["msg_hash"].tolist())])
    ia = {(s, t): i for i, (s, t) in enumerate(zip(A["req_sid"].tolist(), A["req_turn"].tolist()))}
    ib = {(s, t): i for i, (s, t) in enumerate(zip(B["req_sid"].tolist(), B["req_turn"].tolist()))}
    ck = sorted(set(ia) & set(ib)); ai = np.array([ia[k] for k in ck], dtype=int); bi = np.array([ib[k] for k in ck], dtype=int)
    body_eq = float((A["body_hash"][ai] == B["body_hash"][bi]).mean()) if len(ck) else float("nan")
    seq_eq = float((A["seq_hash"][ai] == B["seq_hash"][bi]).mean()) if len(ck) else float("nan")
    ca = {(s, t): v for s, t, v in zip(A["call_sid"].tolist(), A["call_turn"].tolist(), A["call_ts"].tolist())}
    cb = {(s, t): v for s, t, v in zip(B["call_sid"].tolist(), B["call_turn"].tolist(), B["call_ts"].tolist())}
    dt = np.array([ca[k] - cb[k] for k in ck]) if ck else np.array([np.nan])
    ns_eq = float(np.mean([int(A["sess_n"][list(A["sess_sid"]).index(s)]) == int(B["sess_n"][list(B["sess_sid"]).index(s)]) for s in list(com)[:2000]])) if com else float("nan")
    r = dict(label=label, A=a, B=b, sessions_A=len(sa), sessions_B=len(sb), sessions_common=len(com), frac_of_A=round(len(com) / len(sa), 4), frac_of_B=round(len(com) / len(sb), 4),
             requests_A=len(A["req_sid"]), requests_B=len(B["req_sid"]), requests_common_sid_turn=len(ck), req_frac_of_A=round(len(ck) / len(A["req_sid"]), 4),
             same_nrequests_among_common_sessions=round(ns_eq, 4), body_hash_equal_among_common_requests=round(body_eq, 4), msgseq_hash_equal_among_common=round(seq_eq, 4),
             msg_bytes_of_A_with_hash_in_B_window=round(float(A["msg_bytes"][inB].sum() / tot), 4), msg_bytes_of_A_same_sid_same_hash_in_B=round(float(A["msg_bytes"][same].sum() / tot), 4),
             distinct_msg_bytes_A_in_B=round(sum(v for h, v in da.items() if h in db) / sum(da.values()), 4),
             call_ts_diff_A_minus_B_q05=round(float(np.nanquantile(dt, .05)), 3), q50=round(float(np.nanquantile(dt, .5)), 3), q95=round(float(np.nanquantile(dt, .95)), 3))
    rows.append(r); print(json.dumps(r), flush=True)
    return r
for tag in WIN: load(tag); print("loaded", tag, flush=True)
pair("d0224", "v2d0224", "v1 vs v2, 2026-02-24"); pair("d0128", "v2d0128", "v1 vs v2, 2026-01-28")
pair("ohs21", "ohs22", "OpenHands run v2.1 vs v2.2"); pair("ohs22", "ohs21", "OpenHands run v2.2 vs v2.1")
with open(os.path.join(OUT, "pair_overlap.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0])); w.writeheader(); w.writerows(rows)
# all pairs: share of A's message bytes (occurrences) whose hash occurs in B
tags = list(WIN); D = {t: load(t) for t in tags}; DB = {t: set(D[t]["msg_hash"].tolist()) for t in tags}; M = []
for a in tags:
    tot = D[a]["msg_bytes"].sum(); row = {"A": a}
    for b in tags:
        if a == b: row[b] = 1.0; continue
        m = np.array([h in DB[b] for h in D[a]["msg_hash"].tolist()]); row[b] = round(float(D[a]["msg_bytes"][m].sum() / tot), 3)
    M.append(row)
with open(os.path.join(OUT, "msg_byte_overlap_matrix.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, ["A"] + tags); w.writeheader(); w.writerows(M)
# session-id overlap across all pairs
S = {t: set(D[t]["sess_sid"].tolist()) for t in tags}
with open(os.path.join(OUT, "sid_overlap_matrix.csv"), "w", newline="") as fh:
    w = csv.writer(fh); w.writerow(["A\\B"] + tags)
    for a in tags: w.writerow([a] + [len(S[a] & S[b]) for b in tags])
print("done")
