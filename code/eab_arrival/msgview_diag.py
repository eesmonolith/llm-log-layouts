"""rev4 diagnosis of the message-view inflation at N=1000 on swe_agent full3g_r4 (see results/eab/rev4/msgview_diag/REPORT.md).
usage: python -I code/eab_arrival/msgview_diag.py <outdir>
Only aggregates are written. Raw data are the staged public swe_agent tables."""
import hashlib, json, os, sys, time
import numpy as np, pandas as pd, zstandard as zstd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C  # noqa: E402
from eab_arrival.mech_scope import Lite  # noqa: E402

OUT = sys.argv[1]
W = "swe_agent"


def z(b, level=3, wlog=None):
    if wlog is None:
        p = zstd.ZstdCompressionParameters.from_level(level)
    else:
        p = zstd.ZstdCompressionParameters.from_level(level, window_log=wlog, enable_ldm=True)
    return len(zstd.ZstdCompressor(compression_params=p).compress(b))


def lines(ws, order, enc):
    return b"".join(enc[i] for i in order)


def session_perm_order(ws, sess_order):
    """message rows with sessions contiguous in the given session order (the N=1 order for a permuted staging)"""
    return np.concatenate([np.arange(ws.moff[s], ws.moff[s + 1]) for s in sess_order])


rows = []
for tag in ("smoke_v2", "full3g_r4"):
    t0 = time.time()
    ws = Lite(W, tag)
    mj, content, _ = ws.mj()
    msid = ws.msg.column("sid").to_pylist()
    enc = [('{"sid":%s,"ord":%d,"m":%s}\n' % (json.dumps(msid[i]), int(ws.msg_ord[i]), mj[i])).encode() for i in range(len(mj))]
    encm = [(m + "\n").encode() for m in mj]
    S = len(ws.sids)
    rec = dict(tag=tag, sessions=S, messages=len(mj), msg_bytes=sum(map(len, encm)))
    # ---- (b) staging order: adjacency
    task = np.array([s.split("#")[0] for s in ws.sids]); ten = ws.ses.column("tenant").to_pylist()
    ten = np.array(ten)
    rec["adj_same_task"] = float((task[1:] == task[:-1]).mean())
    rec["adj_same_tenant"] = float((ten[1:] == ten[:-1]).mean())
    rec["distinct_tasks"] = int(len(set(task)))
    # ---- (a) cross-session duplicates by content hash (role+tool_name+content)
    h = [hashlib.blake2b(((ws.msg.column("role")[i].as_py() or "") + "\x00" + (ws.msg.column("tool_name")[i].as_py() or "") + "\x00" + (content[i] or "")).encode(), digest_size=12).digest() for i in range(len(mj))]
    clen = np.array([len(c or "") for c in content])
    sidx = np.repeat(np.arange(S), ws.n_msg)
    first_s = {}
    dup_cross = np.zeros(len(h), bool); dup_same = np.zeros(len(h), bool)
    dist_ses = np.full(len(h), -1)
    for i, k in enumerate(h):
        if k in first_s:
            if first_s[k][0] != sidx[i]:
                dup_cross[i] = True; dist_ses[i] = sidx[i] - first_s[k][1]
            else:
                dup_same[i] = True
            first_s[k] = (first_s[k][0], sidx[i]) if False else first_s[k]
        else:
            first_s[k] = (sidx[i], sidx[i])
    # distance in sessions to the most recent earlier session holding the same content
    last = {}
    near_ses = np.full(len(h), -1)
    for i, k in enumerate(h):
        if k in last and last[k] != sidx[i]:
            near_ses[i] = sidx[i] - last[k]
        last[k] = sidx[i]
    tot = clen.sum()
    rec["content_bytes"] = int(tot)
    rec["xsess_dup_msg_share"] = float(dup_cross.mean())
    rec["xsess_dup_content_byte_share"] = float(clen[dup_cross].sum() / tot)
    rec["samesess_dup_content_byte_share"] = float(clen[dup_same].sum() / tot)
    # of cross-session dup bytes, share whose most recent earlier copy is within a 2 MiB raw window at N=1
    cum = np.concatenate([[0], np.cumsum([len(e) for e in encm])])
    lastpos = {}
    within = 0; xb = 0
    for i, k in enumerate(h):
        if dup_cross[i]:
            xb += clen[i]
            p = lastpos.get(k)
            if p is not None and cum[i] - cum[p] <= (2 << 20):
                within += clen[i]
        lastpos[k] = i
    # note: lastpos includes same-session copies, which is the nearest preceding copy of any session
    rec["xsess_dup_bytes_with_copy_within_2MiB_N1"] = float(within / max(xb, 1))
    near = near_ses[dup_cross]
    rec["xsess_dup_nearest_session_dist_p50"] = float(np.median(near)) if len(near) else None
    # ---- sorted N=1 vs permuted session order vs shuffled messages vs arrival
    base_ord = np.arange(len(mj))
    base_w = z(lines(ws, base_ord, enc)); base_m = z(lines(ws, base_ord, encm))
    rec["z3_N1_wrap"] = base_w; rec["z3_N1_mj"] = base_m
    rng = np.random.default_rng(7)
    ps = []
    for r in range(3):
        po = session_perm_order(ws, rng.permutation(S))
        ps.append(z(lines(ws, po, enc)) / base_w)
    rec["sesperm_ratio_wrap_mean"] = float(np.mean(ps)); rec["sesperm_ratio_wrap_min"] = float(np.min(ps)); rec["sesperm_ratio_wrap_max"] = float(np.max(ps))
    po = session_perm_order(ws, rng.permutation(S))
    rec["sesperm_ratio_mj"] = z(lines(ws, po, encm)) / base_m
    # sessions sorted by hash of sid (explicit hash order)
    ho = np.argsort([hashlib.blake2b(s.encode(), digest_size=8).digest() for s in ws.sids])
    rec["hashorder_ratio_wrap"] = z(lines(ws, session_perm_order(ws, ho), enc)) / base_w
    sh = rng.permutation(len(mj))
    rec["shuffled_ratio_wrap"] = z(lines(ws, sh, enc)) / base_w
    rec["shuffled_ratio_mj"] = z(lines(ws, sh, encm)) / base_m
    # long window sorted & shuffled (LDM 128 MiB)
    rec["z27_N1_wrap"] = z(lines(ws, base_ord, enc), wlog=27)
    rec["z27_shuffled_ratio_wrap"] = z(lines(ws, sh, enc), wlog=27) / rec["z27_N1_wrap"]
    # arrival orders
    for N in (10, 100, 1000):
        perm, _, _ = C.arrival_order(ws.n_req, N)
        order, _ = ws.message_order(perm)
        assert len(order) == len(mj) and len(set(order.tolist())) == len(mj)
        rec[f"arrival_N{N}_ratio_wrap"] = z(lines(ws, order, enc)) / base_w
        rec[f"arrival_N{N}_ratio_mj"] = z(lines(ws, order, encm)) / base_m
        if N == 1000:
            rec["arrival_N1000_z27_ratio_wrap"] = z(lines(ws, order, enc), wlog=27) / rec["z27_N1_wrap"]
    rec["secs"] = round(time.time() - t0, 1)
    rows.append(rec)
    print(json.dumps({k: (round(v, 4) if isinstance(v, float) else v) for k, v in rec.items()}), flush=True)
    pd.DataFrame(rows).T.to_csv(os.path.join(OUT, "msgview_diag.csv"), header=False)

# ---- density test: random k-session subsamples of the 3 GB set (staged order kept) vs hash-order-of-the-subsample
ws = Lite(W, "full3g_r4")
mj, content, _ = ws.mj()
msid = ws.msg.column("sid").to_pylist()
enc = [('{"sid":%s,"ord":%d,"m":%s}\n' % (json.dumps(msid[i]), int(ws.msg_ord[i]), mj[i])).encode() for i in range(len(mj))]
S = len(ws.sids); rng = np.random.default_rng(11)
dens = []
for k in (122, 500, 1000, 2097):
    for rep in range(3 if k < 2097 else 1):
        ss = np.sort(rng.choice(S, k, replace=False))
        a = z(lines(ws, session_perm_order(ws, ss), enc))
        b = z(lines(ws, session_perm_order(ws, rng.permutation(ss)), enc))
        dens.append(dict(k_sessions=k, rep=rep, raw_bytes=int(sum(len(enc[i]) for i in session_perm_order(ws, ss))), z3_staged=a, z3_permuted=b, ratio_perm_over_staged=b / a))
        print(dens[-1], flush=True)
pd.DataFrame(dens).to_csv(os.path.join(OUT, "density_subsample.csv"), index=False)
