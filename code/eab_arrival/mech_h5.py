"""H5: why per-session (seekable) zstd frames are larger than one stream. Measures (1) the cross-session shared fraction of message
bytes (message identity = role + tool_name + content; line identity = lines >= 32 bytes) and (2) a control experiment on the message
stream (lines '{"sid","ord","m"}' in (sid, ord) order, zstd level 3): mono = one stream, window_log 31 + LDM; seek = one frame per
session, window_log 27 + LDM (parameters of eab/systems/zdisk.py). The control is run on all messages and on the messages whose key
occurs in a single session only (cross-session shared messages removed from both). The remaining penalty is the per-frame start-up cost.
usage: python -I code/eab_arrival/mech_h5.py <workload> <tag>  -> results/eab/rev3/mechanism/h5_cross_session.csv"""
import csv
import os
import sys
import time
from collections import defaultdict

import numpy as np
import zstandard as zstd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES  # noqa: E402
from eab_arrival.mech_scope import Lite  # noqa: E402

M = os.path.join(RES, "mechanism")


def params(wlog):
    return zstd.ZstdCompressionParameters.from_level(3, window_log=wlog, enable_ldm=True)


def mono_size(chunks):
    c = zstd.ZstdCompressor(compression_params=params(31)).compressobj()
    n = 0
    for b in chunks:
        n += len(c.compress(b))
    return n + len(c.flush())


def seek_size(chunks):
    cc = zstd.ZstdCompressor(compression_params=params(27))
    return sum(len(cc.compress(b)) for b in chunks)


def main():
    w, tag = sys.argv[1], sys.argv[2]
    t0 = time.time()
    ws = Lite(w, tag)
    mj, content, _ = ws.mj()
    role = ws.msg.column("role").to_pylist()
    tool = ws.msg.column("tool_name").to_pylist()
    msess = np.repeat(np.arange(len(ws.sids)), ws.n_msg)
    key = [hash((role[i], tool[i], content[i])) for i in range(len(mj))]
    sess_of = defaultdict(set)
    for i, k in enumerate(key):
        sess_of[k].add(int(msess[i]))
    ns = np.array([len(sess_of[k]) for k in key])
    # per (session, key) distinct: count the bytes of a key once per session
    seen = set()
    first = np.zeros(len(mj), dtype=bool)
    for i, k in enumerate(key):
        sk = (int(msess[i]), k)
        if sk not in seen:
            seen.add(sk)
            first[i] = True
    L = ws.mlen
    U = float(L[first].sum())
    shared = float(L[first & (ns > 1)].sum())
    # bytes a global dedup would remove: every key counted once overall
    gseen = set()
    gfirst = np.zeros(len(mj), dtype=bool)
    for i, k in enumerate(key):
        if k not in gseen:
            gseen.add(k)
            gfirst[i] = True
    U_global = float(L[first & gfirst].sum())
    # line level
    lsess = defaultdict(set)
    lb = []
    for i in np.nonzero(first)[0].tolist():
        c = content[i]
        if not c:
            continue
        for ln in c.split("\n"):
            if len(ln) >= 32:
                h = hash(ln)
                lsess[h].add(int(msess[i]))
                lb.append((h, len(ln.encode("utf-8")) + 1))
    lt = sum(b for _, b in lb)
    ls = sum(b for h, b in lb if len(lsess[h]) > 1)
    # order (sid, ord)
    rank = np.argsort(np.argsort(np.array(ws.sids, dtype=object)))
    order = np.lexsort((ws.msg_ord, rank[msess]))
    sids = ws.msg.column("sid").to_pylist()

    def lines(sel):
        per = defaultdict(list)
        for i in order.tolist():
            if sel[i]:
                per[msess[i]].append(('{"sid":"%s","ord":%d,"m":%s}\n' % (sids[i], ws.msg_ord[i], mj[i])).encode("utf-8"))
        return [b"".join(v) for s, v in sorted(per.items(), key=lambda kv: rank[kv[0]])]

    res = {}
    for name, sel in (("all", np.ones(len(mj), dtype=bool)), ("exclusive_only", ns == 1)):
        fr = lines(sel)
        raw = sum(len(x) for x in fr)
        m_ = mono_size(fr)
        s_ = seek_size(fr)
        res[name] = (raw, m_, s_, len(fr))
        print(time.strftime("%H:%M:%S"), w, name, "raw", raw, "mono", m_, "seek", s_, "penalty", round(s_ / m_ - 1, 4), flush=True)
    # control (c): per-session frames with a trained dictionary (trained on even sessions, evaluated on odd sessions only)
    fr = lines(np.ones(len(mj), dtype=bool))
    even, odd = fr[0::2], fr[1::2]
    DSZ = 112 << 10
    samples = even if len(even) <= 20000 else even[:20000]
    dct = zstd.train_dictionary(DSZ, samples, level=3)
    cd = zstd.ZstdCompressor(compression_params=params(27), dict_data=dct)
    ctl = dict(odd_mono=mono_size(odd), odd_seek=seek_size(odd), odd_seek_dict=sum(len(cd.compress(b)) for b in odd),
               dict_bytes=len(dct.as_bytes()), odd_raw=sum(len(x) for x in odd))
    print(w, "dict control", ctl, flush=True)
    ov = len(zstd.ZstdCompressor(compression_params=params(27)).compress(b"\n"))
    row = dict(workload=w, tag=tag, sessions=len(ws.sids), messages=len(mj), unique_in_session_msg_bytes=U,
               frac_msg_bytes_key_in_multiple_sessions=shared / U, frac_removed_by_global_msg_dedup=1 - U_global / U,
               line_bytes_ge32=lt, frac_line_bytes_in_multiple_sessions=ls / lt if lt else float("nan"))
    for name, (raw, m_, s_, nf) in res.items():
        row.update({f"{name}_raw": raw, f"{name}_mono": m_, f"{name}_seek": s_, f"{name}_frames": nf,
                    f"{name}_penalty": s_ / m_ - 1, f"{name}_abs_extra": s_ - m_})
    row.update({"ctl_" + k: v for k, v in ctl.items()})
    row["ctl_seek_penalty"] = ctl["odd_seek"] / ctl["odd_mono"] - 1
    row["ctl_seek_dict_penalty_excl_dict"] = ctl["odd_seek_dict"] / ctl["odd_mono"] - 1
    row["ctl_seek_dict_penalty_incl_dict"] = (ctl["odd_seek_dict"] + ctl["dict_bytes"]) / ctl["odd_mono"] - 1
    row["tiny_frame_bytes"] = ov
    row["frame_overhead_upper_bound_all"] = ov * res["all"][3]
    row["seconds"] = round(time.time() - t0, 1)
    p = os.path.join(M, "h5_cross_session.csv")
    new = not os.path.exists(p)
    with open(p, "a", newline="") as fh:
        wr = csv.DictWriter(fh, list(row.keys()))
        if new:
            wr.writeheader()
        wr.writerow(row)
    print(row)


main()
