"""Mechanism study H1/H2/H3 (direct measurement): for every re-sent message occurrence of the arrival-ordered API
stream, the distance (bytes of the API stream) to the previous copy of the same message in the same session, and the
byte-weighted fraction of re-sent bytes whose previous copy lies inside the scope of each layout.
usage: python -I code/eab_arrival/mech_scope.py <workload> <tag> [N,N,...]   -> results/eab/rev3/mechanism/scope_direct.csv
Stream position model: API line = header + body, header = 28 + len(sid) + digits(turn) bytes (zstd JSONL format of
layouts.zstd_api); the same positions are used for Parquet / ClickHouse (the body column has no header: <= a few % shift).
Scope rules (hard thresholds on the copy distance d = start of the later occurrence - start of the earlier occurrence):
  z2M/z128M/z2G : d <= 2^21 / 2^27 / 2^31
  pq16/pq128    : same Parquet partition (F = 16 / 128 MiB of API bodies, one file) and d <= 2^21 (zstd window of level 3)
  chb_premerge  : same insert batch (<= 1000 requests / 4 MiB), parts are sorted by key so the copy is adjacent
  tk1M_hard     : d <= 2^20 (ClickHouse time-key part after merge: compression block <= 1 MiB of the column)
  tk1M_soft     : (1 - d / 2^20)+, probability that both occurrences fall in the same 1 MiB block for random alignment
"""
from __future__ import annotations

import csv
import os
import sys
import time

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C  # noqa: E402
from eab.common import PROCESSED, join_msg, mjson  # noqa: E402

OUT = os.path.join(C.RES, "mechanism")
os.makedirs(OUT, exist_ok=True)
MIB = 1 << 20


class Lite(C.WS):
    """C.WS without the API table (body lengths are rebuilt from message lengths)"""

    def __init__(self, w, tag):
        self.w, self.tag = w, tag
        self.d = os.path.join(PROCESSED, w, tag)
        rd = lambda n, cols=None: pq.read_table(os.path.join(self.d, n + ".parquet"), columns=cols)
        self.ses, self.msg, self.req = rd("sessions"), rd("messages"), rd("requests")
        self.sids = self.ses.column("sid").to_pylist()
        self.n_req = np.asarray(self.ses.column("n_requests").to_numpy(), dtype=np.int64)
        self.off = np.concatenate([[0], np.cumsum(self.n_req)]).astype(np.int64)
        self.req_sess = np.repeat(np.arange(len(self.sids)), self.n_req)
        self.req_turn = np.asarray(self.req.column("turn").to_numpy(), dtype=np.int64)
        cnt = {}
        for s in self.msg.column("sid").to_pylist():
            cnt[s] = cnt.get(s, 0) + 1
        self.n_msg = np.array([cnt.get(s, 0) for s in self.sids], dtype=np.int64)
        self.moff = np.concatenate([[0], np.cumsum(self.n_msg)]).astype(np.int64)
        self.msg_ord = np.asarray(self.msg.column("ord").to_numpy(), dtype=np.int64)
        self.ords = self.req.column("ords").to_pylist()
        self._mj = None
        mj, _, _ = self.mj()
        self.mlen = np.array([len(m.encode("utf-8")) for m in mj], dtype=np.int64)
        self.body_len = np.array([2 + int(self.mlen[np.asarray(o, dtype=np.int64) + self.moff[self.req_sess[r]]].sum())
                                  + max(len(o) - 1, 0) for r, o in enumerate(self.ords)], dtype=np.int64)


def run(w, tag, Ns):
    ws = Lite(w, tag)
    if w != "wildchat" or tag != "full3g_v2":      # validate body lengths against the staged API table
        a = pq.read_table(os.path.join(ws.d, "api.parquet"), columns=["body"])
        assert (pc.binary_length(a.column("body")).to_numpy() == ws.body_len).all(), "body_len mismatch"
        validated = True
    else:
        validated = False
    S_ses = len(ws.sids)
    hdr = np.array([28 + len(ws.sids[s]) + len(str(t)) for s, t in zip(ws.req_sess.tolist(), ws.req_turn.tolist())])
    line = ws.body_len + hdr
    rows = []
    for N in Ns:
        t0 = time.time()
        perm, times, active = C.arrival_order(ws.n_req, N)
        base = np.concatenate([[0], np.cumsum(line[perm])])[:-1]
        p16, p128 = np.zeros(len(perm), dtype=np.int32), np.zeros(len(perm), dtype=np.int32)
        for arr, F in ((p16, 16), (p128, 128)):
            for k, (a, b) in enumerate(ws.partitions(perm, F * MIB)):
                arr[a:b] = k
        bt = np.zeros(len(perm), dtype=np.int32)
        for k, (a, b) in enumerate(ws.batches(perm)):
            bt[a:b] = k
        nm = len(ws.mlen)
        LP = np.full(nm, -1.0)
        L16, L128, LB = (np.full(nm, -1, dtype=np.int32) for _ in range(3))
        acc = dict(S=0.0, U=0.0, R=0.0, z2M=0.0, z128M=0.0, z2G=0.0, pq16=0.0, pq128=0.0, chb=0.0, tk_hard=0.0, tk_soft=0.0,
                   nres_req=0, nres_req_in2M=0)
        hist = np.zeros(42)
        # request-level (count) version for comparison with arrival_stats.frac_gap_le_2MiB: previous request of session
        for i, r in enumerate(perm.tolist()):
            s = int(ws.req_sess[r])
            o = np.asarray(ws.ords[r], dtype=np.int64)
            ix = ws.moff[s] + o
            ln = ws.mlen[ix]
            st = 1 + np.cumsum(ln + 1) - (ln + 1)
            pos = base[i] + hdr[r] + st
            last = LP[ix]
            m = last >= 0
            acc["S"] += float(ln.sum())
            if m.any():
                w_ = ln[m]
                d = pos[m] - last[m]
                R = float(w_.sum())
                acc["R"] += R
                acc["U"] += float(ln[~m].sum())
                acc["z2M"] += float(w_[d <= (1 << 21)].sum())
                acc["z128M"] += float(w_[d <= (1 << 27)].sum())
                acc["z2G"] += float(w_[d <= (1 << 31)].sum())
                w2 = d <= (1 << 21)
                acc["pq16"] += float(w_[w2 & (L16[ix][m] == p16[i])].sum())
                acc["pq128"] += float(w_[w2 & (L128[ix][m] == p128[i])].sum())
                acc["chb"] += float(w_[LB[ix][m] == bt[i]].sum())
                hist += np.bincount(np.minimum(np.floor(np.log2(np.maximum(d, 1))).astype(int), 41), weights=w_, minlength=42)
                acc["tk_hard"] += float(w_[d <= MIB].sum())
                acc["tk_soft"] += float((w_ * np.clip(1 - d / MIB, 0, 1)).sum())
            else:
                acc["U"] += float(ln.sum())
            LP[ix] = pos
            L16[ix] = p16[i]
            L128[ix] = p128[i]
            LB[ix] = bt[i]
        R = acc["R"]
        row = dict(workload=w, tag=tag, N=N, sessions=S_ses, requests=len(perm), api_body_bytes=int(ws.body_len.sum()),
                   msg_bytes_all_occ=acc["S"], msg_bytes_unique_in_session=acc["U"], resent_bytes=R,
                   resent_frac=R / acc["S"], mean_req_per_session=len(perm) / S_ses,
                   mean_msgs_per_session=nm / S_ses, validated_body_len=validated,
                   F_api_over_msg=float(ws.body_len.sum()) / float(ws.mlen.sum()))
        for k_ in ("z2M", "z128M", "z2G", "pq16", "pq128", "chb", "tk_hard", "tk_soft"):
            row["inscope_" + k_] = acc[k_] / R if R else float("nan")
        rows.append(row)
        hp = os.path.join(OUT, "scope_dist_hist.csv")
        newh = not os.path.exists(hp)
        with open(hp, "a", newline="") as fh:
            wh = csv.writer(fh)
            if newh:
                wh.writerow(["workload", "tag", "N", "log2_d_bin", "resent_bytes"])
            for b_, v_ in enumerate(hist):
                wh.writerow([w, tag, N, b_, v_])
        print(time.strftime("%H:%M:%S"), w, tag, "N", N, {k: round(v, 4) for k, v in row.items() if k.startswith("inscope")},
              "resent", round(row["resent_frac"], 3), "t", round(time.time() - t0, 1), flush=True)
    p = os.path.join(OUT, "scope_direct.csv")
    new = not os.path.exists(p)
    with open(p, "a", newline="") as fh:
        wr = csv.DictWriter(fh, list(rows[0].keys()))
        if new:
            wr.writeheader()
        wr.writerows(rows)


if __name__ == "__main__":
    Ns = [int(x) for x in sys.argv[3].split(",")] if len(sys.argv) > 3 else [1, 10, 100, 1000]
    run(sys.argv[1], sys.argv[2], Ns)
