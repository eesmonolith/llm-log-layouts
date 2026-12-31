"""Arrival-order ingest study (review W4): arrival model, workload loading and re-ordering.

Arrival model (documented, synthetic, identical for every workload):
  * the log has N concurrent session slots. Sessions are taken in the staged order of the subset (hash priority).
  * session s emits request t at time start_s + sum_{j<=t} g(s, j), g ~ Exp(1) i.i.d. (one numpy stream, seed fixed,
    so the gap of (s, j) does not depend on N).
  * a slot whose session emitted its last request immediately starts the next unstarted session.
  * the log order is the order of event times (ties broken by (session, turn)).
N = 1 reproduces the session-grouped order of the bulk loads. The real timestamps of the dumps are NOT used:
SWE-style workloads carry synthetic timestamps (eab.common.synth_ts) and real dumps (WildChat, StudyChat) do not
give a concurrency level that can be varied. The model only fixes how many sessions are interleaved.
"""
from __future__ import annotations

import heapq
import os
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(HERE)
if CODE not in sys.path:
    sys.path.insert(0, CODE)

from eab import stage as ST  # noqa: E402
from eab.common import PROCESSED, ROOT, join_msg, mjson  # noqa: E402

RES = os.path.join(ROOT, "results", "eab", "rev3")
SEED = 20261027


def arrival_order(n_req, N, seed=SEED):
    """n_req: requests per session (staged order). -> (perm: global request row ids in log order,
    times, active: number of started-but-unfinished sessions when each request is emitted)."""
    S = len(n_req)
    off = np.concatenate([[0], np.cumsum(n_req)]).astype(np.int64)
    R = int(off[-1])
    g = np.random.default_rng(seed).exponential(1.0, size=R)
    N = max(1, min(N, S))
    heap = []
    for s in range(N):
        if n_req[s] > 0:
            heap.append((float(g[off[s]]), s, 0))
    heapq.heapify(heap)
    nxt = N
    perm = np.empty(R, dtype=np.int64)
    times = np.empty(R)
    active = np.empty(R, dtype=np.int32)
    i = 0
    while heap:
        tm, s, t = heapq.heappop(heap)
        perm[i] = off[s] + t
        times[i] = tm
        active[i] = len(heap) + 1
        i += 1
        if t + 1 < n_req[s]:
            heapq.heappush(heap, (tm + float(g[off[s] + t + 1]), s, t + 1))
        else:
            while nxt < S and n_req[nxt] == 0:
                nxt += 1
            if nxt < S:
                heapq.heappush(heap, (tm + float(g[off[nxt]]), nxt, 0))
                nxt += 1
    assert i == R
    return perm, times, active


class WS:
    """a staged workload held as Arrow tables (staging order = sessions, then turns / ords)"""

    def __init__(self, w, tag):
        self.w, self.tag = w, tag
        self.d = os.path.join(PROCESSED, w, tag)
        if not os.path.exists(os.path.join(self.d, "api.parquet")):
            ST.materialize_api(self.d)
        self.ses = pq.read_table(os.path.join(self.d, "sessions.parquet"))
        self.msg = pq.read_table(os.path.join(self.d, "messages.parquet"))
        self.req = pq.read_table(os.path.join(self.d, "requests.parquet"))
        self.api = pq.read_table(os.path.join(self.d, "api.parquet"))
        # Linux rerun: pyarrow Table.take on a many-chunk table concatenates all chunks on every call (2.3 s per 1000-row batch of the 3 GB table on the server); one chunk per column
        # makes it O(rows taken). Bytes and orders are unchanged. Columns whose total exceeds 2 GiB as 32-bit string cannot be combined and stay chunked.
        def _cc(t):
            import pyarrow as pa
            try: t = t.combine_chunks()          # pyarrow keeps a 32-bit string column in several chunks when it exceeds 2 GiB (no exception)
            except Exception: pass
            if any(c.num_chunks > 1 for c in t.columns):
                # Exgentic v2 all-days message view (> 2 GiB of content): cast string columns to large_string (same Parquet physical type, 64-bit offsets), then combine
                try: t = t.cast(pa.schema([pa.field(f.name, pa.large_string() if pa.types.is_string(f.type) else f.type) for f in t.schema])).combine_chunks()
                except Exception: pass
            return t
        self.api = _cc(self.api); self.msg = _cc(self.msg); self.req = _cc(self.req)
        assert self.api.num_rows == self.req.num_rows
        self.sids = self.ses.column("sid").to_pylist()
        self.n_req = np.asarray(self.ses.column("n_requests").to_numpy(), dtype=np.int64)
        self.off = np.concatenate([[0], np.cumsum(self.n_req)]).astype(np.int64)
        rs = self.req.column("sid").to_pylist()
        rt = self.req.column("turn").to_pylist()
        # contiguity / ordering contract of the staged tables
        self.req_sess = np.repeat(np.arange(len(self.sids)), self.n_req)
        assert all(rs[i] == self.sids[self.req_sess[i]] for i in range(0, len(rs), max(1, len(rs) // 5000)))
        self.req_turn = np.asarray(rt, dtype=np.int64)
        ms = self.msg.column("sid").to_pylist()
        cnt = {}
        for s in ms:
            cnt[s] = cnt.get(s, 0) + 1
        self.n_msg = np.array([cnt.get(s, 0) for s in self.sids], dtype=np.int64)
        self.moff = np.concatenate([[0], np.cumsum(self.n_msg)]).astype(np.int64)
        self.msg_ord = np.asarray(self.msg.column("ord").to_numpy(), dtype=np.int64)
        assert (self.msg_ord == np.arange(len(ms)) - self.moff[np.repeat(np.arange(len(self.sids)), self.n_msg)]).all()
        self.ords = self.req.column("ords").to_pylist()
        self.body_len = np.asarray(pc.binary_length(self.api.column("body")).to_numpy(), dtype=np.int64)
        self._mj = None

    # ---- per-message canonical JSON (the contract of every layout)
    def mj(self):
        if self._mj is None:
            c = {k: self.msg.column(k).to_pylist() for k in ("role", "content", "tool_name", "tokens", "ts", "user", "extra")}
            self._mj = [mjson(join_msg(c["role"][i], c["content"][i], c["tool_name"][i], c["tokens"][i], c["ts"][i],
                                        c["user"][i], c["extra"][i])) for i in range(self.msg.num_rows)]
            self._content = c["content"]
            self._extra = c["extra"]
        return self._mj, self._content, self._extra

    def message_order(self, perm):
        """message rows in order of first occurrence (by arrival of the first request that contains them).
        -> (rows, n_new_per_arrival_position)"""
        seen = [set() for _ in self.sids]
        out = []
        newc = np.zeros(len(perm), dtype=np.int64)
        for i, r in enumerate(perm.tolist()):
            s = int(self.req_sess[r])
            sn = seen[s]
            base = int(self.moff[s])
            k = 0
            for o in self.ords[r]:
                if o not in sn:
                    sn.add(o)
                    out.append(base + o)
                    k += 1
            newc[i] = k
        return np.asarray(out, dtype=np.int64), newc

    def batches(self, perm, max_rows=1000, max_bytes=4 << 20):
        """consecutive arrival slices [(a, b)) with <= max_rows requests and <= max_bytes of API bodies
        (an insert batch of a gateway; also used for the model)"""
        bl = self.body_len[perm]
        out, a, acc = [], 0, 0
        for i, x in enumerate(bl.tolist()):
            if i > a and (i - a >= max_rows or acc + x > max_bytes):
                out.append((a, i))
                a, acc = i, 0
            acc += x
        if a < len(bl):
            out.append((a, len(bl)))
        return out

    def partitions(self, perm, F):
        """time partitions: cut when the accumulated API-body bytes reach F"""
        bl = self.body_len[perm]
        cs = np.cumsum(bl)
        out, a = [], 0
        k = 1
        idx = np.searchsorted(cs, np.arange(1, int(cs[-1] // F) + 1) * F, side="left")
        prev = 0
        for i in idx.tolist():
            i = i + 1
            if i > prev:
                out.append((prev, i))
                prev = i
        if prev < len(bl):
            out.append((prev, len(bl)))
        return out


def arrival_stats(ws, perm, active):
    """how far apart consecutive requests of a session end up (the copy distance of prefix copies)"""
    pos = np.empty(len(perm), dtype=np.int64)
    pos[perm] = np.arange(len(perm))
    cb = np.concatenate([[0], np.cumsum(ws.body_len[perm])])
    first = ws.off[:-1]
    has_prev = (ws.req_turn > 0)
    r = np.nonzero(has_prev)[0]
    # bytes of bodies that arrived strictly between request r-1 and r of the same session
    dbytes = cb[pos[r]] - cb[pos[r - 1] + 1]
    dreq = pos[r] - pos[r - 1] - 1
    w = ws.body_len[r - 1].astype(float)   # byte-weighted by the size of the repeated prefix
    o = np.argsort(dbytes)
    cw = np.cumsum(w[o]) / w.sum()
    return {"mean_active_sessions": float(active.mean()),
            "gap_requests_p50": float(np.percentile(dreq, 50)), "gap_requests_p90": float(np.percentile(dreq, 90)),
            "gap_bytes_p50": float(np.percentile(dbytes, 50)), "gap_bytes_p90": float(np.percentile(dbytes, 90)),
            "gap_bytes_wp50": float(dbytes[o][min(np.searchsorted(cw, 0.5), len(o) - 1)]),
            "gap_bytes_wp90": float(dbytes[o][min(np.searchsorted(cw, 0.9), len(o) - 1)]),
            "frac_gap_le_2MiB": float((dbytes <= (2 << 20)).mean()),
            "mean_req_bytes": float(ws.body_len.mean())}
