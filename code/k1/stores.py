"""Methods A, B, C, D for the K1 kill test.

A  per-session message-hash dedup + zstd   (Laminar-style, per trace)
B  global message dedup (content-hash) + zstd blocks, requests = arrays of message ids
C  zstd --long (LDM, window 2^27) over the full-history JSONL export, one stream
D  edit script over request t-1 + cross-session CDC fragment dictionary + checkpoints
   + liveness table (message-instance lifetimes) for Q2 propagation / Q3 aggregates

B and D share ContentStore / MsgTable (store_core.py); B+CDC and D-noCDC are ablations.
"""
from __future__ import annotations

import bisect
import difflib
import json
import math
import time
from collections import defaultdict

import numpy as np
import zstandard as zstd

from .cdc import Chunker, whole
from .checkpoint import place_checkpoints
from .model import mjson, request_ts, time_bucket
from .store_core import ContentStore, MsgTable
from .zutil import delta_ids, pack, undelta_ids, unpack, unzz1, vdec, venc, zc, zd, zz1

KEEP, DROP, INS = 0, 1, 2


# ----------------------------------------------------------------------------- helpers
def _per_request_hits(vals, lens):
    """sum of vals over CSR segments given by lens."""
    cs = np.zeros(vals.size + 1, dtype=np.float64 if vals.dtype.kind == "f" else np.int64)
    np.cumsum(vals, out=cs[1:])
    off = np.zeros(lens.size + 1, dtype=np.int64)
    np.cumsum(lens, out=off[1:])
    return cs[off[1:]] - cs[off[:-1]]


def _group(per_req, req_sidx, req_ts, by, width, sids, tenants):
    nz = per_req != 0
    v = per_req[nz].astype(np.float64)
    out = {}
    if by == "session":
        acc = np.bincount(req_sidx[nz], weights=v, minlength=len(sids))
        for i in np.flatnonzero(acc).tolist():
            out[sids[i]] = int(round(acc[i]))
    elif by == "tenant":
        tn = sorted({t for t in tenants if t is not None} | ({None} if None in tenants else set()),
                    key=lambda x: (x is None, x))
        code = {t: i for i, t in enumerate(tn)}
        tcode = np.array([code.get(t, 0) for t in tenants], dtype=np.int64)
        acc = np.bincount(tcode[req_sidx[nz]], weights=v, minlength=len(tn))
        for i in np.flatnonzero(acc).tolist():
            out[tn[i]] = int(round(acc[i]))
    else:
        ts = req_ts[nz]
        ok = ~np.isnan(ts)
        b = time_bucket(ts[ok], width)
        if b.size:
            ub, inv = np.unique(b, return_inverse=True)
            acc = np.bincount(inv, weights=v[ok])
            for k, a in zip(ub.tolist(), acc.tolist()):
                if a:
                    out[int(k)] = int(round(a))
    return out


def align(prev: list, cur: list) -> list:
    """Order-preserving edit script prev -> cur: KEEP k / DROP k / INS ids. A trailing DROP
    is implicit."""
    lp = len(prev)
    if len(cur) >= lp and cur[:lp] == prev:
        ops = [(KEEP, lp)] if lp else []
        if len(cur) > lp:
            ops.append((INS, cur[lp:]))
        return ops
    ops = []
    sm = difflib.SequenceMatcher(None, prev, cur, autojunk=False)
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag == "equal":
            ops.append((KEEP, i2 - i1))
        elif tag == "delete":
            ops.append((DROP, i2 - i1))
        elif tag == "insert":
            ops.append((INS, cur[j1:j2]))
        else:
            ops.append((DROP, i2 - i1))
            ops.append((INS, cur[j1:j2]))
    if ops and ops[-1][0] == DROP:
        ops.pop()
    return ops


def liveness(lists, ops_all):
    """Message-instance lifetimes: rows (mid, a, b) with mid in ctx(t) for a <= t < b."""
    rows_m, rows_a, rows_b = [], [], []
    inst: list = []
    T = len(lists)
    for t, cur in enumerate(lists):
        if t == 0:
            new = [(m, 0) for m in cur]
        else:
            new = []
            i = 0
            for code, arg in ops_all[t]:
                if code == KEEP:
                    new.extend(inst[i:i + arg])
                    i += arg
                elif code == DROP:
                    for m, b in inst[i:i + arg]:
                        rows_m.append(m); rows_a.append(b); rows_b.append(t)
                    i += arg
                else:
                    new.extend((m, t) for m in arg)
            for m, b in inst[i:]:
                rows_m.append(m); rows_a.append(b); rows_b.append(t)
        inst = new
    for m, b in inst:
        rows_m.append(m); rows_a.append(b); rows_b.append(T)
    return (np.array(rows_m, dtype=np.int64), np.array(rows_a, dtype=np.int64),
            np.array(rows_b, dtype=np.int64))


# ----------------------------------------------------------------------------- B / D base
class _MTStore:
    name = "?"

    def __init__(self, level=19, cblock=1 << 18, placement="owner", splitter=whole,
                 rblock_ints=1 << 15, mblock=1024):
        self.level = level
        self.cs = ContentStore(level, cblock, placement)
        self.mt = MsgTable(self.cs, splitter, level, mblock)
        self.splitter = splitter
        self.rblock_ints = rblock_ints
        self.sids: list = []
        self.tenants: list = []
        self.sid_index: dict = {}
        self.sess_block: list = []
        self.rblocks: list = []
        self._pending: list = []
        self._pending_ints = 0
        self._sess_blob = b""
        self.ingest_s = 0.0

    @classmethod
    def build(cls, sessions, **kw):
        s = cls(**kw)
        t0 = time.perf_counter()
        for sess in sessions:
            s.ingest(sess)
        s.finalize()
        s.ingest_s = time.perf_counter() - t0
        return s

    def ingest(self, sess):
        sidx = len(self.sids)
        self.sids.append(sess["sid"])
        self.tenants.append(sess.get("tenant"))
        self.sid_index[sess["sid"]] = sidx
        self.sess_block.append(-1)
        cache: dict = {}
        lists = []
        for req in sess["requests"]:
            row = []
            for m in req:
                k = id(m)
                mid = cache.get(k)
                if mid is None:
                    mid = cache[k] = self.mt.add(m)
                row.append(mid)
            lists.append(row)
        ts = np.array([request_ts(r) for r in sess["requests"]], dtype=np.float64)
        rec = self.encode_session(sidx, lists, ts)
        self._pending.append(rec)
        self._pending_ints += rec["cost"]
        if self._pending_ints >= self.rblock_ints_limit():
            self._flush()

    def rblock_ints_limit(self):
        return self.rblock_ints

    def _flush(self):
        if not self._pending:
            return
        bid = len(self.rblocks)
        self.rblocks.append(self._enc_block(self._pending))
        for r in self._pending:
            self.sess_block[r["sidx"]] = bid
        self._pending = []
        self._pending_ints = 0

    def finalize(self):
        self._flush()
        self.mt.finalize()
        self.cs.finalize()
        self._refresh_sess()

    def _refresh_sess(self):
        self._sess_blob = zc(json.dumps([self.sids, self.tenants, self.sess_block],
                                        ensure_ascii=False).encode(), self.level)

    # ------------------------------------------------------------- sizes
    def nbytes(self) -> dict:
        d = {}
        d.update(self.cs.nbytes())
        d.update(self.mt.nbytes())
        d["request_layer"] = sum(len(b) for b in self.rblocks)
        d["sessions"] = len(self._sess_blob)
        return d

    def total_bytes(self):
        return sum(self.nbytes().values())

    # ------------------------------------------------------------- Q1
    def _record(self, sidx, cache):
        bid = self.sess_block[sidx]
        key = ("R", bid)
        recs = cache.get(key)
        if recs is None:
            recs = cache[key] = {r["sidx"]: r for r in self._dec_block(self.rblocks[bid])}
        return recs[sidx]

    def q1(self, sid, t, cache=None):
        cache = {} if cache is None else cache
        sidx = self.sid_index[sid]
        rec = self._record(sidx, cache)
        return [self.mt.get(m, cache) for m in self._mids(rec, t)]

    def n_requests(self, sid):
        return self._record(self.sid_index[sid], {})["T"]

    # ------------------------------------------------------------- columnar scan
    def _all_records(self):
        for blob in self.rblocks:
            if blob:
                yield from self._dec_block(blob)

    # ------------------------------------------------------------- Q2
    def q2_substring(self, pat: str, level="session"):
        mask = self.mt.match_substring(pat.encode("utf-8"), check_boundaries=self.splitter is not whole)
        return self._propagate(mask, level)

    def q2_tool(self, name: str, level="session"):
        tid = self.mt.tools.lookup(name)
        cols = self.mt.all_cols()
        mask = cols["tool"] == tid if tid >= 0 else np.zeros(cols["tool"].size, bool)
        return self._propagate(mask, level)

    # ------------------------------------------------------------- Q3
    def q3(self, by="tenant", width=3600.0, role=None, tool=None):
        cols = self.mt.all_cols()
        w = cols["tokens"].astype(np.int64).copy()
        if role is not None:
            rid = self.mt.roles.lookup(role)
            w[cols["role"] != rid] = 0
        if tool is not None:
            tid = self.mt.tools.lookup(tool)
            w[cols["tool"] != tid] = 0
        per_req, req_sidx, req_ts = self._per_request(w)
        return _group(per_req, req_sidx, req_ts, by, width, self.sids, self.tenants)

    # ------------------------------------------------------------- Q4
    def erase(self, user: str) -> dict:
        t0 = time.perf_counter()
        st = {"user": user, "sessions_affected": 0, "sessions_removed": 0,
              "req_blocks_rewritten": 0, "req_bytes_written": 0}
        uid = self.mt.users.lookup(user)
        if uid < 0:
            st["time_s"] = time.perf_counter() - t0
            return st
        cols = self.mt.all_cols()
        umask = cols["user"] == uid
        affected = self._affected_sessions(umask)
        st["sessions_affected"] = len(affected)
        by_block = defaultdict(list)
        for s in affected:
            by_block[self.sess_block[s]].append(s)
        for bid, ss in by_block.items():
            recs = self._dec_block(self.rblocks[bid])
            ss = set(ss)
            out = []
            for r in recs:
                if r["sidx"] not in ss:
                    out.append(r)
                    continue
                lists = [[m for m in l if not umask[m]] for l in self._all_mids(r)]
                if not any(lists):
                    st["sessions_removed"] += 1
                    sidx = r["sidx"]
                    self.sid_index.pop(self.sids[sidx], None)
                    self.sids[sidx] = None
                    self.tenants[sidx] = None
                    self.sess_block[sidx] = -1
                    continue
                ts = np.array([cols["ts"][l[-1]] if l else math.nan for l in lists], dtype=np.float64)
                out.append(self.encode_session(r["sidx"], lists, ts))
            self.rblocks[bid] = self._enc_block(out) if out else b""
            st["req_blocks_rewritten"] += 1
            st["req_bytes_written"] += len(self.rblocks[bid])
        mstats, freed = self.mt.tombstone(np.flatnonzero(umask))
        st.update(mstats)
        st.update(self.cs.release(freed))
        self.mt.users.tombstone(user)
        self.mt._refresh_dicts()
        self._refresh_sess()
        st["time_s"] = time.perf_counter() - t0
        st["bytes_written_total"] = (st["req_bytes_written"] + st["msg_bytes_written"]
                                     + st["content_bytes_written"])
        return st

    # ------------------------------------------------------------- test hooks
    def all_stored_text(self) -> bytes:
        """Every decompressed persisted byte (payload, meta, dictionaries, sessions)."""
        parts = [self.cs.all_raw(), self.mt.all_meta_text(), zd(self._sess_blob)]
        parts.append(json.dumps([self.mt.users.names, self.mt.tools.names, self.mt.roles.names],
                                ensure_ascii=False).encode())
        return b"\n".join(parts)

    def live_sids(self):
        return [s for s in self.sids if s is not None]


class StoreB(_MTStore):
    """B: global message dedup (meta+content), content stored once per distinct content
    string; request = array of message ids (delta-zigzag varint + zstd)."""
    name = "B"

    def __init__(self, cdc=False, **kw):
        kw.setdefault("splitter", Chunker() if cdc else whole)
        super().__init__(**kw)
        if cdc:
            self.name = "B+CDC"

    def encode_session(self, sidx, lists, ts):
        lens = np.array([len(l) for l in lists], dtype=np.int64)
        flat = np.array([m for l in lists for m in l], dtype=np.int64)
        return {"sidx": sidx, "T": len(lists), "lens": lens, "ids": flat, "ts": ts,
                "cost": int(lens.sum()) + len(lists)}

    def _enc_block(self, recs):
        H = [len(recs)]
        for r in recs:
            H += [r["sidx"], r["T"]]
        lens = np.concatenate([r["lens"] for r in recs])
        ids = np.concatenate([r["ids"] for r in recs])
        ts = np.concatenate([r["ts"] for r in recs])
        return zc(pack([venc(H), venc(lens), venc(delta_ids(ids)), ts.tobytes()]), self.level)

    def _dec_block(self, blob):
        H, L, I, TS = unpack(zd(blob))
        H = vdec(H).tolist()
        lens = vdec(L)
        ids = undelta_ids(vdec(I))
        ts = np.frombuffer(TS, dtype=np.float64)
        recs = []
        rp = ip = 0
        for k in range(H[0]):
            sidx, T = H[1 + 2 * k], H[2 + 2 * k]
            ln = lens[rp:rp + T]
            n = int(ln.sum())
            recs.append({"sidx": sidx, "T": T, "lens": ln, "ids": ids[ip:ip + n], "ts": ts[rp:rp + T],
                         "cost": n + T})
            rp += T
            ip += n
        return recs

    def _mids(self, rec, t):
        off = int(rec["lens"][:t].sum())
        return rec["ids"][off:off + int(rec["lens"][t])].tolist()

    def _all_mids(self, rec):
        out, off = [], 0
        ids = rec["ids"].tolist()
        for n in rec["lens"].tolist():
            out.append(ids[off:off + n])
            off += n
        return out

    def _columns(self):
        recs = list(self._all_records())
        if not recs:
            z = np.zeros(0, np.int64)
            return z, z, z, np.zeros(0), z
        lens = np.concatenate([r["lens"] for r in recs])
        ids = np.concatenate([r["ids"] for r in recs])
        req_sidx = np.concatenate([np.full(r["T"], r["sidx"], dtype=np.int64) for r in recs])
        req_t = np.concatenate([np.arange(r["T"], dtype=np.int64) for r in recs])
        req_ts = np.concatenate([r["ts"] for r in recs])
        return lens, ids, req_sidx, req_ts, req_t

    def _per_request(self, w):
        lens, ids, req_sidx, req_ts, _ = self._columns()
        return _per_request_hits(w[ids], lens), req_sidx, req_ts

    def _propagate(self, mask, level):
        lens, ids, req_sidx, req_ts, req_t = self._columns()
        hit = _per_request_hits(mask[ids].astype(np.int64), lens) > 0
        if level == "session":
            return {self.sids[i] for i in np.unique(req_sidx[hit]).tolist()}
        return {(self.sids[s], t) for s, t in zip(req_sidx[hit].tolist(), req_t[hit].tolist())}

    def _affected_sessions(self, umask):
        lens, ids, req_sidx, _, _ = self._columns()
        hit = _per_request_hits(umask[ids].astype(np.int64), lens) > 0
        return sorted(set(req_sidx[hit].tolist()))


class StoreD(_MTStore):
    """D: per-session edit scripts (KEEP/DROP/INS over message ids, checkpoints placed by the
    exact DP) + CDC fragment dictionary + liveness table."""
    name = "D"

    def __init__(self, cdc=True, R=20000, chunker=None, **kw):
        kw.setdefault("splitter", (chunker or Chunker()) if cdc else whole)
        super().__init__(**kw)
        self.R = R
        if not cdc:
            self.name = "D-noCDC"

    def encode_session(self, sidx, lists, ts):
        T = len(lists)
        ops_all = [None] + [align(lists[t - 1], lists[t]) for t in range(1, T)]
        n = [len(l) for l in lists]
        full = [1 + x for x in n]
        delta = [0] + [1 + sum(1 + (len(a) if c == INS else 0) for c, a in ops_all[t])
                       for t in range(1, T)]
        C = set(place_checkpoints(full, delta, n, self.R))
        script, ckpts, last = [], [], 0
        for t in range(T):
            if t in C:
                ckpts.append((t, len(script)))
                script.append((n[t] << 1) | 1)
                last = 0
                for m in lists[t]:
                    script.append(zz1(m - last))
                    last = m
            else:
                ops = ops_all[t]
                script.append(len(ops) << 1)
                for code, arg in ops:
                    if code == INS:
                        script.append((len(arg) << 2) | INS)
                        for m in arg:
                            script.append(zz1(m - last))
                            last = m
                    else:
                        script.append((arg << 2) | code)
        lm, la, lb = liveness(lists, ops_all)
        return {"sidx": sidx, "T": T, "script": np.array(script, dtype=np.int64), "ckpts": ckpts,
                "lm": lm, "la": la, "lb": lb, "ts": ts, "cost": len(script) + 3 * lm.size}

    def _enc_block(self, recs):
        H = [len(recs)]
        for r in recs:
            H += [r["sidx"], r["T"], r["script"].size, r["lm"].size, len(r["ckpts"])]
            for t, o in r["ckpts"]:
                H += [t, o]
        S = np.concatenate([r["script"] for r in recs])
        lm = np.concatenate([r["lm"] for r in recs])
        la = np.concatenate([r["la"] for r in recs])
        lb = np.concatenate([r["lb"] for r in recs])
        ts = np.concatenate([r["ts"] for r in recs])
        return zc(pack([venc(H), venc(S), venc(delta_ids(lm)), venc(la), venc(lb - la),
                        ts.tobytes()]), self.level)

    def _dec_block(self, blob):
        H, S, LM, LA, LL, TS = unpack(zd(blob))
        H = vdec(H).tolist()
        S = vdec(S)
        lm = undelta_ids(vdec(LM))
        la = vdec(LA)
        lb = la + vdec(LL)
        ts = np.frombuffer(TS, dtype=np.float64)
        recs = []
        p = 1
        sp = lp = rp = 0
        for _ in range(H[0]):
            sidx, T, ns, nl, nc = H[p:p + 5]
            p += 5
            ck = [(H[p + 2 * i], H[p + 2 * i + 1]) for i in range(nc)]
            p += 2 * nc
            recs.append({"sidx": sidx, "T": T, "script": S[sp:sp + ns], "ckpts": ck,
                         "lm": lm[lp:lp + nl], "la": la[lp:lp + nl], "lb": lb[lp:lp + nl],
                         "ts": ts[rp:rp + T], "cost": ns + 3 * nl})
            sp += ns
            lp += nl
            rp += T
        return recs

    @staticmethod
    def _run(s, p, cur, last, steps, emit=None):
        for _ in range(steps):
            h = s[p]
            p += 1
            if h & 1:
                last = 0
                cur = []
                for _ in range(h >> 1):
                    last += unzz1(s[p])
                    p += 1
                    cur.append(last)
            else:
                new = []
                i = 0
                for _ in range(h >> 1):
                    v = s[p]
                    p += 1
                    code, k = v & 3, v >> 2
                    if code == KEEP:
                        new.extend(cur[i:i + k])
                        i += k
                    elif code == DROP:
                        i += k
                    else:
                        for _ in range(k):
                            last += unzz1(s[p])
                            p += 1
                            new.append(last)
                cur = new
            if emit is not None:
                emit.append(cur)
        return cur

    def _mids(self, rec, t):
        ck = rec["ckpts"]
        j = bisect.bisect_right([c for c, _ in ck], t) - 1
        tc, off = ck[j]
        end = ck[j + 1][1] if j + 1 < len(ck) else rec["script"].size
        s = rec["script"][off:end].tolist()
        return self._run(s, 0, None, 0, t - tc + 1)

    def _all_mids(self, rec):
        out: list = []
        self._run(rec["script"].tolist(), 0, None, 0, rec["T"], emit=out)
        return out

    def _live(self):
        recs = list(self._all_records())
        if not recs:
            z = np.zeros(0, np.int64)
            return z, z, z, z, z, np.zeros(0), z
        base = np.zeros(len(recs) + 1, dtype=np.int64)
        np.cumsum([r["T"] for r in recs], out=base[1:])
        nl = [r["lm"].size for r in recs]
        lrec = np.repeat(np.arange(len(recs)), nl)
        lm = np.concatenate([r["lm"] for r in recs])
        la = np.concatenate([r["la"] for r in recs])
        lb = np.concatenate([r["lb"] for r in recs])
        req_sidx = np.concatenate([np.full(r["T"], r["sidx"], dtype=np.int64) for r in recs])
        req_ts = np.concatenate([r["ts"] for r in recs])
        sidx_of_rec = np.array([r["sidx"] for r in recs], dtype=np.int64)
        return lm, la, lb, base[lrec], sidx_of_rec[lrec], req_ts, req_sidx

    def _per_request(self, w):
        """O(|liveness| + #requests): difference array over request index."""
        lm, la, lb, lbase, _, req_ts, req_sidx = self._live()
        diff = np.zeros(req_sidx.size + 1, dtype=np.int64)
        wv = w[lm]
        np.add.at(diff, lbase + la, wv)
        np.add.at(diff, lbase + lb, -wv)
        return np.cumsum(diff[:-1]), req_sidx, req_ts

    def _propagate(self, mask, level):
        lm, la, lb, _, lsidx, _, _ = self._live()
        sel = mask[lm]
        if level == "session":
            return {self.sids[i] for i in np.unique(lsidx[sel]).tolist()}
        out = set()
        for s, a, b in zip(lsidx[sel].tolist(), la[sel].tolist(), lb[sel].tolist()):
            sid = self.sids[s]
            for t in range(a, b):
                out.add((sid, t))
        return out

    def _affected_sessions(self, umask):
        lm, _, _, _, lsidx, _, _ = self._live()
        return sorted(set(lsidx[umask[lm]].tolist()))


# ----------------------------------------------------------------------------- A
class StoreA:
    """A: per-session message-hash dedup (full message JSON) + one zstd frame per session."""
    name = "A"

    def __init__(self, level=19):
        self.level = level
        self.frames: list = []
        self.sids: list = []
        self.tenants: list = []
        self.sid_index: dict = {}
        self._idx_blob = b""
        self.ingest_s = 0.0

    @classmethod
    def build(cls, sessions, **kw):
        s = cls(**kw)
        t0 = time.perf_counter()
        for sess in sessions:
            s.ingest(sess)
        s._idx_blob = zc(json.dumps([s.sids, s.tenants], ensure_ascii=False).encode(), s.level)
        s.ingest_s = time.perf_counter() - t0
        return s

    def ingest(self, sess):
        uniq: dict = {}
        msgs: list = []
        rows: list = []
        ts = []
        cache: dict = {}
        for req in sess["requests"]:
            row = []
            for m in req:
                i = cache.get(id(m))
                if i is None:
                    k = mjson(m)
                    i = uniq.get(k)
                    if i is None:
                        i = uniq[k] = len(msgs)
                        msgs.append(k)
                    cache[id(m)] = i
                row.append(i)
            rows.append(row)
            ts.append(request_ts(req))
        txt = '{"m":[' + ",".join(msgs) + '],"r":' + json.dumps(rows, separators=(",", ":")) + "}"
        self.sid_index[sess["sid"]] = len(self.sids)
        self.sids.append(sess["sid"])
        self.tenants.append(sess.get("tenant"))
        self.frames.append(zc(txt.encode("utf-8"), self.level))

    def nbytes(self):
        return {"session_frames": sum(len(f) for f in self.frames), "index": len(self._idx_blob)}

    def total_bytes(self):
        return sum(self.nbytes().values())

    def _frame(self, i):
        return json.loads(zd(self.frames[i]))

    def q1(self, sid, t, cache=None):
        f = self._frame(self.sid_index[sid])
        return [f["m"][i] for i in f["r"][t]]

    def _q2(self, pred, level):
        out = set()
        for i, sid in enumerate(self.sids):
            f = self._frame(i)
            hit = {j for j, m in enumerate(f["m"]) if pred(m)}
            if not hit:
                continue
            for t, row in enumerate(f["r"]):
                if any(j in hit for j in row):
                    if level == "session":
                        out.add(sid)
                        break
                    out.add((sid, t))
        return out

    def q2_substring(self, pat, level="session"):
        return self._q2(lambda m: isinstance(m.get("content"), str) and pat in m["content"], level)

    def q2_tool(self, name, level="session"):
        return self._q2(lambda m: m.get("tool_name") == name, level)

    def q3(self, by="tenant", width=3600.0, role=None, tool=None):
        per, rs, rts = [], [], []
        for i in range(len(self.sids)):
            f = self._frame(i)
            w = [0 if (role is not None and m.get("role") != role) or
                 (tool is not None and m.get("tool_name") != tool) else int(m.get("tokens") or 0)
                 for m in f["m"]]
            for row in f["r"]:
                per.append(sum(w[j] for j in row))
                rs.append(i)
                rts.append(float(f["m"][row[-1]].get("ts", math.nan)) if row else math.nan)
        return _group(np.array(per, dtype=np.int64), np.array(rs, dtype=np.int64),
                      np.array(rts, dtype=np.float64), by, width, self.sids, self.tenants)


# ----------------------------------------------------------------------------- C
class StoreC:
    """C: `zstd -<level> --long=27` equivalent over the full-history JSONL export."""
    name = "C"

    def __init__(self, level=19, window_log=27):
        self.level, self.window_log = level, window_log
        self.blob = b""
        self.line_of: dict = {}
        self.raw_bytes = 0
        self.ingest_s = 0.0

    @classmethod
    def build(cls, sessions, **kw):
        s = cls(**kw)
        t0 = time.perf_counter()
        params = zstd.ZstdCompressionParameters.from_level(s.level, window_log=s.window_log,
                                                           enable_ldm=True)
        cctx = zstd.ZstdCompressor(compression_params=params)
        cobj = cctx.compressobj()
        out = []
        ln = 0
        for sess in sessions:
            s.line_of[sess["sid"]] = ln
            for t, req in enumerate(sess["requests"]):
                b = (json.dumps({"sid": sess["sid"], "t": t, "messages": req}, ensure_ascii=False,
                                separators=(",", ":")) + "\n").encode("utf-8")
                s.raw_bytes += len(b)
                out.append(cobj.compress(b))
                ln += 1
        out.append(cobj.flush())
        s.blob = b"".join(out)
        s.ingest_s = time.perf_counter() - t0
        return s

    def nbytes(self):
        # line index (sid -> first line) is tiny; count it as json
        return {"stream": len(self.blob), "index": len(zc(json.dumps(self.line_of).encode(), 3))}

    def total_bytes(self):
        return sum(self.nbytes().values())

    def _reader(self):
        d = zstd.ZstdDecompressor(max_window_size=1 << max(self.window_log, 27))
        return d.stream_reader(self.blob, read_size=1 << 20)

    def q1(self, sid, t, cache=None):
        target = self.line_of[sid] + t
        r = self._reader()
        buf = b""
        seen = 0
        while True:
            chunk = r.read(1 << 20)
            if not chunk:
                break
            buf += chunk
            while True:
                j = buf.find(b"\n")
                if j < 0:
                    break
                if seen == target:
                    return json.loads(buf[:j])["messages"]
                buf = buf[j + 1:]
                seen += 1
        raise KeyError((sid, t))

    def full_scan(self):
        """Decompress + parse everything: the lower bound for any C query that is not Q1."""
        r = self._reader()
        n = 0
        rest = b""
        while True:
            chunk = r.read(1 << 22)
            if not chunk:
                break
            lines = (rest + chunk).split(b"\n")
            rest = lines.pop()
            for ln in lines:
                json.loads(ln)
                n += 1
        return n
