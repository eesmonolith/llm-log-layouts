"""Profiling, subset selection and staging.

pass 1  profile(name)            full scan of a workload -> stats + per-session index (sid, hash, sizes)
select  select(name, cap)        uniform subset by hash priority: sessions sorted by blake2b(sid), taken in
                                 that order while the API-view total stays <= cap (sessions whose own API view
                                 exceeds max_frac * cap are skipped and counted)
pass 2  stage(name, tag, sids)   writes processed/eab/<name>/<tag>/{sessions,messages,requests}.parquet
                                 (+ params.json with the query parameters chosen on that subset)

Staged tables are the *normalized* form: one row per distinct message occurrence of a session (ord = order
of first appearance) and one row per request with its list of ords. The API view is regenerated from them
byte-exactly (api_batches). Message identity inside a session: same dict object, else the k-th occurrence of
an identical canonical JSON inside a request maps to the k-th distinct message with that JSON.
"""
from __future__ import annotations

import collections
import json
import math
import os
import random
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .common import PROCESSED, h64, join_msg, mjson, split_msg
from . import loaders as L

MSG_SCHEMA = pa.schema([("sid", pa.string()), ("ord", pa.int32()), ("parent", pa.int32()),
                        ("role", pa.string()), ("content", pa.string()), ("tool_name", pa.string()),
                        ("tokens", pa.int64()), ("ts", pa.float64()), ("user", pa.string()),
                        ("extra", pa.string())])
REQ_SCHEMA = pa.schema([("sid", pa.string()), ("turn", pa.int32()), ("ts", pa.float64()),
                        ("tokens", pa.int64()), ("ords", pa.list_(pa.int32()))])
SES_SCHEMA = pa.schema([("sid", pa.string()), ("tenant", pa.string()), ("n_requests", pa.int32())])


def wdir(name, tag=None):
    p = os.path.join(PROCESSED, name) if tag is None else os.path.join(PROCESSED, name, tag)
    os.makedirs(p, exist_ok=True)
    return p


def assign(s):
    """-> msgs (by ord), mj (canonical json by ord), blen (utf8 bytes by ord), parent, req_ords, mutated"""
    by_obj, by_key = {}, collections.defaultdict(list)
    msgs, mj, blen, parent, req_ords = [], [], [], [], []
    mutated = 0
    prev = None
    for r in s["requests"]:
        cnt = collections.Counter()
        row = []
        for m in r:
            o = by_obj.get(id(m))
            if o is None:
                k = mjson(m)
                i = cnt[k]
                cnt[k] += 1
                lst = by_key[k]
                if i < len(lst):
                    o = lst[i]
                else:
                    o = len(msgs)
                    lst.append(o)
                    msgs.append(m)
                    mj.append(k)
                    blen.append(len(k.encode("utf-8")))
                    parent.append(row[-1] if row else -1)
                by_obj[id(m)] = o
            row.append(o)
        if prev is not None and row[:len(prev)] != prev:
            mutated += 1
        prev = row
        req_ords.append(row)
    return msgs, mj, blen, parent, req_ords, mutated


def api_bytes_of(blen, req_ords):
    return sum(2 + sum(blen[o] for o in r) + max(len(r) - 1, 0) for r in req_ords)


def _pcts(a):
    a = np.asarray(a, dtype=np.float64)
    if a.size == 0:
        return {}
    return {"mean": round(float(a.mean()), 2), "p50": float(np.percentile(a, 50)),
            "p90": float(np.percentile(a, 90)), "p99": float(np.percentile(a, 99)), "max": float(a.max())}


class Profiler:
    def __init__(self):
        self.n_req, self.n_msg, self.api, self.mv = [], [], [], []
        self.n_ctx = 0
        self.mutated = 0
        self.dropped = 0
        self.content_bytes = 0
        self.tok_distinct = 0
        self.tok_billed = 0
        self.tool_sess = collections.Counter()
        self.tool_msgs = collections.Counter()
        self.user_sess = collections.Counter()
        self.user_msgs = collections.Counter()
        self.tenants = set()
        self.roles = collections.Counter()
        self.ts_min, self.ts_max = math.inf, -math.inf
        self.index = []

    def add(self, s, keep_index=True):
        msgs, mj, blen, parent, req_ords, mutated = assign(s)
        api = api_bytes_of(blen, req_ords)
        mv = sum(blen) + len(blen)
        self.n_req.append(len(req_ords))
        self.n_msg.append(len(msgs))
        self.api.append(api)
        self.mv.append(mv)
        self.n_ctx += sum(len(r) for r in req_ords)
        self.mutated += mutated
        self.dropped += (s.get("meta") or {}).get("dropped_tail", 0)
        self.tenants.add(s.get("tenant"))
        tools, users = set(), set()
        tok = [m["tokens"] for m in msgs]
        for m in msgs:
            c = m.get("content")
            if c:
                self.content_bytes += len(c.encode("utf-8"))
            self.roles[m["role"]] += 1
            t = m.get("tool_name")
            if t is not None:
                tools.add(t)
                self.tool_msgs[t] += 1
            users.add(m["user"])
            self.user_msgs[m["user"]] += 1
            ts = m["ts"]
            if ts < self.ts_min:
                self.ts_min = ts
            if ts > self.ts_max:
                self.ts_max = ts
        self.tok_distinct += sum(tok)
        self.tok_billed += sum(sum(tok[o] for o in r) for r in req_ords)
        for t in tools:
            self.tool_sess[t] += 1
        for u in users:
            self.user_sess[u] += 1
        if keep_index:
            self.index.append((s["sid"], h64(s["sid"], "sample"), len(req_ords), api, mv))

    def summary(self):
        S = len(self.n_req)
        R = int(sum(self.n_req))
        M = int(sum(self.n_msg))
        return {
            "sessions": S, "requests": R, "messages": M, "context_occurrences": int(self.n_ctx),
            "api_view_bytes": int(sum(self.api)), "message_view_bytes": int(sum(self.mv)),
            "content_bytes": int(self.content_bytes),
            "api_over_msg": round(sum(self.api) / max(sum(self.mv), 1), 2),
            "nctx_over_msgs": round(self.n_ctx / max(M, 1), 2),
            "mutated_requests": int(self.mutated), "dropped_tail_msgs": int(self.dropped),
            "tokens_distinct": int(self.tok_distinct), "tokens_billed_context": int(self.tok_billed),
            "tenants": len(self.tenants), "users": len(self.user_sess), "tools": len(self.tool_sess),
            "roles": dict(self.roles),
            "ts_span_days": round((self.ts_max - self.ts_min) / 86400, 2) if S else 0,
            "req_per_session": _pcts(self.n_req), "msgs_per_session": _pcts(self.n_msg),
            "api_bytes_per_session": _pcts(self.api),
        }


def profile(name, limit=None, restricted_ok=True):
    t0 = time.time()
    P = Profiler()
    sids = set()
    for i, s in enumerate(L.load(name)):
        if s["sid"] in sids:  # duplicate ids in a source: make unique deterministically
            k = 1
            while f"{s['sid']}~{k}" in sids:
                k += 1
            s["sid"] = f"{s['sid']}~{k}"
        sids.add(s["sid"])
        P.add(s)
        if limit and i + 1 >= limit:
            break
    summ = P.summary()
    summ["profile_s"] = round(time.time() - t0, 1)
    d = wdir(name)
    idx = pa.table({"sid": [x[0] for x in P.index], "h": pa.array([x[1] for x in P.index], pa.uint64()),
                    "n_req": [x[2] for x in P.index], "api": [x[3] for x in P.index],
                    "mv": [x[4] for x in P.index]})
    pq.write_table(idx, os.path.join(d, "index.parquet"))
    with open(os.path.join(d, "profile.json"), "w") as fh:
        json.dump({"summary": summ, "tool_sessions_top": P.tool_sess.most_common(50)}, fh, indent=1)
    return summ


def select(name, cap_bytes, max_frac=0.1):
    idx = pq.read_table(os.path.join(wdir(name), "index.parquet")).to_pandas()
    idx = idx.sort_values("h", kind="stable")
    sel, tot, skipped, skipped_bytes = [], 0, 0, 0
    lim = max_frac * cap_bytes
    for sid, a in zip(idx["sid"].tolist(), idx["api"].tolist()):
        if a > lim:
            skipped += 1
            skipped_bytes += a
            continue
        if tot + a > cap_bytes:
            continue
        sel.append(sid)
        tot += a
    return set(sel), {"selected_sessions": len(sel), "selected_api_bytes": int(tot),
                      "skipped_over_max_frac": skipped,
                      "skipped_api_bytes": int(skipped_bytes), "max_frac": max_frac, "cap_bytes": int(cap_bytes),
                      "population_sessions": int(len(idx)), "population_api_bytes": int(idx["api"].sum())}


class _Writer:
    def __init__(self, path, schema, rows=50000):
        self.w = pq.ParquetWriter(path, schema, compression="zstd")
        self.schema, self.buf, self.rows = schema, collections.defaultdict(list), rows
        self.n = 0

    def add(self, **kv):
        for k, v in kv.items():
            self.buf[k].append(v)
        self.n += 1
        if self.n >= self.rows:
            self.flush()

    def flush(self):
        if self.n:
            self.w.write_table(pa.table({f.name: self.buf[f.name] for f in self.schema}, schema=self.schema))
            self.buf = collections.defaultdict(list)
            self.n = 0

    def close(self):
        self.flush()
        self.w.close()


def stage(name, tag, sids=None, verify=True, n_q1=50, seed=7):
    """Write the staged normalized tables of the sessions in `sids` (None = all)."""
    d = wdir(name, tag)
    wm = _Writer(os.path.join(d, "messages.parquet"), MSG_SCHEMA)
    wr = _Writer(os.path.join(d, "requests.parquet"), REQ_SCHEMA)
    ws = _Writer(os.path.join(d, "sessions.parquet"), SES_SCHEMA, 10000)
    P = Profiler()
    seen = set()
    reqs_all = []
    t0 = time.time()
    for s in L.load(name):
        sid = s["sid"]
        if sid in seen:
            k = 1
            while f"{sid}~{k}" in seen:
                k += 1
            sid = s["sid"] = f"{sid}~{k}"
        seen.add(sid)
        if sids is not None and sid not in sids:
            continue
        P.add(s, keep_index=False)
        msgs, mj, blen, parent, req_ords, _ = assign(s)
        for o, m in enumerate(msgs):
            role, content, tool, tok, ts, user, extra = split_msg(m)
            if verify:
                assert mjson(join_msg(role, content, tool, tok, ts, user, extra)) == mj[o], (name, "roundtrip")
            wm.add(sid=sid, ord=o, parent=parent[o], role=role, content=content, tool_name=tool, tokens=tok,
                   ts=ts, user=user, extra=extra)
        for t, r in enumerate(req_ords):
            last = msgs[r[-1]] if r else None
            wr.add(sid=sid, turn=t, ts=last["ts"] if last else float("nan"),
                   tokens=sum(msgs[o]["tokens"] for o in r), ords=r)
            reqs_all.append((sid, t))
        ws.add(sid=sid, tenant=s.get("tenant"), n_requests=len(req_ords))
    wm.close(); wr.close(); ws.close()
    summ = P.summary()
    summ["stage_s"] = round(time.time() - t0, 1)
    # ---- query parameters chosen on this subset
    rng = random.Random(seed)
    q1 = [list(reqs_all[rng.randrange(len(reqs_all))]) for _ in range(n_q1 + 5)] if reqs_all else []
    S = summ["sessions"]
    tools = sorted(P.tool_sess.items(), key=lambda kv: (abs(kv[1] - 0.2 * S), kv[0]))
    q2_tool = tools[0][0] if tools else None
    users = sorted(P.user_sess.items(), key=lambda kv: (-kv[1], kv[0]))
    q4_users = [u for u, _ in users[3:7]] if len(users) >= 7 else [u for u, _ in users[:4]]
    w = L.REGISTRY[name]
    params = {"q1_probes": q1, "q2_tool": q2_tool, "q2_tool_sessions": P.tool_sess.get(q2_tool, 0),
              "q2_pat": w.q2_pat, "q3_role": w.q3_role, "q4_users": q4_users,
              "q4_user_sessions": [P.user_sess[u] for u in q4_users],
              "q4_user_messages": [P.user_msgs[u] for u in q4_users]}
    with open(os.path.join(d, "params.json"), "w") as fh:
        json.dump(params, fh)
    with open(os.path.join(d, "subset_stats.json"), "w") as fh:
        json.dump(summ, fh, indent=1)
    return summ, params


# --------------------------------------------------------------------- readers
def _batches(path, cols=None, n=20000):
    pf = pq.ParquetFile(path)
    for b in pf.iter_batches(batch_size=n, columns=cols):
        yield b


def iter_stage(d):
    """staged tables -> contract sessions (one at a time, in staging order)."""
    ses = pq.read_table(os.path.join(d, "sessions.parquet")).to_pylist()
    mit = (r for b in _batches(os.path.join(d, "messages.parquet")) for r in b.to_pylist())
    rit = (r for b in _batches(os.path.join(d, "requests.parquet")) for r in b.to_pylist())
    mnext = next(mit, None)
    rnext = next(rit, None)
    for se in ses:
        sid = se["sid"]
        msgs = []
        while mnext is not None and mnext["sid"] == sid:
            r = mnext
            msgs.append(join_msg(r["role"], r["content"], r["tool_name"], r["tokens"], r["ts"], r["user"],
                                 r["extra"]))
            mnext = next(mit, None)
        reqs = []
        while rnext is not None and rnext["sid"] == sid:
            reqs.append([msgs[o] for o in rnext["ords"]])
            rnext = next(rit, None)
        yield {"sid": sid, "tenant": se["tenant"], "requests": reqs}


def api_batches(d, n=2000, max_bytes=32 << 20):
    """API-view rows regenerated from the staged tables: dict of columns per batch (<= n rows and about
    max_bytes of body text). body = canonical_request_bytes(request) as str."""
    nbytes = 0
    ses = pq.read_table(os.path.join(d, "sessions.parquet"), columns=["sid", "tenant"]).to_pylist()
    tenant = {s["sid"]: s["tenant"] for s in ses}
    mit = (r for b in _batches(os.path.join(d, "messages.parquet")) for r in b.to_pylist())
    mnext = next(mit, None)
    cur_sid, mj = None, []
    out = collections.defaultdict(list)
    for b in _batches(os.path.join(d, "requests.parquet"), n=5000):
        for r in b.to_pylist():
            sid = r["sid"]
            if sid != cur_sid:
                cur_sid, mj = sid, []
                while mnext is not None and mnext["sid"] == sid:
                    x = mnext
                    mj.append(mjson(join_msg(x["role"], x["content"], x["tool_name"], x["tokens"], x["ts"],
                                             x["user"], x["extra"])))
                    mnext = next(mit, None)
            out["sid"].append(sid)
            out["turn"].append(r["turn"])
            out["ts"].append(r["ts"])
            out["tokens"].append(r["tokens"])
            out["tenant"].append(tenant[sid])
            body = "[" + ",".join(mj[o] for o in r["ords"]) + "]"
            out["body"].append(body)
            nbytes += len(body)
            if len(out["sid"]) >= n or nbytes >= max_bytes:
                yield out
                out = collections.defaultdict(list)
                nbytes = 0
    if out:
        yield out


def load_params(d):
    with open(os.path.join(d, "params.json")) as fh:
        return json.load(fh)


API_SCHEMA = pa.schema([("sid", pa.string()), ("turn", pa.int32()), ("tenant", pa.string()),
                        ("ts", pa.float64()), ("tokens", pa.int64()), ("body", pa.large_string())])


def materialize_api(d, max_bytes=64 << 20):
    """stage/api.parquet: the API view (intermediate, unsorted; ingest source for every API layout)."""
    p = os.path.join(d, "api.parquet")
    if os.path.exists(p):
        return p
    t0 = time.time()
    w = pq.ParquetWriter(p + ".tmp", API_SCHEMA, compression="zstd")
    n = raw = 0
    for b in api_batches(d, n=100000, max_bytes=max_bytes):
        w.write_table(pa.table({f.name: b[f.name] for f in API_SCHEMA}, schema=API_SCHEMA))
        n += len(b["sid"])
        raw += sum(len(x.encode("utf-8")) for x in b["body"])
    w.close()
    os.replace(p + ".tmp", p)
    with open(os.path.join(d, "api_meta.json"), "w") as fh:
        json.dump({"rows": n, "body_bytes": raw, "materialize_s": round(time.time() - t0, 1)}, fh)
    return p
