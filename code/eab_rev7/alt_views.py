"""rev7 item 2: alternative normalized views of a staged window, and their stored bytes in the harness layouts.
Views (all lossless w.r.t. the request bodies; row order = order of creation in the log, bulk = session-grouped, real = real arrival):
  req     request view (reference, api.parquet bodies)           table api(sid, turn, tenant, ts, tokens, body)
  sess    session-keyed message view (the rev3-rev6 "message view")  smsg(sid, ord, role, content, tool_name, tokens, ts, user, extra), sreq(sid, turn, ts, tokens, ords[])
  thread  per-thread message view: request t is assigned to the earlier request k of the same session it extends (L_k is a prefix of L_t, or a prefix up to the echo
          of its last message), choosing the longest, latest such k; otherwise it starts a new thread (parent -1). Only the messages after the shared prefix are stored.
          tmsg(sid, turn, pos, role, content, tool_name, tokens, ts, user, extra), treq(sid, turn, ts, tokens, parent, lcp, n)
  glob    session message view whose message bodies are content-addressed across the whole window (key = 64-bit blake2b of role|tool_name|content|extra):
          gmsg(h, role, content, tool_name, tokens, extra) stored once per distinct body, smap(sid, ord, h, ts, user), sreq as in sess
Layouts: zstd stream (3 windows), Parquet 16 MiB time partitions, ClickHouse session key (pre-merge/merged/final) and time key (seq). Same partition/batch definitions as eab_arrival.layouts.
"""
from __future__ import annotations
import hashlib, json, os, shutil, time
import numpy as np, pyarrow as pa, pyarrow.compute as pc
from eab_arrival import layouts as LY

MIB = 1 << 20


class T:
    def __init__(self, name, tbl, arr, key):
        self.name, self.tbl, self.arr, self.key = name, tbl, np.asarray(arr, dtype=np.int64), key   # arr = arrival position (index into perm) at which the row is created; rows sorted by arr


def _take(tbl, idx): return tbl.take(pa.array(np.asarray(idx, dtype=np.int64)))


def build_req(ws, perm):
    return [T("api", _take(ws.api, perm), np.arange(len(perm)), ["sid", "turn"])]


def build_sess(ws, perm):
    mo, newc = ws.message_order(perm)
    arr = np.repeat(np.arange(len(perm)), newc)
    sm = _take(ws.msg, mo).drop(["parent"])
    sr = _take(ws.req, perm)
    return [T("smsg", sm, arr, ["sid", "ord"]), T("sreq", sr, np.arange(len(perm)), ["sid", "turn"])]


def thread_assign(ws):
    """-> parent_req_row (-1 = new thread), lcp (messages shared with the parent), per request row (staged order)"""
    R = len(ws.ords)
    parent = np.full(R, -1, dtype=np.int64); lcp = np.zeros(R, dtype=np.int64)
    for s in range(len(ws.sids)):
        a, b = int(ws.off[s]), int(ws.off[s + 1])
        for r in range(a, b):
            Lr = ws.ords[r]; best = (-1, -1)
            for k in range(r - 1, a - 1, -1):
                Lk = ws.ords[k]; nk = len(Lk)
                if nk > len(Lr): continue
                if Lr[:nk] == Lk: l = nk
                elif nk >= 2 and Lr[:nk - 1] == Lk[:nk - 1]: l = nk - 1
                else: continue
                if l > best[0]: best = (l, k)
                if l == len(Lk) and k == r - 1: break
            if best[1] >= 0: parent[r] = best[1]; lcp[r] = best[0]
    return parent, lcp


def build_thread(ws, perm, pl=None):
    parent, lcp = pl if pl is not None else thread_assign(ws)
    rows, turns, poss, arr = [], [], [], []
    for i, r in enumerate(perm.tolist()):
        s = int(ws.req_sess[r]); base = int(ws.moff[s]); L = ws.ords[r]; l = int(lcp[r])
        for p in range(l, len(L)):
            rows.append(base + L[p]); turns.append(int(ws.req_turn[r])); poss.append(p); arr.append(i)
    tm = _take(ws.msg, rows).drop(["ord", "parent"])
    tm = tm.add_column(1, "turn", pa.array(turns, pa.int32())).add_column(2, "pos", pa.array(poss, pa.int32()))
    tm = tm.select(["sid", "turn", "pos", "role", "content", "tool_name", "tokens", "ts", "user", "extra"])
    rq = _take(ws.req, perm).drop(["ords"])
    pt = np.where(parent[perm] >= 0, ws.req_turn[np.maximum(parent[perm], 0)], -1)
    rq = rq.append_column("parent", pa.array(pt, pa.int32())).append_column("lcp", pa.array(lcp[perm], pa.int32()))
    rq = rq.append_column("n", pa.array([len(ws.ords[r]) for r in perm.tolist()], pa.int32()))
    return [T("tmsg", tm, arr, ["sid", "turn", "pos"]), T("treq", rq, np.arange(len(perm)), ["sid", "turn"])]


def build_glob(ws, perm, hcache={}):
    mo, newc = ws.message_order(perm)
    arr = np.repeat(np.arange(len(perm)), newc)
    role = ws.msg.column("role").to_pylist(); cont = ws.msg.column("content").to_pylist(); tool = ws.msg.column("tool_name").to_pylist(); ext = ws.msg.column("extra").to_pylist()
    key = (ws.w, ws.tag)
    if key not in hcache:
        hcache.clear()
        hcache[key] = np.array([int.from_bytes(hashlib.blake2b(f"{role[i]}\x00{tool[i]}\x00{cont[i]}\x00{ext[i]}".encode("utf-8", "surrogatepass"), digest_size=8).digest(), "little") >> 1
                                for i in range(ws.msg.num_rows)], dtype=np.int64)
    H = hcache[key]
    seen, first_rows, first_arr = set(), [], []
    for j, m in enumerate(mo.tolist()):
        h = int(H[m])
        if h not in seen: seen.add(h); first_rows.append(m); first_arr.append(int(arr[j]))
    gm = _take(ws.msg, first_rows).select(["role", "content", "tool_name", "tokens", "extra"]).add_column(0, "h", pa.array(H[first_rows], pa.int64()))
    sm = _take(ws.msg, mo)
    smap = pa.table({"sid": sm.column("sid"), "ord": sm.column("ord"), "h": pa.array(H[mo], pa.int64()), "ts": sm.column("ts"), "user": sm.column("user")})
    return [T("gmsg", gm, first_arr, ["h"]), T("smap", smap, arr, ["sid", "ord"]), T("sreq", _take(ws.req, perm), np.arange(len(perm)), ["sid", "turn"])]


BUILD = {"req": build_req, "sess": build_sess, "thread": build_thread, "glob": build_glob}


def slices(t, parts):
    """row index ranges of t for each arrival partition [a, b)"""
    cuts = [p[0] for p in parts] + [parts[-1][1]]
    ix = np.searchsorted(t.arr, np.array(cuts), side="left")
    return [(int(ix[i]), int(ix[i + 1])) for i in range(len(parts))]


# ------------------------------------------------------------------ zstd stream
def zstd_bytes(tabs, parts, cfgs=("z3_default", "z3_long27", "z3_long31")):
    out = {c: {} for c in cfgs}; raw = {}
    for t in tabs:
        zs = {c: LY._ZS(c) for c in cfgs}
        names = t.tbl.column_names
        for (i0, i1) in slices(t, parts):
            if i1 <= i0: continue
            sub = t.tbl.slice(i0, i1 - i0).to_pydict()
            buf = "".join(json.dumps(dict(zip(names, vals)), ensure_ascii=False, separators=(",", ":")) + "\n" for vals in zip(*[sub[n] for n in names])).encode("utf-8", "surrogatepass")
            for z in zs.values(): z.add(buf); z.flush_block()
        for c in cfgs: out[c][t.name] = zs[c].close()
        raw[t.name] = next(iter(zs.values())).raw
    return {c: (sum(v.values()), v) for c, v in out.items()}, raw


# ------------------------------------------------------------------ Parquet
def parquet_bytes(tabs, parts, tag, F=None):
    d = os.path.join(LY.SCRATCH, tag); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    con = LY._duck(); sz = {t.name: 0 for t in tabs}
    for t in tabs:
        for j, (i0, i1) in enumerate(slices(t, parts)):
            if i1 <= i0: continue
            p = os.path.join(d, f"{t.name}_{j}.parquet"); con.register("x", t.tbl.slice(i0, i1 - i0))
            con.execute(f"COPY x TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')")
            con.unregister("x"); sz[t.name] += os.path.getsize(p); os.remove(p)
    con.close(); shutil.rmtree(d, ignore_errors=True)
    return sum(sz.values()), sz


# ------------------------------------------------------------------ ClickHouse
def _cht(f):
    t = f.type
    if pa.types.is_string(t) or pa.types.is_large_string(t): b = "String"
    elif pa.types.is_int32(t): b = "Int32"
    elif pa.types.is_int64(t): b = "Int64"
    elif pa.types.is_float64(t): b = "Float64"
    elif pa.types.is_list(t): return "Array(Int32)"
    else: raise ValueError(t)
    return f"Nullable({b})" if (f.nullable and b == "String" and f.name in ("content", "tool_name", "extra", "tenant")) else b


def ch_bytes(tabs, batches, key, prefix="alt"):
    c = LY.ch_client(); c.command(f"create database if not exists {LY.DB}")
    Z = "CODEC(ZSTD(3))"; names = []
    for t in tabs:
        n = f"{prefix}_{t.name}"; names.append(n); c.command(f"drop table if exists {LY.DB}.{n} sync")
        cols = ", ".join(f"{f.name if f.name != 'user' else 'usr'} " + ("LowCardinality(String)" if f.name == "role" else _cht(f)) + f" {Z}" for f in t.tbl.schema)
        if key == "timekey": cols += f", seq UInt64 {Z}"
        order = "(" + ", ".join(k if k != "user" else "usr" for k in t.key) + ")" if key == "sidkey" else "(seq)"
        c.command(f"create table {LY.DB}.{n} ({cols}) engine = MergeTree order by {order} SETTINGS {LY.CH_SET}")
        c.command(f"system stop merges {LY.DB}.{n}")
    # batches are slices of arrival positions; tables are inserted at the batch in which their rows are created
    sl = {t.name: slices(t, batches) for t in tabs}
    t0 = time.perf_counter()
    for j in range(len(batches)):
        for t in tabs:
            i0, i1 = sl[t.name][j]
            if i1 <= i0: continue
            x = t.tbl.slice(i0, i1 - i0)
            if "user" in x.column_names: x = x.rename_columns(["usr" if k == "user" else k for k in x.column_names])
            if key == "timekey": x = x.append_column("seq", pa.array(np.arange(i0, i1, dtype=np.uint64)))
            c.insert_arrow(f"{LY.DB}.{prefix}_{t.name}", x)
    ingest = time.perf_counter() - t0
    out = {"premerge": LY.ch_state(c, names)}
    for n in names: c.command(f"system start merges {LY.DB}.{n}")
    LY.ch_settle(c, names); out["merged"] = LY.ch_state(c, names)
    for n in names: c.command(f"optimize table {LY.DB}.{n} final")
    out["final"] = LY.ch_state(c, names)
    per = {}
    for n in names:
        per[n] = int(c.query(f"select sum(bytes_on_disk) from system.parts where active and database='{LY.DB}' and table='{n}'").result_rows[0][0] or 0)
    for n in names: c.command(f"drop table if exists {LY.DB}.{n} sync")
    c.close()
    return out, per, ingest
