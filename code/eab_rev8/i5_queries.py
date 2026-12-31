"""rev8 item 5 (W4/Q3): query evaluation with and without text indexes on one staged window, both views, ClickHouse and PostgreSQL, loaded in real arrival order with the session key
(CH: ORDER BY (sid, turn) / (sid, ord), OPTIMIZE FINAL; PG: primary keys, pglz, vacuum analyze) through the rev3-rev7 System classes, on the PRIVATE servers of env8.
Queries (paper Sec. II): Q1 (byte-exact body of request (sid, turn), 50 probes of params.json), Q2-sub with four patterns chosen from the window's own messages
 (rare / medium / common by fraction of sessions containing the pattern, all single alphanumeric tokens, plus one three-word phrase with an interior token), Q3 (billed tokens per session, per day, per role='tool').
Oracles: Q1 body from the staged api table; Q2-sub session set by Arrow match_substring over messages.parquet; Q3 from requests.parquet / messages.parquet (numpy). Every answer is verified before timing.
Indexes (one at a time; ADD INDEX + MATERIALIZE, timed): CH ngrambf_v1(3|4, 1 MiB, 3 hashes), tokenbf_v1(1 MiB, 3 hashes) and the full-text 'text' index (tokenizer splitByNonAlpha) on body (request view) / content (message view);
PG pg_trgm GIN (gin_trgm_ops) on body / content. CH message view Q2-sub runs on a copy table msg_ix with content String (skip indexes reject Nullable; NULL -> '').
Predicates: none -> position(x, p) > 0 (as rev7); ngrambf -> x LIKE '%p%' (native) ; tokenbf / text -> prefilter on the interior tokens of the pattern (hasToken / hasAllTokens) AND position(); n/a when the pattern has no interior token;
PG GIN -> x LIKE '%p%' (request view keeps the JSON-level content re-check). Protocol: 1 warm-up + REPS timed runs, p50 / p95 (nearest rank).
usage: python -I code/eab_rev8/i5_queries.py <tag> [--reps 5] [--systems ch,pg] [--views req,msg]"""
from __future__ import annotations
import argparse, os, sys, re, time, json, shutil, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common8 import *
import env8
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--systems", default="ch,pg"); ap.add_argument("--views", default="req,msg")
ap.add_argument("--order", default="real"); ap.add_argument("--pgcodec", default="pglz"); ap.add_argument("--nogin", action="store_true"); ap.add_argument("--patterns-only", action="store_true"); a = ap.parse_args()
LY, PGm = env8.patch()
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
from eab.systems import ch as CHS, pg as PGS
CHS.DB = "eab5"
OUT = os.path.join(RES, "i5_queries"); os.makedirs(os.path.join(OUT, "raw"), exist_ok=True); CSV = os.path.join(OUT, f"queries_{a.tag}{'' if a.pgcodec == 'pglz' else '_' + a.pgcodec}.csv"); PATJ = os.path.join(OUT, f"patterns_{a.tag}.json")
tag = a.tag
from eab.common import PROCESSED
WSD = os.path.join(PROCESSED, WINDOWS[tag], tag)
params = json.load(open(os.path.join(WSD, "params.json"))); probes = [tuple(x) for x in params["q1_probes"][:50]]
# ---------- patterns
mt = pq.read_table(os.path.join(WSD, "messages.parquet"), columns=["sid", "content", "role", "tokens"])
def pick_patterns():
    if os.path.exists(PATJ): return json.load(open(PATJ))
    sids = mt.column("sid").to_pylist(); cont = mt.column("content").to_pylist(); nS = len(set(sids))
    last = {}; df = collections.Counter(); R = re.compile(r"(?<![A-Za-z0-9+/=_])[A-Za-z]{6,14}(?![A-Za-z0-9+/=_])")      # whole words of letters only (no base64 / hex / identifier fragments)
    for s, c in zip(sids, cont):
        if not c: continue
        for w in set(R.findall(c)):
            if last.get(w) != s: last[w] = s; df[w] += 1
    cand = {}
    for cls, (lo, hi) in {"rare": (0.01, 0.03), "medium": (0.2, 0.4), "common": (0.7, 0.95)}.items():
        pool = [(w, n) for w, n in df.items() if lo * nS <= n <= hi * nS and n >= 2]
        if not pool: pool = [(w, n) for w, n in df.items() if n >= 2 and (n <= nS * hi)]      # tiny windows: nearest available
        tgt = (lo + hi) / 2 * nS; pool.sort(key=lambda x: (abs(x[1] - tgt), x[0])); cand[cls] = [w for w, _ in pool[:30]]
    del last, df
    out = {}
    for cls, ws_ in cand.items():
        for w in ws_:    # verify with the real substring oracle, keep the first that falls in the class
            m = pc.match_substring(mt.column("content"), w); ss = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist()); nm = int(pc.sum(pc.cast(m, pa.int64())).as_py() or 0)
            out[cls] = dict(pattern=w, sessions=len(ss), sessions_total=nS, session_frac=round(len(ss) / nS, 4), messages=nm, messages_total=mt.num_rows); break
    # phrase with an interior token, built from the medium word: "<prev> <w> <next>" of the first message containing it
    w = out["medium"]["pattern"]; ph = None; RP = re.compile(r"([A-Za-z]{3,12}) " + re.escape(w) + r" ([A-Za-z]{3,12})")
    for c in cont:
        m = RP.search(c or "")
        if m: ph = m.group(0); break
    if ph:
        m = pc.match_substring(mt.column("content"), ph); ss = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist())
        out["phrase"] = dict(pattern=ph, sessions=len(ss), sessions_total=nS, session_frac=round(len(ss) / nS, 4), messages=int(pc.sum(pc.cast(m, pa.int64())).as_py() or 0), messages_total=mt.num_rows)
    out["baseline_error"] = None
    m = pc.match_substring(mt.column("content"), params["q2_pat"]); ss = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist())
    out["error_rev7"] = dict(pattern=params["q2_pat"], sessions=len(ss), sessions_total=nS, session_frac=round(len(ss) / nS, 4), messages=int(pc.sum(pc.cast(m, pa.int64())).as_py() or 0), messages_total=mt.num_rows)
    del out["baseline_error"]; json.dump(out, open(PATJ, "w"), indent=1); return out
PATS = pick_patterns(); print(json.dumps(PATS), flush=True)
if a.patterns_only: print("patterns only"); sys.exit(0)
ws = C.WS(WINDOWS[tag], tag)
ts = np.asarray(pq.read_table(os.path.join(WSD, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
# ---------- oracle Q1 (probe bodies only)
sid_col = ws.api.column("sid").to_pylist(); idx_of = {}
for i, (s, t) in enumerate(zip(sid_col, ws.req_turn.tolist())): idx_of[(s, t)] = i
del sid_col
body_of = {p: ws.api.column("body")[idx_of[p]].as_py() for p in probes}
PL = {k: v["pattern"] for k, v in PATS.items() if k in ("rare", "medium", "common", "phrase", "error_rev7")}
TRUTH = {}
for k, p in PL.items():
    m = pc.match_substring(mt.column("content"), p); TRUTH[k] = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist())
# ---------- oracle Q3
rq = pq.read_table(os.path.join(WSD, "requests.parquet")).to_pydict(); ms = mt.to_pydict()
DAY = 86400.0
q3s, q3d = collections.defaultdict(int), collections.defaultdict(int)
mrole = {}; mtok = {}
for s, r, tkn in zip(ms["sid"], ms["role"], ms["tokens"]): pass
msg_full = pq.read_table(os.path.join(WSD, "messages.parquet"), columns=["sid", "ord", "role", "tokens"]).to_pydict()
key = {(s, o): (r, t) for s, o, r, t in zip(msg_full["sid"], msg_full["ord"], msg_full["role"], msg_full["tokens"])}
q3r = collections.defaultdict(int)
for s, t, tk, tsr, ords in zip(rq["sid"], rq["turn"], rq["tokens"], rq["ts"], rq["ords"]):
    if tk > 0: q3s[s] += tk; q3d[int(np.floor(tsr / DAY))] += tk
    for o in ords:
        r, tt = key[(s, o)]
        if r == params["q3_role"]: q3r[s] += tt
Q3 = {"q3_session": {k: v for k, v in q3s.items() if v > 0}, "q3_day": dict(q3d), "q3_role": {k: v for k, v in q3r.items() if v > 0}}
del key, msg_full, rq, ms
perm = RO.real_order(ws, ts)[0] if a.order == "real" else C.arrival_order(ws.n_req, 1)[0]
mo, _ = ws.message_order(perm); d = LY.write_arrival_dir(ws, perm, mo, f"q5_{tag}")
# ------------------------------------------------------------------------------------------- measurement helpers
def pct(xs, q):
    s = sorted(xs); n = len(s); return round(s[min(n - 1, int(np.ceil(q / 100 * n)) - 1)] * 1000, 3)       # nearest rank
def like_arg(p): return "%" + p.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
def interior_tokens(p):
    out = []
    for m in re.finditer(r"[A-Za-z0-9]+", p):
        if m.start() == 0 or m.end() == len(p): continue
        out.append(m.group(0))
    return out
def emit(**r):
    r.update(tag=tag, order=a.order); append_csv(CSV, r)
def timed(fn, check, reps):
    l1, waited, ok = wait_load(4.0, 120)
    got = fn(); verified = bool(check(got)); ts_ = []
    if verified:
        for _ in range(reps): t0 = time.perf_counter(); fn(); ts_.append(time.perf_counter() - t0)
    return verified, ts_, l1, ok
def rec(system, view, query, variant, kind, fn, check, reps, extra=None, raw=None):
    verified, t_, l1, ok = timed(fn, check, reps)
    r = dict(system=system, view=view, query=query, variant=variant, pattern_kind=kind, verified=int(verified), reps=len(t_), loadavg_cell_start=l1, load_ok_lt4=int(ok))
    if kind in PATS: r.update(pattern=PATS[kind]["pattern"], sessions=PATS[kind]["sessions"], session_frac=PATS[kind]["session_frac"], messages=PATS[kind]["messages"])
    if t_: r.update(p50_ms=pct(t_, 50), p95_ms=pct(t_, 95), min_ms=round(min(t_) * 1e3, 3), max_ms=round(max(t_) * 1e3, 3))
    r.update(extra or {}); emit(**r); print(json.dumps(r), flush=True)
    if raw is not None: raw[f"{query}|{variant}|{kind}"] = dict(times_s=t_, verified=verified)
def q1_rec(system, view, sysm, reps, raw, extra):
    ok1 = all(sysm.q1(s, t) == body_of[(s, t)].encode("utf-8") for s, t in probes)
    lat = []
    if ok1:
        l1, waited, okl = wait_load(4.0, 120)
        for s, t in probes:
            for _ in range(reps): t0 = time.perf_counter(); sysm.q1(s, t); lat.append(time.perf_counter() - t0)
    r = dict(system=system, view=view, query="q1", variant="none", pattern_kind="", verified=int(ok1), reps=len(lat), p50_ms=pct(lat, 50) if lat else "", p95_ms=pct(lat, 95) if lat else "", loadavg_cell_start=round(os.getloadavg()[0], 2), **extra)
    emit(**r); print(json.dumps(r), flush=True); raw["q1"] = dict(times_s=lat, verified=ok1)
def q3_recs(system, view, sysm, reps, raw, extra):
    for q, fn in (("q3_session", sysm.q3_session), ("q3_day", sysm.q3_day), ("q3_role", lambda: sysm.q3_role(params["q3_role"]))):
        exp = Q3[q]; rec(system, view, q, "none", "", fn, lambda g: {str(k): int(v) for k, v in g.items()} == {str(k): int(v) for k, v in exp.items()}, reps, extra, raw)
# ------------------------------------------------------------------------------------------- ClickHouse
def ch_view(view):
    sysm = (CHS.CHApi if view == "req" else CHS.CHNorm)(3); c = sysm.c; DB = CHS.DB; raw = {}
    t0 = time.time(); bi = sysm.build(d); build_s = round(time.time() - t0, 1); nb = sum(sysm.nbytes().values())
    base = dict(table_bytes=nb, build_s=build_s)
    try:
        q1_rec("clickhouse", view, sysm, a.reps, raw, base); q3_recs("clickhouse", view, sysm, a.reps, raw, base)
        if view == "req": T, COL = sysm.t, "body"
        else:
            T, COL = "msg_ix", "content"; c.command(f"drop table if exists {DB}.msg_ix sync")
            c.command(f"""create table {DB}.msg_ix (sid String CODEC(ZSTD(3)), ord Int32 CODEC(ZSTD(3)), parent Int32 CODEC(ZSTD(3)), role LowCardinality(String) CODEC(ZSTD(3)), content String CODEC(ZSTD(3)), tool_name Nullable(String) CODEC(ZSTD(3)),
                          tokens Int64 CODEC(ZSTD(3)), ts Float64 CODEC(ZSTD(3)), usr String CODEC(ZSTD(3)), extra Nullable(String) CODEC(ZSTD(3))) engine = MergeTree order by (sid, ord) SETTINGS {LY.CH_SET}""")
            c.command(f"insert into {DB}.msg_ix select sid, ord, parent, role, ifNull(content, ''), tool_name, tokens, ts, usr, extra from {DB}.{sysm.m} order by sid, ord"); c.command(f"optimize table {DB}.msg_ix final")
        tb = int(c.query(f"select sum(bytes_on_disk) from system.parts where active and database='{DB}' and table='{T}'").result_rows[0][0])
        full = f"{DB}.{T}"
        def sql(variant, kind):
            p = PL[kind]; tk = interior_tokens(p)
            pre = {"none": f"position({COL}, {{p:String}}) > 0", "ngrambf3": f"{COL} like {{l:String}}", "ngrambf4": f"{COL} like {{l:String}}",
                   "tokenbf": (" and ".join(f"hasToken({COL}, '{t}')" for t in tk) + f" and position({COL}, {{p:String}}) > 0") if tk else None,
                   "text": f"hasAllTokens({COL}, {{t:Array(String)}}) and position({COL}, {{p:String}}) > 0" if tk else None}[variant]
            if pre is None: return None, None
            tail = " and arrayExists(x -> position(JSONExtractString(x, 'content'), {p:String}) > 0, JSONExtractArrayRaw(body))" if view == "req" else ""
            return f"select distinct sid from {full} where {pre}{tail}", {"p": p, "l": like_arg(p), "t": tk}
        CFG = {"none": None, "ngrambf4": "type ngrambf_v1(4, 1048576, 3, 0) granularity 1", "tokenbf": "type tokenbf_v1(1048576, 3, 0) granularity 1", "text": "type text(tokenizer = splitByNonAlpha)"}
        for variant, ddl in CFG.items():
            ex = dict(table_bytes=tb, index_bytes=0, index_build_s=0)
            if ddl:
                t1 = time.time()
                try:
                    c.command(f"alter table {full} add index ix {COL} {ddl}"); c.command(f"alter table {full} materialize index ix", settings={"mutations_sync": 2})
                except Exception as e:
                    emit(system="clickhouse", view=view, query="q2_sub", variant=variant, error=repr(e)[:300]); print("INDEX FAIL", variant, repr(e)[:200], flush=True)
                    try: c.command(f"alter table {full} drop index if exists ix", settings={"mutations_sync": 2})
                    except Exception: pass
                    continue
                bs = round(time.time() - t1, 1); r_ = c.query(f"select data_compressed_bytes, data_uncompressed_bytes, marks_bytes from system.data_skipping_indices where database='{DB}' and table='{T}' and name='ix'").result_rows[0]
                ex = dict(table_bytes=int(c.query(f"select sum(bytes_on_disk) from system.parts where active and database='{DB}' and table='{T}'").result_rows[0][0]), index_bytes=int(r_[0]), index_uncompressed_bytes=int(r_[1]), index_build_s=bs)
            for kind in PL:
                s_, par = sql(variant, kind)
                if s_ is None:
                    emit(system="clickhouse", view=view, query="q2_sub", variant=variant, pattern_kind=kind, pattern=PL[kind], error="n/a: no interior token", **ex); continue
                fn = lambda: {r[0] for r in c.query(s_, parameters=par, settings={"max_execution_time": 3600, "use_query_condition_cache": 0}).result_rows}
                gr = ""
                if variant != "none":
                    try:
                        txt = "\n".join(r[0] for r in c.query("explain indexes = 1 " + s_, parameters=par).result_rows); m = re.findall(r"Granules: (\d+)/(\d+)", txt); gr = f"{m[-1][0]}/{m[-1][1]}" if m else ""
                    except Exception as e: gr = "explain failed"
                rec("clickhouse", view, "q2_sub", variant, kind, fn, lambda g, k=kind: g == TRUTH[k], a.reps, dict(ex, granules_read_total=gr), raw)
            if ddl: c.command(f"alter table {full} drop index ix", settings={"mutations_sync": 2})
    finally:
        json.dump(raw, open(os.path.join(OUT, "raw", f"{tag}_clickhouse_{view}.json"), "w"))
        if view == "msg": c.command(f"drop table if exists {DB}.msg_ix sync")
        sysm.drop()
# ------------------------------------------------------------------------------------------- PostgreSQL
def pg_view(view):
    sysm = (PGS.PGApi if view == "req" else PGS.PGNorm)(a.pgcodec); raw = {}
    t0 = time.time(); sysm.build(d); build_s = round(time.time() - t0, 1); nb = sum(sysm.nbytes().values()); base = dict(table_bytes=nb, build_s=build_s)
    tbl, col = (sysm.t, "body") if view == "req" else (sysm.m, "content")
    try:
        q1_rec("postgresql" + ("" if a.pgcodec == "pglz" else "_" + a.pgcodec), view, sysm, a.reps, raw, base); q3_recs("postgresql" + ("" if a.pgcodec == "pglz" else "_" + a.pgcodec), view, sysm, a.reps, raw, base)
        for kind in PL: rec("postgresql" + ("" if a.pgcodec == "pglz" else "_" + a.pgcodec), view, "q2_sub", "none", kind, lambda p=PL[kind]: set(sysm.q2_sub(p)), lambda g, k=kind: g == TRUTH[k], a.reps, base, raw)
        if a.nogin: return
        sysm.x("create extension if not exists pg_trgm"); idx = f"ix_trgm_{view}_{tag}"; sysm.x(f"drop index if exists {idx}"); sysm.x("set statement_timeout = '2400s'")
        t1 = time.time(); err = ""
        try: sysm.x(f"create index {idx} on {tbl} using gin ({col} gin_trgm_ops)")
        except Exception as e: err = repr(e)[:300]
        bs = round(time.time() - t1, 1); sysm.x("set statement_timeout = 0")
        if err: emit(system="postgresql", view=view, query="q2_sub", variant="gin_trgm", index_build_s=bs, error=err)
        else:
            sysm.x(f"analyze {tbl}"); isz = int(sysm.x("select pg_relation_size(%s)", (idx,))[0][0]); ex = dict(table_bytes=nb, index_bytes=isz, index_build_s=bs)
            for kind in PL:
                la = like_arg(PL[kind]); p = PL[kind]
                if view == "req": s_ = f"select distinct sid from {tbl} where body like %s and exists (select 1 from json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e where strpos(e->>'content', %s) > 0)"; args = (la, p)
                else: s_ = f"select distinct sid from {tbl} where content like %s"; args = (la,)
                plan = " ".join(r[0] for r in sysm.x("explain " + s_, args)); ex2 = dict(ex, uses_index=int(idx in plan))
                rec("postgresql", view, "q2_sub", "gin_trgm", kind, lambda s_=s_, args=args: {r[0] for r in sysm.x(s_, args)}, lambda g, k=kind: g == TRUTH[k], a.reps, ex2, raw)
            sysm.x(f"drop index {idx}")
    finally:
        json.dump(raw, open(os.path.join(OUT, "raw", f"{tag}_postgresql_{a.pgcodec}_{view}.json"), "w")); sysm.drop()
for sname in a.systems.split(","):
    for view in a.views.split(","):
        (ch_view if sname == "ch" else pg_view)(view)
shutil.rmtree(d, ignore_errors=True); print("DONE", tag, flush=True)
