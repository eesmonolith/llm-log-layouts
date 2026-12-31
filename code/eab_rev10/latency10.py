"""Item 6: query latency on REAL windows for default vs tuned ClickHouse, request vs message view, session key, real arrival order, FINAL. QUIET MACHINE, TIMED.
Tables built with the batch protocol (common10.run_cell, keep=True): default = ZSTD(3) every column, default blocks; tuned = 128 MiB blocks + ZSTD(3, 27) every column. ORDER BY (sid, turn) / (sid, ord), (sid, turn).
Queries as rev8 i5 (no skip indexes): Q1 (byte-exact body by (sid, turn); message view = request->ords lookup then message rows, reassembled; 50 probes), Q2-sub (patterns rare / medium / common of rev8 patterns_<tag>.json),
Q3 (billed tokens per session / per day / per role). Oracles as rev8 i5 (staged parquet), verified before timing.
Warm = 1 warm-up + 5 reps. Cold = 5 reps, each preceded by sync + drop_caches (OS page cache) + SYSTEM DROP MARK / UNCOMPRESSED / PRIMARY INDEX cache; Q1 cold uses the first 20 probes x 5 reps.
Per rep: wall ms; per query (query_log via log_comment): memory_usage, read_bytes, read_rows. Concurrent Q1 (warm): C in {1, 8, 32} client threads, 15 s each, random probes; throughput, p50 / p95, peak server-tree RSS and MemoryTracking, max per-query memory_usage.
Nothing else may run on the VM. usage: EAB10_SLOT=k python -I latency10.py <tag>[,<tag>]"""
import os, sys, json, argparse, re, collections, random, subprocess
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--out", default="latency"); ap.add_argument("--conc", default="1,8,32"); ap.add_argument("--conc-s", type=float, default=15.0); a = ap.parse_args()
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
from eab.systems.base import body_of
start(); LY = patch(); OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "latency.csv"); CONC = os.path.join(OUT, "concurrent_q1.csv"); BUILD = os.path.join(OUT, "tables.csv")
SCOPES = {"default": dict(name="default", codec="ZSTD(3)"), "tuned": dict(name="tuned", codec="ZSTD(3, 27)", block_MiB=128)}
DAY = 86400.0
def pct(xs, q): s = sorted(xs); n = len(s); return round(s[min(n - 1, int(np.ceil(q / 100 * n)) - 1)], 3)
def drop_caches(c):
    if os.environ.get("LAT_NODROP"): return      # smoke tests only
    r = subprocess.run(["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], capture_output=True)
    if r.returncode != 0: raise RuntimeError("drop_caches failed (cold numbers would be warm): " + r.stderr.decode()[:200])
    for q in ("MARK", "UNCOMPRESSED", "PRIMARY INDEX", "INDEX MARK", "INDEX UNCOMPRESSED", "PAGE", "QUERY CONDITION"):
        try: c.command(f"system drop {q} cache")
        except Exception: pass
def pick_patterns(tag, mt, params, PATJ):
    if os.path.exists(PATJ): return json.load(open(PATJ))
    sids = mt.column("sid").to_pylist(); cont = mt.column("content").to_pylist(); nS = len(set(sids)); last = {}; df = collections.Counter()
    R = re.compile(r"(?<![A-Za-z0-9+/=_])[A-Za-z]{6,14}(?![A-Za-z0-9+/=_])")
    for s, c_ in zip(sids, cont):
        if not c_: continue
        for w in set(R.findall(c_)):
            if last.get(w) != s: last[w] = s; df[w] += 1
    out = {}
    for cls, (lo, hi) in {"rare": (0.01, 0.03), "medium": (0.2, 0.4), "common": (0.7, 0.95)}.items():
        pool = [(w, n) for w, n in df.items() if lo * nS <= n <= hi * nS and n >= 2] or [(w, n) for w, n in df.items() if n >= 2 and n <= nS * hi]
        tgt = (lo + hi) / 2 * nS; pool.sort(key=lambda x: (abs(x[1] - tgt), x[0]))
        for w, _ in pool[:30]:
            m = pc.match_substring(mt.column("content"), w); ss = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist())
            out[cls] = dict(pattern=w, sessions=len(ss), sessions_total=nS, session_frac=round(len(ss) / nS, 4)); break
    json.dump(out, open(PATJ, "w"), indent=1); return out
PATDIR = os.path.join(ROOT, "rev10", "patterns"); os.makedirs(PATDIR, exist_ok=True)
for tag in a.tags.split(","):
    W = Win(tag, orders=("real",)); ws = W.ws; WSD = ws.d; params = json.load(open(os.path.join(WSD, "params.json"))); probes = [tuple(x) for x in params["q1_probes"][:50]]
    mt = pq.read_table(os.path.join(WSD, "messages.parquet"), columns=["sid", "content", "role", "tokens"])
    PATS = pick_patterns(tag, mt, params, os.path.join(PATDIR, f"patterns_{tag}.json")); PL = {k: v["pattern"] for k, v in PATS.items() if k in ("rare", "medium", "common")}
    sid_col = ws.api.column("sid").to_pylist(); idx_of = {(s, t): i for i, (s, t) in enumerate(zip(sid_col, ws.req_turn.tolist()))}; del sid_col
    body_of_p = {p: ws.api.column("body")[idx_of[p]].as_py().encode("utf-8") for p in probes}
    TRUTH = {}
    for k, p in PL.items():
        m = pc.match_substring(mt.column("content"), p); TRUTH[k] = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist())
    rq = pq.read_table(os.path.join(WSD, "requests.parquet")).to_pydict(); msg_full = pq.read_table(os.path.join(WSD, "messages.parquet"), columns=["sid", "ord", "role", "tokens"]).to_pydict()
    key = {(s, o): (r, t) for s, o, r, t in zip(msg_full["sid"], msg_full["ord"], msg_full["role"], msg_full["tokens"])}
    q3s, q3d, q3r = collections.defaultdict(int), collections.defaultdict(int), collections.defaultdict(int)
    for s, t, tk, tsr, ords in zip(rq["sid"], rq["turn"], rq["tokens"], rq["ts"], rq["ords"]):
        if tk > 0: q3s[s] += tk; q3d[int(np.floor(tsr / DAY))] += tk
        for o in ords:
            r, tt = key[(s, o)]
            if r == params["q3_role"]: q3r[s] += tt
    Q3 = {"q3_session": {k: v for k, v in q3s.items() if v > 0}, "q3_day": dict(q3d), "q3_role": {k: v for k, v in q3r.items() if v > 0}}; del key, msg_full, rq
    for view in ("req", "msg"):
        for sc, cfg in SCOPES.items():
            if (tag, view, sc) in done_keys(BUILD, ["tag", "view", "scope"]): continue
            for _ in range(120):
                if loadavg()[0] < 1.0 or os.environ.get('EAB10_NOWAIT'): break
                time.sleep(5)
            run_cell(LY, W, "real", view, "sess", cfg, os.path.join(OUT, "latency_build_cells.csv"), dict(), keep=True)
            c = chc(); names = ["arr_api"] if view == "req" else ["arr_msg", "arr_req"]
            nb = int(c.query(f"select sum(bytes_on_disk) from system.parts where active and database='{DB}' and table in ({','.join(repr(n) for n in names)})").result_rows[0][0])
            append_csv(BUILD, dict(tag=tag, view=view, scope=sc, bytes=nb)); log(tag, view, sc, "built", nb)
            ST = {"log_comment": "", "use_query_condition_cache": 0, "max_execution_time": 3600}
            seq = [0]
            def sql(q, lc, params_=None):
                return c.query(q, parameters=params_, settings=dict(ST, log_comment=lc)).result_rows
            if view == "req":
                def q1(p, lc): return sql(f"select body from {DB}.arr_api where sid = {{s:String}} and turn = {{t:Int32}}", lc, {"s": p[0], "t": p[1]})[0][0].encode("utf-8")
                def q2(pat, lc): return {r[0] for r in sql(f"select distinct sid from {DB}.arr_api where position(body, {{p:String}}) > 0 and arrayExists(x -> position(JSONExtractString(x, 'content'), {{p:String}}) > 0, JSONExtractArrayRaw(body))", lc, {"p": pat})}
                q3 = {"q3_session": lambda lc: {r[0]: int(r[1]) for r in sql(f"select sid, sum(tokens) s from {DB}.arr_api group by sid having s > 0", lc)},
                      "q3_day": lambda lc: {int(r[0]): int(r[1]) for r in sql(f"select toInt64(floor(ts/{DAY})) d, sum(tokens) from {DB}.arr_api where tokens > 0 group by d", lc)},
                      "q3_role": lambda lc: {r[0]: int(r[1]) for r in sql(f"select sid, sum(arraySum(x -> if(JSONExtractString(x, 'role') = {{r:String}}, JSONExtractInt(x, 'tokens'), 0), JSONExtractArrayRaw(body))) s from {DB}.arr_api group by sid having s > 0", lc, {"r": params["q3_role"]})}}
            else:
                def q1(p, lc):
                    ords = list(sql(f"select ords from {DB}.arr_req where sid = {{s:String}} and turn = {{t:Int32}}", lc, {"s": p[0], "t": p[1]})[0][0])
                    if not ords: return b"[]"
                    rows = sql(f"select ord, role, content, tool_name, tokens, ts, usr, extra from {DB}.arr_msg where sid = {{s:String}} and ord in {{o:Array(Int32)}}", lc, {"s": p[0], "o": sorted(set(ords))})
                    by = {x[0]: x[1:] for x in rows}; return body_of(by[o] for o in ords)
                def q2(pat, lc): return {r[0] for r in sql(f"select distinct sid from {DB}.arr_msg where position(content, {{p:String}}) > 0", lc, {"p": pat})}
                q3 = {"q3_session": lambda lc: {r[0]: int(r[1]) for r in sql(f"select sid, sum(tokens) s from {DB}.arr_req group by sid having s > 0", lc)},
                      "q3_day": lambda lc: {int(r[0]): int(r[1]) for r in sql(f"select toInt64(floor(ts/{DAY})) d, sum(tokens) from {DB}.arr_req where tokens > 0 group by d", lc)},
                      "q3_role": lambda lc: {r[0]: int(r[1]) for r in sql(f"select r.sid, sum(m.tokens) s from (select sid, arrayJoin(ords) as o from {DB}.arr_req) r inner join (select sid, ord, tokens from {DB}.arr_msg where role = {{r:String}}) m on r.sid = m.sid and r.o = m.ord group by r.sid having s > 0", lc, {"r": params["q3_role"]})}}
            def qlog(prefix):
                c.command("system flush logs")
                return c.query(f"select memory_usage, read_bytes, read_rows, query_duration_ms from system.query_log where type='QueryFinish' and log_comment like '{prefix}%'").result_rows
            def record(query, mode, lats, prefix, ok, extra=None):
                ql = qlog(prefix); r = dict(tag=tag, view=view, scope=sc, query=query, mode=mode, verified=int(ok), reps=len(lats), table_bytes=nb, loadavg_start=round(loadavg()[0], 2), **(extra or {}))
                if lats: r.update(p50_ms=pct(lats, 50), p95_ms=pct(lats, 95), min_ms=round(min(lats), 3), max_ms=round(max(lats), 3))
                if ql: r.update(mem_max_B=int(max(x[0] for x in ql)), mem_p50_B=int(np.median([x[0] for x in ql])), read_bytes_p50=int(np.median([x[1] for x in ql])), read_rows_p50=int(np.median([x[2] for x in ql])))
                append_csv(CSV, r); log(tag, view, sc, query, mode, r.get("p50_ms"), r.get("p95_ms"), r.get("mem_max_B"))
            # ---- Q1 warm / cold
            ok1 = all(q1(p, "lat_verify") == body_of_p[p] for p in probes)
            if ok1:
                for p in probes: q1(p, "lat_warmup")
                lat = []
                for p in probes:
                    for _ in range(a.reps): t = time.perf_counter(); q1(p, f"lat_{tag}_{view}_{sc}_q1_warm"); lat.append((time.perf_counter() - t) * 1000)
                record("q1", "warm", lat, f"lat_{tag}_{view}_{sc}_q1_warm", True)
                lat = []
                for p in probes[:20]:
                    for _ in range(a.reps): drop_caches(c); t = time.perf_counter(); q1(p, f"lat_{tag}_{view}_{sc}_q1_cold"); lat.append((time.perf_counter() - t) * 1000)
                record("q1", "cold", lat, f"lat_{tag}_{view}_{sc}_q1_cold", True)
            else: record("q1", "warm", [], "lat_none", False)
            # ---- Q2 / Q3
            jobs = [(f"q2_{k}", (lambda lc, p=p: q2(p, lc)), (lambda g, k=k: g == TRUTH[k])) for k, p in PL.items()] + [(n, f, (lambda g, n=n: {str(k): int(v) for k, v in g.items()} == {str(k): int(v) for k, v in Q3[n].items()})) for n, f in q3.items()]
            for name, fn, chk in jobs:
                ok = bool(chk(fn("lat_verify")))
                if not ok: record(name, "warm", [], "lat_none", False); continue
                fn("lat_warmup"); lat = []
                for _ in range(a.reps): t = time.perf_counter(); fn(f"lat_{tag}_{view}_{sc}_{name}_warm"); lat.append((time.perf_counter() - t) * 1000)
                record(name, "warm", lat, f"lat_{tag}_{view}_{sc}_{name}_warm", True)
                lat = []
                for _ in range(a.reps): drop_caches(c); t = time.perf_counter(); fn(f"lat_{tag}_{view}_{sc}_{name}_cold"); lat.append((time.perf_counter() - t) * 1000)
                record(name, "cold", lat, f"lat_{tag}_{view}_{sc}_{name}_cold", True)
            # ---- concurrent Q1 (warm)
            if ok1:
                import threading
                for C_ in [int(x) for x in a.conc.split(",")]:
                    lats, errs, stop_t = [], [0], time.time() + a.conc_s; lock = threading.Lock(); rs = RssSampler(); rs.start(); time.sleep(0.5); rs.mark()
                    def worker(k):
                        rnd = random.Random(k); cl = chc()
                        def sq(q, par=None):
                            return cl.query(q, parameters=par, settings=dict(ST, log_comment=f"lat_{tag}_{view}_{sc}_conc{C_}")).result_rows
                        while time.time() < stop_t:
                            p = rnd.choice(probes); t = time.perf_counter()
                            try:
                                if view == "req": sq(f"select body from {DB}.arr_api where sid = {{s:String}} and turn = {{t:Int32}}", {"s": p[0], "t": p[1]})
                                else:
                                    ords = list(sq(f"select ords from {DB}.arr_req where sid = {{s:String}} and turn = {{t:Int32}}", {"s": p[0], "t": p[1]})[0][0])
                                    sq(f"select ord, role, content, tool_name, tokens, ts, usr, extra from {DB}.arr_msg where sid = {{s:String}} and ord in {{o:Array(Int32)}}", {"s": p[0], "o": sorted(set(ords))})
                                with lock: lats.append((time.perf_counter() - t) * 1000)
                            except Exception: errs[0] += 1
                        cl.close()
                    ths = [threading.Thread(target=worker, args=(k,)) for k in range(C_)]; t0_ = time.time()
                    for th in ths: th.start()
                    for th in ths: th.join()
                    el = time.time() - t0_; rss, trk = rs.mark(); rs.close(); ql = qlog(f"lat_{tag}_{view}_{sc}_conc{C_}")
                    append_csv(CONC, dict(tag=tag, view=view, scope=sc, threads=C_, seconds=round(el, 1), ops=len(lats), ops_per_s=round(len(lats) / el, 1), p50_ms=pct(lats, 50) if lats else "", p95_ms=pct(lats, 95) if lats else "", errors=errs[0],
                                          peak_rss_B=rss, peak_tracking_B=trk, max_query_mem_B=int(max([x[0] for x in ql], default=0)), idle_rss_B="", table_bytes=nb, loadavg_start=round(loadavg()[0], 2)))
                    log(tag, view, sc, "conc", C_, len(lats), pct(lats, 50) if lats else "", rss)
            for n in names: c.command(f"drop table if exists {DB}.{n} sync")
            c.close()
print("DONE", a.tags, flush=True)
