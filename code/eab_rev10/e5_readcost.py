"""E5: time-range read cost of the request-view table under three sort keys and two scopes. QUIET MACHINE, TIMED.
Tables (request view, real order, built with the batch protocol then OPTIMIZE FINAL, one part):
  time  = ORDER BY (ts, sid, turn);  sess = ORDER BY (sid, turn);  hour = ORDER BY (toStartOfHour(toDateTime(ts)), sid, turn)
  x scope: default = ZSTD(3) every column, default blocks; tuned = 128 MiB blocks, ZSTD(3, 27) every column.
Queries: Q1 byte-exact body by (sid, turn) (50 probes of params.json); Q4a select sum(tokens) where ts in [lo, hi); Q4b fetch bodies where ts in [lo, hi) (RowBinary stream read in full by the client);
ranges 15 min, 1 h and the whole window; anchors (3 per range length) start at the 25 / 50 / 75 % QUANTILE of the request timestamps (--anchor quantile, so every range holds at least one request; the first run, --anchor span, used 25 / 50 / 75 % of the time span and 2 of 3 anchors of the 15-minute range were empty in sparse windows, see e5_span_anchors/). 1 warm-up + 5 reps per query, caches not dropped (same as rev8 i5_queries).
Oracles: Q1 body bytes from ws.api; Q4a sum from ws.api (ts, tokens); Q4b byte count of the RowBinary stream from ws.body_len (varint length prefix + bytes). Every answer verified before timing.
Per query: wall ms, and from system.query_log: read_rows, read_bytes, SelectedMarks, SelectedParts, memory_usage (matched by log_comment).
usage: EAB10_SLOT=k python -I e5_readcost.py <tag>[,<tag>]"""
import os, sys, json, argparse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--out", default="e5"); ap.add_argument("--anchor", default="quantile", choices=["quantile", "span", "rows"]); a = ap.parse_args(); ANCH = a.anchor
import numpy as np
KEYS = {"time": "(ts, sid, turn)", "sess": "(sid, turn)", "hour": "(toStartOfHour(toDateTime(ts)), sid, turn)"}
SCOPES = {"default": dict(codec="ZSTD(3)"), "tuned": dict(codec="ZSTD(3, 27)", block_MiB=128)}
start(); LY = patch(); OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "e5_queries.csv"); BUILD = os.path.join(OUT, "e5_tables.csv")
def varint(n): return 1 if n < 128 else 2 if n < 16384 else 3 if n < 2097152 else 4 if n < 268435456 else 5
def pct(xs, q): s = sorted(xs); n = len(s); return round(s[min(n - 1, int(np.ceil(q / 100 * n)) - 1)], 3)
for tag in a.tags.split(","):
    W = Win(tag, orders=("real",)); ws = W.ws; params = json.load(open(os.path.join(ws.d, "params.json"))); probes = [tuple(x) for x in params["q1_probes"][:50]]
    ts = np.asarray(ws.api.column("ts").to_numpy(), dtype=np.float64); tok = np.asarray(ws.api.column("tokens").to_numpy(), dtype=np.int64); bl = ws.body_len
    sid_col = ws.api.column("sid").to_pylist(); idx_of = {(s, t): i for i, (s, t) in enumerate(zip(sid_col, ws.req_turn.tolist()))}; del sid_col
    body_of = {p: ws.api.column("body")[idx_of[p]].as_py().encode("utf-8") for p in probes}
    t0, t1 = float(ts.min()), float(ts.max()); span = t1 - t0
    ranges = [("15min", 900.0, f) for f in (0.25, 0.5, 0.75)] + [("1h", 3600.0, f) for f in (0.25, 0.5, 0.75)] + [("whole", span + 1.0, 0.0)]
    if ANCH == "rows":      # selectivity-defined ranges: 0.1 %, 1 %, 10 % of the requests (by count), starting at the 25 / 50 / 75 % quantile
        srt = np.sort(ts); n_ = len(srt); ranges = []
        for fr in (0.001, 0.01, 0.1):
            for q_ in (0.25, 0.5, 0.75):
                i_ = int(q_ * n_); j_ = min(n_ - 1, i_ + max(1, int(fr * n_))); ranges.append((f"sel{fr*100:g}pct", (i_, j_), q_))
        ranges.append(("whole", span + 1.0, 0.0))
    log(tag, "span_s", round(span), "requests", len(ts))
    for key, ob in KEYS.items():
        for sc, scfg in SCOPES.items():
            if (tag, key, sc) in done_keys(BUILD, ["tag", "key", "scope"]): continue
            cfg = dict(name=f"{key}_{sc}", order_by=ob, **scfg)
            # wait for a quiet machine before building and timing
            for _ in range(60):
                if loadavg()[0] < 1.0 or os.environ.get('EAB10_NOWAIT'): break
                time.sleep(5)
            rows = run_cell(LY, W, "real", "req", "sess", cfg, os.path.join(OUT, "e5_build_cells.csv"), dict(), keep=True)
            c = chc(); T = f"{DB}.arr_api"
            nb = int(c.query(f"select sum(bytes_on_disk) from system.parts where active and database='{DB}' and table='arr_api'").result_rows[0][0]); npart = int(c.query(f"select count() from system.parts where active and database='{DB}' and table='arr_api'").result_rows[0][0])
            append_csv(BUILD, dict(tag=tag, key=key, scope=sc, bytes=nb, parts=npart, order_by=ob)); log(tag, key, sc, "built", nb, npart)
            seq = [0]
            def run_q(name, fn, check, reps, extra):
                seq[0] += 1; lc = f"e5_{tag}_{key}_{sc}_{name}_{seq[0]}"
                got = fn(lc + "_v"); ok = bool(check(got)); lats = []
                if ok:
                    fn(lc + "_w")                                  # warm-up
                    for r in range(reps):
                        t = time.perf_counter(); fn(f"{lc}_r{r}"); lats.append((time.perf_counter() - t) * 1000)
                c.command("system flush logs")
                ql = c.query("select read_rows, read_bytes, ProfileEvents['SelectedMarks'], ProfileEvents['SelectedParts'], memory_usage, query_duration_ms from system.query_log "
                             f"where type='QueryFinish' and log_comment like '{lc}_r%' order by event_time_microseconds").result_rows
                rec = dict(tag=tag, key=key, scope=sc, query=name, verified=int(ok), reps=len(lats), loadavg_start=round(loadavg()[0], 2), table_bytes=nb, **extra)
                if lats: rec.update(p50_ms=pct(lats, 50), p95_ms=pct(lats, 95), min_ms=round(min(lats), 3), max_ms=round(max(lats), 3))
                if ql: rec.update(read_rows=int(np.median([r[0] for r in ql])), read_bytes=int(np.median([r[1] for r in ql])), selected_marks=int(np.median([r[2] for r in ql])), selected_parts=int(np.median([r[3] for r in ql])), mem_B=int(max(r[4] for r in ql)), server_ms_p50=pct([r[5] for r in ql], 50))
                append_csv(CSV, rec)
            # Q1: per probe repetitions, 50 probes x reps timed individually (as rev8)
            def q1(p, lc): return c.query(f"select body from {T} where sid = {{s:String}} and turn = {{t:Int32}}", {"s": p[0], "t": p[1]}, settings={"log_comment": lc, "use_query_condition_cache": 0}).result_rows[0][0].encode("utf-8")
            ok1 = all(q1(p, "e5_q1_v") == body_of[p] for p in probes); lat = []
            if ok1:
                for p in probes: q1(p, "e5_q1_w")
                for p in probes:
                    for r in range(a.reps):
                        t = time.perf_counter(); q1(p, f"e5_{tag}_{key}_{sc}_q1_r"); lat.append((time.perf_counter() - t) * 1000)
            c.command("system flush logs")
            ql = c.query(f"select read_rows, read_bytes, ProfileEvents['SelectedMarks'], memory_usage from system.query_log where type='QueryFinish' and log_comment = 'e5_{tag}_{key}_{sc}_q1_r'").result_rows
            append_csv(CSV, dict(tag=tag, key=key, scope=sc, query="q1", verified=int(ok1), reps=len(lat), p50_ms=pct(lat, 50) if lat else "", p95_ms=pct(lat, 95) if lat else "", table_bytes=nb,
                                 read_rows=int(np.median([r[0] for r in ql])) if ql else "", read_bytes=int(np.median([r[1] for r in ql])) if ql else "", selected_marks=int(np.median([r[2] for r in ql])) if ql else "", mem_B=max([r[3] for r in ql], default=""), loadavg_start=round(loadavg()[0], 2)))
            for rn, dur, f in ranges:
                if ANCH == "rows" and rn != "whole": lo = float(srt[dur[0]]); hi = float(np.nextafter(srt[dur[1]], np.inf))
                else: lo = (float(np.quantile(ts, f)) if ANCH == "quantile" else t0 + f * span) if rn != "whole" else t0 - 1.0; hi = lo + dur if rn != "whole" else t1 + 1.0
                m = (ts >= lo) & (ts < hi); exp_sum = int(tok[m].sum()); exp_n = int(m.sum()); exp_bytes = int((bl[m] + np.vectorize(varint)(bl[m])).sum()) if exp_n else 0
                ex = dict(range=rn, anchor=f, rows_in_range=exp_n, body_bytes_in_range=int(bl[m].sum()))
                run_q(f"q4a_{rn}_{int(f*100)}", lambda lc: c.query(f"select sum(tokens), count() from {T} where ts >= {lo!r} and ts < {hi!r}", settings={"log_comment": lc, "use_query_condition_cache": 0}).result_rows[0], lambda g: (int(g[0] or 0), int(g[1])) == (exp_sum, exp_n), a.reps, dict(ex, q="q4a"))
                run_q(f"q4b_{rn}_{int(f*100)}", lambda lc: len(c.raw_query(f"select body from {T} where ts >= {lo!r} and ts < {hi!r}", settings={"log_comment": lc, "use_query_condition_cache": 0}, fmt="RowBinary")), lambda g: g == exp_bytes, a.reps, dict(ex, q="q4b"))
            c.command(f"drop table if exists {T} sync"); c.close()
print("DONE", a.tags, flush=True)
