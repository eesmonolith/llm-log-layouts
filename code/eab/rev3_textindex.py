"""W6c: text indexes for Q2-sub (content substring) on both views.
PostgreSQL: GIN index with pg_trgm (gin_trgm_ops) on api.body / messages.content; the substring predicate is written as
            LIKE '%pat%' so that the planner can use it (strpos() cannot use the index); the JSON-level re-check of the
            API view stays.
ClickHouse: (1) full-text `text` index (tokenizer splitByNonAlpha, 26.x), predicate hasAllTokens(col, pat) as a
            pre-filter before the exact position() check; (2) ngrambf_v1(4, 1 MiB, 3 hashes) skip index with
            col LIKE '%pat%'. One index at a time; build = ALTER ADD INDEX + MATERIALIZE INDEX (timed together).
Two patterns per workload: the standard q2_pat of the benchmark (a common string) and a selective pattern chosen from a fixed
candidate list as the one whose session frequency is closest to 1% (so that an index has something to skip).
Every answer is compared with the set of sessions computed directly from the staged messages (pyarrow substring match).
Protocol: 1 warm-up + 12 timed runs, median + bootstrap 95% CI. Output: results/eab/rev3/textindex/textindex.csv.

usage: python -I code/eabcli.py rev3_textindex <workload> <tag> <view,view> [--skip-pg-api]
"""
from __future__ import annotations

import csv
import json
import os
import re
import sys
import time

import pyarrow.compute as pc
import pyarrow.parquet as pq

from .common import PROCESSED, RESULTS
from . import servers as SV
from . import stage as ST
from .rev3 import pct_ci

OUT = os.path.join(RESULTS, "rev3", "textindex")
CAND = {"swe_rebench": ["ModuleNotFoundError", "AssertionError", "SyntaxError", "RecursionError", "PermissionError",
                        "UnicodeDecodeError", "FileNotFoundError", "ZeroDivisionError", "pytest.raises", "TimeoutError"],
        "wildchat": ["Dockerfile", "blockchain", "photosynthesis", "quaternion", "Kubernetes", "Shakespeare",
                     "mitochondria", "cryptocurrency", "TensorFlow", "SQL injection", "haiku", "Fibonacci"]}
FIELDS = ["workload", "tag", "view", "pattern_kind", "pattern", "answer_sessions", "total_sessions", "engine", "variant",
          "build_s", "index_bytes", "n", "p50_ms", "ci95_lo_ms", "ci95_hi_ms", "p95_ms", "verified", "uses_index",
          "granules_selected", "granules_total", "error"]


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def truth(d, pat):
    t = pq.read_table(os.path.join(d, "messages.parquet"), columns=["sid", "content"])
    m = pc.match_substring(t.column("content"), pat)
    return sorted(set(t.column("sid").filter(m).to_pylist()))


def choose_selective(w, d, nsess):
    best = None
    for c in CAND[w]:
        n = len(truth(d, c))
        if n < 2:
            continue
        sc = abs(n / nsess - 0.01)
        if best is None or sc < best[0]:
            best = (sc, c, n)
    return best[1] if best else None


def run_q(fn, expect, reps=12, budget=120.0):
    t0 = time.perf_counter()
    try:
        got = fn()
    except Exception as e:
        return {"error": f"{type(e).__name__}: {str(e)[:200]}"}
    first = time.perf_counter() - t0
    ok = sorted(got) == expect
    ts = []
    if first <= budget:
        for _ in range(reps):
            t1 = time.perf_counter()
            fn()
            ts.append(time.perf_counter() - t1)
    else:
        ts = [first]
    return dict(pct_ci(ts), verified=bool(ok))


def emit(rows):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, "textindex.csv")
    new = not os.path.exists(p)
    with open(p, "a", newline="") as fh:
        w = csv.DictWriter(fh, FIELDS, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)


def safe_tokens(pat):
    """tokens (maximal [A-Za-z0-9] runs) of the pattern that cannot be glued to a neighbouring character of the stored
    text: the first/last token is dropped when the pattern starts/ends with an alphanumeric character. This matters on
    the API view, whose JSON-escaped text puts a backslash-n directly in front of the next word ("\\nTraceback" is the
    single token "nTraceback")."""
    out = []
    for m in re.finditer(r"[A-Za-z0-9]+", pat):
        if (m.start() == 0 or m.end() == len(pat)):
            continue
        out.append(m.group(0))
    return out


def like_arg(p):
    return "%" + p.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


# ---------------------------------------------------------------- PostgreSQL
def pg_view(w, tag, d, view, pats, ids):
    from .systems import pg as PG
    o = PG.PGApi("pglz") if view == "api" else PG.PGNorm("pglz")
    rows = []
    base = dict(workload=w, tag=tag, view=view, engine="postgresql", total_sessions=ids["n"])
    try:
        t0 = time.time()
        o.build(d)
        log(f"pg {view} built {time.time() - t0:.0f}s")
        tbl, col = (o.t, "body") if view == "api" else (o.m, "content")
        o.x("create extension if not exists pg_trgm")
        for kind, pat, expect in pats:
            b = dict(base, pattern_kind=kind, pattern=pat, answer_sessions=len(expect))
            r = run_q(lambda: o.q2_sub(pat), expect)
            rows.append(dict(b, variant="none", **{k: r.get(k) for k in ("n", "p50_ms", "ci95_lo_ms", "ci95_hi_ms", "p95_ms", "verified")}, error=r.get("error", "")))
        # index
        idx = f"ix_trgm_{view}"
        o.x(f"drop index if exists {idx}")
        o.x("set statement_timeout = '3000s'")
        t0 = time.time()
        err = ""
        try:
            o.x(f"create index {idx} on {tbl} using gin ({col} gin_trgm_ops)")
        except Exception as e:
            err = f"{type(e).__name__}: {str(e)[:200]}"
        build_s = time.time() - t0
        o.x("set statement_timeout = 0")
        if err:
            rows.append(dict(base, pattern_kind="-", variant="gin_trgm", build_s=round(build_s, 1), error=err))
            return rows
        o.x(f"analyze {tbl}")
        isz = int(o.x("select pg_relation_size(%s)", (idx,))[0][0])
        log(f"pg {view} gin built {build_s:.0f}s size {isz}")
        for kind, pat, expect in pats:
            la = like_arg(pat)
            if view == "api":
                sql = (f"select distinct sid from {tbl} where body like %s and exists (select 1 from "
                       f"json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e where strpos(e->>'content', %s) > 0)")
                args = (la, pat)
            else:
                sql = f"select distinct sid from {tbl} where content like %s"
                args = (la,)
            plan = " ".join(r[0] for r in o.x("explain " + sql, args))
            uses = idx in plan
            r = run_q(lambda: {x[0] for x in o.x(sql, args)}, expect)
            rows.append(dict(base, pattern_kind=kind, pattern=pat, answer_sessions=len(expect), variant="gin_trgm",
                             build_s=round(build_s, 1), index_bytes=isz, uses_index=uses,
                             **{k: r.get(k) for k in ("n", "p50_ms", "ci95_lo_ms", "ci95_hi_ms", "p95_ms", "verified")},
                             error=r.get("error", "")))
        o.x(f"drop index {idx}")
    finally:
        try:
            o.drop()
        except Exception:
            pass
    return rows


# ---------------------------------------------------------------- ClickHouse
def ch_view(w, tag, d, view, pats, ids):
    import clickhouse_connect
    from .systems import ch as CH
    from .systems import v2 as V2
    from .systems.scale_sys import CH3Api
    o = CH3Api(level=3) if view == "api" else V2.CH2Norm(level=3, variant="lwd")
    o.c = clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default", compress=False,
                                        send_receive_timeout=7200)
    c = o.c
    rows = []
    base = dict(workload=w, tag=tag, view=view, engine="clickhouse", total_sessions=ids["n"])
    tbl, col = (o.t, "body") if view == "api" else (o.m, "content")
    full = f"{CH.DB}.{tbl}"
    try:
        t0 = time.time()
        o.build(d)
        log(f"ch {view} built {time.time() - t0:.0f}s")

        def tbytes():
            return int(c.query(f"select sum(bytes_on_disk) from system.parts where active and database='{CH.DB}' and table='{tbl}'").result_rows[0][0])
        b0 = tbytes()

        def sql_for(variant):
            if view == "api":
                tail = f"""arrayExists(x -> position(JSONExtractString(x, 'content'), {{p:String}}) > 0,
                           JSONExtractArrayRaw(body))"""
                pre = {"none": "position(body, {p:String}) > 0",
                       "text": "hasAllTokens(body, {t:Array(String)}) and position(body, {p:String}) > 0",
                       "ngrambf": "body like {l:String}"}[variant]
                return f"select distinct sid from {full} where {pre} and {tail}"
            pre = {"none": "position(content, {p:String}) > 0",
                   "text": "hasAllTokens(content, {t:Array(String)}) and position(content, {p:String}) > 0",
                   "ngrambf": "ifNull(content, '') like {l:String}"}[variant]
            return f"select distinct sid from {full} where {pre}"

        def explain(sql, pat):
            r = c.query("explain indexes = 1 " + sql, parameters={"p": pat, "l": like_arg(pat), "t": safe_tokens(pat)}).result_rows
            txt = "\n".join(x[0] for x in r)
            m = re.findall(r"Granules: (\d+)/(\d+)", txt)
            used = ("Skip" in txt and "Name: ix" in txt) or "TextIndex" in txt
            return used, (m[-1] if m else (None, None))

        def measure(variant, build_s, isz):
            for kind, pat, expect in pats:
                sql = sql_for(variant)
                par = {"p": pat, "l": like_arg(pat), "t": safe_tokens(pat)}
                if variant == "text" and not par["t"]:
                    rows.append(dict(base, pattern_kind=kind, pattern=pat, answer_sessions=len(expect), variant=variant,
                                     build_s=build_s, index_bytes=isz, uses_index=False,
                                     error="not applicable: no interior token in the pattern (first/last token may be glued to an escape sequence)"))
                    continue
                r = run_q(lambda: {x[0] for x in c.query(sql, parameters=par, settings={"max_execution_time": 3600}).result_rows}, expect)
                used, (gs, gt) = explain(sql, pat) if variant != "none" else (False, (None, None))
                rows.append(dict(base, pattern_kind=kind, pattern=pat, answer_sessions=len(expect), variant=variant,
                                 build_s=build_s, index_bytes=isz, uses_index=used, granules_selected=gs,
                                 granules_total=gt, **{k: r.get(k) for k in ("n", "p50_ms", "ci95_lo_ms", "ci95_hi_ms", "p95_ms", "verified")},
                                 error=r.get("error", "")))
        measure("none", None, None)
        for variant, ddl in (("text", f"type text(tokenizer = splitByNonAlpha)"),
                             ("ngrambf", "type ngrambf_v1(4, 1048576, 3, 0) granularity 1")):
            t0 = time.time()
            try:
                iexpr = "ifNull(content, '')" if (variant == "ngrambf" and view == "norm") else col
                c.command(f"alter table {full} add index ix {iexpr} {ddl}")
                c.command(f"alter table {full} materialize index ix", settings={"mutations_sync": 2})
            except Exception as e:
                rows.append(dict(base, pattern_kind="-", variant=variant, error=f"{type(e).__name__}: {str(e)[:200]}"))
                try:
                    c.command(f"alter table {full} drop index if exists ix", settings={"mutations_sync": 2})
                except Exception:
                    pass
                continue
            build_s = round(time.time() - t0, 1)
            r = c.query(f"select data_compressed_bytes, data_uncompressed_bytes, marks_bytes from system.data_skipping_indices "
                        f"where database='{CH.DB}' and table='{tbl}' and name='ix'").result_rows
            isz = int(r[0][0]) if r else None
            log(f"ch {view} {variant} built {build_s}s index={isz} (parts delta {tbytes() - b0})")
            measure(variant, build_s, isz)
            c.command(f"alter table {full} drop index ix", settings={"mutations_sync": 2})
    finally:
        try:
            o.drop()
        except Exception:
            pass
    return rows


def main():
    w, tag = sys.argv[1], sys.argv[2]
    views = sys.argv[3].split(",")
    engines = (sys.argv[4] if len(sys.argv) > 4 else "pg,ch").split(",")
    d = os.path.join(PROCESSED, w, tag)
    params = ST.load_params(d)
    ses = json.load(open(os.path.join(d, "subset_stats.json")))["sessions"]
    pats = []
    std = params["q2_pat"]
    sel = choose_selective(w, d, ses)
    for kind, p in (("standard", std), ("selective", sel)):
        if p:
            ex = truth(d, p)
            pats.append((kind, p, ex))
            log(f"pattern {kind}: {p!r} sessions {len(ex)}/{ses}")
    SV.pg_start()
    SV.ch_start()
    ids = {"n": ses}
    for view in views:
        if "ch" in engines:
            emit(ch_view(w, tag, d, view, pats, ids))
        if "pg" in engines:
            emit(pg_view(w, tag, d, view, pats, ids))


if __name__ == "__main__":
    main()
