"""Shared helpers: schemas of the measured tables, CH-E SQL generation, clickhouse-local runner.
CH-E = ClickHouse estimateCompressionRatio(codec, block_bytes)(column) (26.10.2.103).
Estimated compressed bytes of a column = U / ratio, where U = serialized (uncompressed) bytes of that column, computed analytically in SQL
(String: length + varint; Nullable adds 1 B/row null map; fixed width types n*width; Array(Int32): 8 B offset/row + 4 B/element).
U is validated against system.columns data_uncompressed_bytes in calibrate_oh_anchor.py."""
import os as _os
import subprocess, time, os, json
ROOT = _os.environ.get("EAB_ROOT") or str(__import__("pathlib").Path(__file__).resolve().parents[2])
SCR = _os.environ.get("CHE_TMP", "/tmp/che_tmp")   # scratch for clickhouse-local state
OUTDIR = ROOT + "/results/pvldb_che"
MIB = 1 << 20
# --- column schemas (name, type) as in code/eab_rev14/matrix.py make_tables and code/eab_rev10/common10.py make_tables
S_API14 = [("sid","String"),("turn","Int32"),("tenant","Nullable(String)"),("ts","Float64"),("tokens","Int64"),("body","String"),("layout_ts","Float64")]
S_MSG14 = [("sid","String"),("ord","Int32"),("parent","Int32"),("role","LowCardinality(String)"),("content","Nullable(String)"),("tool_name","Nullable(String)"),
           ("tokens","Int64"),("ts","Float64"),("usr","String"),("extra","Nullable(String)"),("layout_ts","Float64")]
S_REQ14 = [("sid","String"),("turn","Int32"),("ts","Float64"),("tokens","Int64"),("ords","Array(Int32)"),("layout_ts","Float64")]
SEQ = ("seq","UInt64")
S_API10 = S_API14[:-1]; S_MSG10 = S_MSG14[:-1]; S_REQ10 = S_REQ14[:-1]   # rev10 harness has no layout_ts; time key adds seq
BIGCOL = {"api": "body", "msg": "content"}

def ubytes_sql(name, typ):
    """SQL expression (aggregate) = uncompressed serialized bytes of column"""
    if typ == "String":
        return f"sum(length({name}) + 1 + (length({name}) >= 128) + (length({name}) >= 16384) + (length({name}) >= 2097152))"
    if typ == "Nullable(String)":
        return f"(sum(ifNull(length({name}),0) + 1 + (ifNull(length({name}),0) >= 128) + (ifNull(length({name}),0) >= 16384) + (ifNull(length({name}),0) >= 2097152)) + count())"
    if typ in ("Int32",): return "(count() * 4)"
    if typ in ("Int64", "Float64", "UInt64"): return "(count() * 8)"
    if typ == "Array(Int32)": return f"(count() * 8 + 4 * sum(length({name})))"
    if typ == "LowCardinality(String)": return "(count() * 1)"   # approximation: 1-byte dictionary indexes, dictionary ignored
    raise ValueError(typ)

def run_ch(query, tmp=SCR + "/chtmp", mem=14e9, threads=None, timeout=3600, fmt="TSV"):
    os.makedirs(tmp, exist_ok=True)
    args = ["clickhouse", "local", "--path", tmp, "--max_memory_usage=%d" % mem, "--max_bytes_before_external_sort=%d" % 3e9,
            "--max_bytes_before_external_group_by=%d" % 3e9, "--query_plan_remove_redundant_sorting=0", "--optimize_sorting_by_input_stream_properties=0"]
    if threads: args.append("--max_threads=%d" % threads)
    args += ["--query", query, "--format", fmt]
    t = time.time(); p = subprocess.run(args, capture_output=True, text=True, timeout=timeout); dt = time.time() - t
    if p.returncode: raise RuntimeError(p.stderr[:800])
    return p.stdout, dt

def free_gb():
    s = os.statvfs(ROOT); return s.f_bavail * s.f_frsize / 1e9

def est_query(src_sql, cols, cfgs):
    """src_sql: SELECT yielding the columns of `cols` already in table key order (outer query keeps order).
    cols: [(name,type)]; cfgs: {cfg_name: {col_name or '*': (codec, block_bytes)}}.
    One scan per call: per column U and one estimateCompressionRatio aggregate per cfg.
    Returns (nrows, {(cfg,col): dict(ratio, U, est_B)}, wall_s)."""
    sel = []
    for n, t in cols:
        sel.append(ubytes_sql(n, t) + f" AS u_{n}")
        for cn, m in cfgs.items():
            codec, blk = m.get(n, m["*"])
            sel.append(f"estimateCompressionRatio('{codec}', {blk})({n}) AS r_{cn}_{n}")
    q = f"SELECT count() AS nrows, {', '.join(sel)} FROM ({src_sql})"
    out, dt = run_ch(q, fmt="JSONEachRow")
    r = json.loads(out.strip().splitlines()[0]); res = {}
    for n, t in cols:
        U = float(r[f"u_{n}"])
        for cn in cfgs:
            ratio = float(r[f"r_{cn}_{n}"]); res[(cn, n)] = dict(ratio=ratio, U=U, est_B=U / ratio)
    return int(r["nrows"]), res, dt


# ------------------------------------------------------------------------------------------------ source SQL of one stored table, rows in table-key order
PROC = ROOT + "/processed/eab/"
ORD = ROOT + "/processed/pvldb_che/orders/"
STAGED = {"openhands": PROC + "openhands/", "swe_agent": PROC + "swe_agent/", "swe_rebench": PROC + "swe_rebench/", "rev14": PROC + "rev14/staged/main_v3/"}
FILES = {"api": "api.parquet", "msg": "messages.parquet", "req": "requests.parquet"}

def tbl_schema(tbl, harness, key):
    """harness: 'rev14' (layout_ts column, key layout_time) or 'rev10' (also rev9/rev5 DDL; time key adds seq)"""
    base = {"api": (S_API14 if harness == "rev14" else S_API10), "msg": (S_MSG14 if harness == "rev14" else S_MSG10), "req": (S_REQ14 if harness == "rev14" else S_REQ10)}[tbl]
    return base + ([SEQ] if (harness == "rev10" and key == "time") else [])

def src_sql(tbl, harness, key, dirpath, tag=None, order=None):
    """tbl in api|msg|req; key in sess|time|layout_time. Returns SELECT with exactly the stored columns, rows ordered by the table sorting key."""
    sch = tbl_schema(tbl, harness, key); f = f"file('{dirpath}{FILES[tbl]}', Parquet)"
    def colexpr(n, t, pref=""):
        src = "user" if n == "usr" else n
        return f"CAST({pref}{src} AS {t}) AS {n}"
    idk = {"api": "turn", "req": "turn", "msg": "ord"}[tbl]
    if harness == "rev14":
        o = f"sid, {idk}" if key == "sess" else f"layout_ts, sid, {idk}"
        return f"SELECT {', '.join(colexpr(n, t) for n, t in sch)} FROM {f} ORDER BY {o}"
    if key == "sess":
        return f"SELECT {', '.join(colexpr(n, t) for n, t in sch)} FROM {f} ORDER BY sid, {idk}"
    of = f"file('{ORD}{tag}__{order}__{'msg' if tbl == 'msg' else 'req'}.parquet', Parquet)"
    cols = [colexpr(n, t, "a.") for n, t in sch if n != "seq"]
    seqexpr = "CAST(o.mseq AS UInt64) AS seq" if tbl == "msg" else "CAST(o.seq AS UInt64) AS seq"
    order_by = "o.mseq, o.mpos" if tbl == "msg" else "o.seq"
    return (f"SELECT {', '.join(cols)}, {seqexpr} FROM {f} AS a INNER JOIN {of} AS o ON a.sid = o.sid AND a.{idk} = o.{idk} ORDER BY {order_by}")

DEF_BLOCK = MIB   # stock default max_compress_block_size
def cfg_table(codec, block_bytes): return {"*": (codec, block_bytes)}
def cfg_percol(view_tbl):
    return {"*": ("ZSTD(3)", DEF_BLOCK), BIGCOL.get(view_tbl, "none"): ("ZSTD(3, 27)", 128 * MIB)}

import csv
COLS_CSV = ["family", "tag", "order", "table", "key", "cfg", "col", "type", "nrows", "U_B", "ratio", "est_B", "scan_wall_s", "rep"]
def append_rows(path, rows):
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLS_CSV)
        if new: w.writeheader()
        w.writerows(rows)

def run_group(family, tag, order, tbl, harness, key, dirpath, cfgs, out_csv, rep=0):
    sch = tbl_schema(tbl, harness, key)
    q = src_sql(tbl, harness, key, dirpath, tag, order)
    # per-table cfgs: percol needs the table's big column
    cf = {}
    for cn, m in cfgs.items():
        if m == "percol": cf[cn] = cfg_percol(tbl)
        else: cf[cn] = cfg_table(*m)
    n, res, dt = est_query(q, sch, cf)
    rows = []
    for (cn, col), e in res.items():
        rows.append(dict(family=family, tag=tag, order=order, table=tbl, key=key, cfg=cn, col=col, type=dict(sch)[col], nrows=n, U_B=int(e["U"]), ratio=e["ratio"], est_B=round(e["est_B"], 1), scan_wall_s=round(dt, 2), rep=rep))
    append_rows(out_csv, rows)
    return n, dt
