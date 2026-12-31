"""rev8 item 4 (W3/Q2): cost of OPTIMIZE FINAL and the background-merge state of session-keyed ClickHouse tables, both views, real arrival order (bulk optional).
For each (window, view, order) three ingest modes, each with a fresh table (ORDER BY (sid, turn) / (sid, ord); every column CODEC(ZSTD(3)); same batches as eab_arrival.layouts.ch_run:
<= 1000 requests / 4 MiB of API bodies):
  forced : merges stopped during the load (the rev7 'pre-merge' state), then OPTIMIZE FINAL straight from the pre-merge parts.
  bg     : merges stopped during the load, then started; wait until no merge is running and (parts, bytes) are stable ('merged' column of the rev7 matrix); then OPTIMIZE FINAL (incremental cost).
  live   : merges running during the load (production-like); state at the end of the load; wait until stable; then OPTIMIZE FINAL.
Measured: wall time, parts and bytes_on_disk before/after, and from system.part_log (enabled by ch_config8.xml) the number of merges, the compressed and uncompressed bytes read and written by merges
in the phase (compressed read = sum of the sizes of merged_from parts), plus the peak of sum(bytes_on_disk) over active+inactive parts sampled every 100 ms (transient space).
Load average at the start of each cell is logged; a cell waits up to 180 s for loadavg(1 min) < 4.
usage: python -I code/eab_rev8/i4_optimize.py <tag> [--orders real,bulk] [--modes forced,bg,live] [--views req,msg]"""
from __future__ import annotations
import argparse, os, sys, time, json, threading
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common8 import *
import env8
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--orders", default="real"); ap.add_argument("--modes", default="forced,bg,live"); ap.add_argument("--views", default="req,msg"); a = ap.parse_args()
LY, PG = env8.patch(); LY.DB = "eab4"
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
OUT = os.path.join(RES, "i4_optimize"); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "optimize_cost.csv")
tag = a.tag; ws = C.WS(WINDOWS[tag], tag)
TS = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
Z = "CODEC(ZSTD(3))"; DB = LY.DB
def tables(c, view):
    for t in ("arr_api", "arr_msg", "arr_req"): c.command(f"drop table if exists {DB}.{t} sync")
    if view == "req":
        c.command(f"""create table {DB}.arr_api (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn) SETTINGS {LY.CH_SET}"""); return ["arr_api"]
    c.command(f"""create table {DB}.arr_msg (sid String {Z}, ord Int32 {Z}, parent Int32 {Z}, role LowCardinality(String) {Z}, content Nullable(String) {Z}, tool_name Nullable(String) {Z},
                  tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z}) engine = MergeTree order by (sid, ord) SETTINGS {LY.CH_SET}""")
    c.command(f"""create table {DB}.arr_req (sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z}, ords Array(Int32) {Z}) engine = MergeTree order by (sid, turn) SETTINGS {LY.CH_SET}"""); return ["arr_msg", "arr_req"]
def state(c, names):
    q = ",".join(f"'{n}'" for n in names); r = c.query(f"select sum(bytes_on_disk), count() from system.parts where active and database='{DB}' and table in ({q})").result_rows[0]; return int(r[0] or 0), int(r[1] or 0)
class Peak(threading.Thread):
    def __init__(self, names):
        super().__init__(daemon=True); self.names = names; self.stop = False; self.peak = 0; self.c = LY.ch_client()
    def run(self):
        q = ",".join(f"'{n}'" for n in self.names)
        while not self.stop:
            try: self.peak = max(self.peak, int(self.c.query(f"select sum(bytes_on_disk) from system.parts where database='{DB}' and table in ({q})").result_rows[0][0] or 0))
            except Exception: pass
            time.sleep(0.1)
def merge_stats(c, names, t_from, t_mark=None):   # merges counted from t_from; part sizes looked up from t_mark (start of the ingest)
    t_mark = t_mark or t_from; t_from_s = c.query(f"select toDateTime64('{t_from}', 6)").result_rows[0][0]; c.command("system flush logs"); q = ",".join(f"'{n}'" for n in names)
    ev = c.query(f"select table, event_type, part_name, size_in_bytes, read_bytes, bytes_uncompressed, merged_from, duration_ms, event_time_microseconds from system.part_log where database='{DB}' and table in ({q}) and event_time_microseconds >= toDateTime64('{t_mark}', 6) and event_type in ('NewPart','MergeParts') order by event_time_microseconds").result_rows
    size = {(r[0], r[2]): r[3] for r in ev}; m = [r for r in ev if r[1] == "MergeParts" and r[8] >= t_from_s]
    return dict(n_merges=len(m), merge_written_compressed_B=sum(r[3] for r in m), merge_written_uncompressed_B=sum(r[5] for r in m), merge_read_uncompressed_B=sum(r[4] for r in m),
                merge_read_compressed_B=sum(size.get((r[0], p), 0) for r in m for p in r[6]), merge_duration_sum_s=round(sum(r[7] for r in m) / 1000, 2),
                last_merge_end=str(m[-1][8]) if m else "")
def settle(c, names, t0, timeout=1800):
    last, stable = None, 0
    while time.time() - t0 < timeout:
        time.sleep(1.0)
        nm = c.query(f"select count() from system.merges where database='{DB}'").result_rows[0][0]; st = state(c, names)
        if nm == 0 and st == last: stable += 1
        else: stable = 0
        last = st
        if stable >= 3: break
    return time.time() - t0 - 3.0
def cell(order, view, mode):
    key = (tag, order, view, mode)
    if tuple(map(str, key)) in done_keys(CSV, ["tag", "order", "view", "mode"]): return
    l1, waited, ok = wait_load(4.0, 180)
    perm = RO.real_order(ws, TS)[0] if order == "real" else C.arrival_order(ws.n_req, 1)[0]
    msg_order, newc = ws.message_order(perm); batches = ws.batches(perm); cnew = np.concatenate([[0], np.cumsum(newc)])
    c = LY.ch_client(); c.command(f"create database if not exists {DB}"); names = tables(c, view)
    if mode != "live":
        for n in names: c.command(f"system stop merges {DB}.{n}")
    t_mark = c.query("select toString(now64(6))").result_rows[0][0]
    t0 = time.perf_counter()
    for x, y in batches:
        idx = pa.array(perm[x:y])
        if view == "req": c.insert_arrow(f"{DB}.arr_api", ws.api.take(idx))
        else:
            m0, m1 = int(cnew[x]), int(cnew[y]); tm = ws.msg.take(pa.array(msg_order[m0:m1])); tm = tm.rename_columns(["usr" if q == "user" else q for q in tm.column_names])
            if tm.num_rows: c.insert_arrow(f"{DB}.arr_msg", tm)
            c.insert_arrow(f"{DB}.arr_req", ws.req.take(idx))
    ingest_s = time.perf_counter() - t0; end_load = state(c, names)
    row = dict(tag=tag, order=order, view=view, mode=mode, loadavg_cell_start=l1, load_waited_s=waited, load_ok_lt4=int(ok), requests=len(perm), n_inserts=len(batches), ingest_s=round(ingest_s, 1),
               end_of_load_bytes=end_load[0], end_of_load_parts=end_load[1], loadavg_after_ingest=round(os.getloadavg()[0], 2))
    if mode != "forced":
        if mode == "bg":
            for n in names: c.command(f"system start merges {DB}.{n}")
        t1 = time.time(); row["settle_s"] = round(settle(c, names, t1), 1); st = state(c, names); row["settled_bytes"], row["settled_parts"] = st
        ms = merge_stats(c, names, t_mark, t_mark); row.update({"bg_" + k: v for k, v in ms.items() if k != "last_merge_end"})
    before = state(c, names); t_opt = c.query("select toString(now64(6))").result_rows[0][0]
    pk = Peak(names); pk.start(); lo = os.getloadavg()[0]; t2 = time.perf_counter()
    if mode == "forced":
        for n in names: c.command(f"system start merges {DB}.{n}")   # OPTIMIZE needs merges enabled; it is issued immediately after (background merges may start in between; their cost is in the part_log totals)
    for n in names: c.command(f"optimize table {DB}.{n} final", settings={"alter_sync": 2, "optimize_throw_if_noop": 0, "max_execution_time": 7200})
    opt_s = time.perf_counter() - t2; pk.stop = True; pk.join(); after = state(c, names)
    ms = merge_stats(c, names, t_opt, t_mark)
    row.update(optimize_before_bytes=before[0], optimize_before_parts=before[1], optimize_s=round(opt_s, 2), optimize_after_bytes=after[0], optimize_after_parts=after[1], optimize_peak_bytes_active_plus_inactive=pk.peak,
               loadavg_during_optimize_start=round(lo, 2), loadavg_cell_end=round(os.getloadavg()[0], 2), **{"opt_" + k: v for k, v in ms.items() if k != "last_merge_end"})
    for n in names: c.command(f"drop table if exists {DB}.{n} sync")
    c.close(); append_csv(CSV, row); print(json.dumps(row), flush=True)
for order in a.orders.split(","):
    for view in a.views.split(","):
        for mode in a.modes.split(","): cell(order, view, mode)
print("DONE", tag, flush=True)
