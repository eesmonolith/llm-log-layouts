"""rev9 helpers: csv append/resume, load gate, window loading and a parameterised ClickHouse cell runner (bytes only).
Cell = one fresh table set (view in {req, msg}), key in {sess, time}, codec, compress block, optional PARTITION BY expression and part-size cap,
inserted in arrival batches of <=1000 requests / 4 MiB of API bodies (eab_arrival.layouts batches, as rev7), merges stopped during the load (premerge state),
then merges started and settled (bg-merged state), then OPTIMIZE FINAL. Per state: bytes_on_disk, active parts, parts per partition, and the per-session spread
(number of distinct parts holding rows of a session, over sessions) from the _part virtual column of the big table (arr_api / arr_msg)."""
import os, sys, time, csv, json
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); ROOT = os.path.dirname(CODE)
sys.path.insert(0, CODE); sys.path.insert(0, HERE)
RES = os.path.join(ROOT, "results", "eab", "rev9")
WINDOWS = {"d0224": "exgentic", "d0128": "exgentic", "v2d0224": "exgentic", "v2d0503": "exgentic", "v2d0423": "exgentic", "v2d0128": "exgentic", "v2r0125": "exgentic",
           "v2r0412": "exgentic", "v2r0421": "exgentic", "ohs21": "openhands", "ohs22": "openhands"}
INDEP = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]
MIB = 1 << 20
PARTS = {"none": "", "day": "toDate(toDateTime(ts))", "hour": "toStartOfHour(toDateTime(ts))", "q15": "toStartOfFifteenMinutes(toDateTime(ts))"}

def append_csv(path, row):
    old = list(csv.DictReader(open(path))) if os.path.exists(path) else []
    keys = list(old[0].keys()) if old else []
    for k in row:
        if k not in keys: keys.append(k)
    if old and set(keys) != set(old[0].keys()):
        with open(path, "w", newline="") as fh:
            w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(old); w.writerow(row)
    else:
        with open(path, "a", newline="") as fh:
            w = csv.DictWriter(fh, keys, restval="", extrasaction="ignore")
            if not old: w.writeheader()
            w.writerow(row)

def done_keys(path, cols):
    if not os.path.exists(path): return set()
    return {tuple(r[c] for c in cols) for r in csv.DictReader(open(path))}

def wait_load(limit=4.0, max_wait=20):
    t0 = time.time()
    while True:
        l1 = os.getloadavg()[0]
        if l1 < limit or time.time() - t0 > max_wait: return round(l1, 2)
        time.sleep(5)

class Win:
    """one staged window with its two arrival orders"""
    def __init__(self, tag):
        import numpy as np, pyarrow.parquet as pq
        from eab_arrival import core as C
        from eab_rev4 import realorder as RO
        self.tag = tag; self.C = C; self.ws = C.WS(WINDOWS[tag], tag)
        TS = np.asarray(pq.read_table(os.path.join(self.ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
        self.orders = {}
        for o in ("bulk", "real"):
            perm = RO.real_order(self.ws, TS)[0] if o == "real" else C.arrival_order(self.ws.n_req, 1)[0]
            mo, newc = self.ws.message_order(perm)
            self.orders[o] = (perm, mo, newc, self.ws.batches(perm))

def make_tables(c, DB, view, key, codec, block_MiB, part, cap_MiB, CH_SET):
    Z = f"CODEC({codec})" if codec else ""
    S = CH_SET
    if block_MiB: B = int(block_MiB * MIB); S += f", min_compress_block_size = {B}, max_compress_block_size = {B}"
    if cap_MiB: S += f", max_bytes_to_merge_at_max_space_in_pool = {int(cap_MiB * MIB)}"
    P = f"PARTITION BY {PARTS[part]}" if PARTS[part] else ""
    seq = f", seq UInt64 {Z}" if key == "time" else ""
    for t in ("arr_api", "arr_msg", "arr_req"): c.command(f"drop table if exists {DB}.{t} sync")
    if view == "req":
        o = "(sid, turn)" if key == "sess" else "(seq)"
        c.command(f"""create table {DB}.arr_api (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}{seq})
                      engine = MergeTree {P} order by {o} SETTINGS {S}"""); return ["arr_api"]
    om, orr = ("(sid, ord)", "(sid, turn)") if key == "sess" else ("(seq)", "(seq)")
    c.command(f"""create table {DB}.arr_msg (sid String {Z}, ord Int32 {Z}, parent Int32 {Z}, role LowCardinality(String) {Z}, content Nullable(String) {Z}, tool_name Nullable(String) {Z},
                  tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z}{seq}) engine = MergeTree {P} order by {om} SETTINGS {S}""")
    c.command(f"""create table {DB}.arr_req (sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z}, ords Array(Int32) {Z}{seq}) engine = MergeTree {P} order by {orr} SETTINGS {S}""")
    return ["arr_msg", "arr_req"]

def state(c, DB, names, spread_tbl):
    q = ",".join(f"'{n}'" for n in names)
    r = c.query(f"select sum(bytes_on_disk), count(), uniqExact(partition), max(bytes_on_disk), min(bytes_on_disk) from system.parts where active and database='{DB}' and table in ({q})").result_rows[0]
    out = dict(bytes=int(r[0] or 0), parts=int(r[1] or 0), partitions=int(r[2] or 0), max_part_B=int(r[3] or 0), min_part_B=int(r[4] or 0))
    sp = c.query(f"select quantile(0.5)(n), quantile(0.95)(n), max(n), avg(n), count() from (select sid, uniqExact(_part) n from {DB}.{spread_tbl} group by sid)").result_rows[0]
    out.update(spread_p50=float(sp[0]), spread_p95=float(sp[1]), spread_max=int(sp[2]), spread_mean=round(float(sp[3]), 3), n_sessions=int(sp[4]))
    pb = c.query(f"select count(), avg(bytes_on_disk) from system.parts where active and database='{DB}' and table='{spread_tbl}'").result_rows[0]
    out.update(big_table_parts=int(pb[0]), big_table_mean_part_B=int(pb[1] or 0))
    return out

def settle(c, DB, names, timeout=1800):
    t0 = time.time(); last, stable = None, 0
    q = ",".join(f"'{n}'" for n in names)
    while time.time() - t0 < timeout:
        time.sleep(2.0)
        nm = c.query(f"select count() from system.merges where database='{DB}'").result_rows[0][0]
        b = c.query(f"select sum(bytes_on_disk), count() from system.parts where active and database='{DB}' and table in ({q})").result_rows[0]
        st = (int(b[0] or 0), int(b[1] or 0))
        if nm == 0 and st == last: stable += 1
        else: stable = 0
        last = st
        if stable >= 3: break
    return round(time.time() - t0 - 6.0, 1)

def run_cell(LY, W, order, view, key, codec, block_MiB, part, cap_MiB, csv_path, extra, DB=os.environ.get("EAB9_DB", "eab9")):
    import numpy as np, pyarrow as pa
    ws = W.ws; perm, msg_order, newc, batches = W.orders[order]; cnew = np.concatenate([[0], np.cumsum(newc)])
    mseq = np.repeat(np.arange(len(perm), dtype=np.uint64), newc)
    l0 = wait_load()
    c = LY.ch_client(); c.command(f"create database if not exists {DB}")
    names = make_tables(c, DB, view, key, codec, block_MiB, part, cap_MiB, LY.CH_SET); big = names[0]
    for n in names: c.command(f"system stop merges {DB}.{n}")
    t0 = time.perf_counter()
    for a, b in batches:
        idx = pa.array(perm[a:b])
        if view == "req":
            t = ws.api.take(idx)
            if key == "time": t = t.append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
            c.insert_arrow(f"{DB}.arr_api", t)
        else:
            m0, m1 = int(cnew[a]), int(cnew[b]); tm = ws.msg.take(pa.array(msg_order[m0:m1])); tm = tm.rename_columns(["usr" if x == "user" else x for x in tm.column_names]); tr = ws.req.take(idx)
            if key == "time":
                tm = tm.append_column("seq", pa.array(mseq[m0:m1])); tr = tr.append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
            if tm.num_rows: c.insert_arrow(f"{DB}.arr_msg", tm)
            c.insert_arrow(f"{DB}.arr_req", tr)
    ingest = round(time.perf_counter() - t0, 1)
    base = dict(tag=W.tag, view=view, order=order, key=key, codec=codec or "ZSTD(3)-default" , block_MiB=block_MiB or "default", partition=part, cap_MiB=cap_MiB or "default",
                loadavg_start=l0, ingest_s=ingest, n_inserts=len(batches), requests=len(perm), **extra)
    rows = []
    def rec(st, **kw):
        r = dict(base, state=st, loadavg_now=round(os.getloadavg()[0], 2), time=time.strftime("%H:%M:%S"), **state(c, DB, names, big), **kw); rows.append(r); append_csv(csv_path, r)
    rec("premerge")
    for n in names: c.command(f"system start merges {DB}.{n}")
    w = settle(c, DB, names); rec("merged", settle_s=w)
    t1 = time.perf_counter()
    for n in names: c.command(f"optimize table {DB}.{n} final", settings={"alter_sync": 2, "optimize_throw_if_noop": 0, "max_execution_time": 7200})
    rec("final", optimize_s=round(time.perf_counter() - t1, 1))
    for n in names: c.command(f"drop table if exists {DB}.{n} sync")
    c.close()
    return rows
