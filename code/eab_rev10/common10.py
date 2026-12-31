"""rev10 shared harness (Linux VM or laptop): private ClickHouse server per slot with system.part_log / query_log, window loading, table DDL with per-column block variant,
batch cell runner (merges stopped during load, as rev9) and part_log summaries by table_uuid.

Environment (all optional):
  EAB_ROOT       work tree holding processed/eab/<workload>/<tag> (default: repo root)
  EAB10_OUT      output directory (default: <repo>/results/eab/rev10)
  EAB10_SLOT     server slot k: HTTP 58623+10k, TCP 59523+10k, data <EAB_ROOT>/processed/eab/rev10s<k>
  EAB10_MEMGB    max_server_memory_usage in GiB (default 30)
  EAB10_POOL     background_pool_size (default 16); EAB10_POOL_ZERO=1 sets the three number_of_free_entries thresholds to 0 (rev9 setting, needed with a small pool)
Settings of the server are written to <out>/server_<slot>.json by start()."""
from __future__ import annotations
import os, sys, time, csv, json, subprocess, threading, platform
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); REPO = os.path.dirname(CODE)
sys.path.insert(0, CODE); sys.path.insert(0, HERE)
ROOT = os.environ.get("EAB_ROOT") or REPO
os.environ.setdefault("EAB_ROOT", ROOT)
RES = os.environ.get("EAB10_OUT") or os.path.join(REPO, "results", "eab", "rev10")
SLOT = int(os.environ.get("EAB10_SLOT", "0"))
HTTP, TCP = 58623 + 10 * SLOT, 59523 + 10 * SLOT
R10 = os.path.join(ROOT, "processed", "eab", f"rev10s{SLOT}"); CH_DATA = os.path.join(R10, "ch_data"); TMP = os.path.join(R10, "tmp")
MEMGB = float(os.environ.get("EAB10_MEMGB", "30")); POOL = int(os.environ.get("EAB10_POOL", "16")); POOL_ZERO = os.environ.get("EAB10_POOL_ZERO", "0") == "1"
MIB = 1 << 20
WINDOWS = {"d0224": "exgentic", "d0128": "exgentic", "v2d0224": "exgentic", "v2d0503": "exgentic", "v2d0423": "exgentic", "v2d0128": "exgentic", "v2r0125": "exgentic",
           "v2r0412": "exgentic", "v2r0421": "exgentic", "ohs21": "openhands", "ohs22": "openhands", "v2all": "exgentic", "full3g_r4": "swe_agent", "full3g_v2": "swe_rebench"}
INDEP = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]
CH_SET = ("old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_cleanup_delay_period = 1")
if os.environ.get("EAB_CH_PARTS_LIMIT"):
    CH_SET += f", parts_to_delay_insert = {int(os.environ['EAB_CH_PARTS_LIMIT'])}, parts_to_throw_insert = {int(os.environ['EAB_CH_PARTS_LIMIT'])}"
DB = "eab10"


def loadavg(): return os.getloadavg()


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


def append_fast(path, row):
    """append one row to a csv whose columns are fixed by its first row (no rewrite; use for long raw logs)"""
    new = not os.path.exists(path)
    with open(path, "a", newline="") as fh:
        w = csv.DictWriter(fh, list(row), extrasaction="ignore")
        if new: w.writeheader()
        w.writerow(row)


def done_keys(path, cols):
    if not os.path.exists(path): return set()
    return {tuple(r[c] for c in cols) for r in csv.DictReader(open(path))}


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ----------------------------------------------------------------------------------------- server
def config_xml():
    z = "0" if POOL_ZERO else None
    mt = (f"<merge_tree><number_of_free_entries_in_pool_to_execute_mutation>0</number_of_free_entries_in_pool_to_execute_mutation>"
          f"<number_of_free_entries_in_pool_to_lower_max_size_of_merge>0</number_of_free_entries_in_pool_to_lower_max_size_of_merge>"
          f"<number_of_free_entries_in_pool_to_execute_optimize_entire_partition>0</number_of_free_entries_in_pool_to_execute_optimize_entire_partition></merge_tree>") if POOL_ZERO else ""
    ratio = "<background_merges_mutations_concurrency_ratio>1</background_merges_mutations_concurrency_ratio>" if POOL_ZERO else ""
    return f"""<clickhouse>
    <part_log><database>system</database><table>part_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></part_log>
    <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></query_log>
    <timezone>UTC</timezone>
    <max_server_memory_usage>{int(MEMGB * (1 << 30))}</max_server_memory_usage>
    <background_pool_size>{POOL}</background_pool_size>
    {ratio}{mt}
    <send_crash_reports><enabled>false</enabled></send_crash_reports>
    <profiles><default/></profiles><quotas><default/></quotas>
    <users><default><profile>default</profile><quota>default</quota><password></password><networks><ip>127.0.0.1</ip></networks><access_management>1</access_management></default></users>
</clickhouse>"""


def ch_up():
    import urllib.request
    try: return urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/ping", timeout=2).read().strip() == b"Ok."
    except Exception: return False


def server_pid():
    p = os.path.join(R10, "server.pid")
    return int(open(p).read()) if os.path.exists(p) else None


def start(fresh=False):
    import shutil
    if fresh and not ch_up(): shutil.rmtree(R10, ignore_errors=True)
    os.makedirs(CH_DATA, exist_ok=True); os.makedirs(TMP, exist_ok=True); os.makedirs(RES, exist_ok=True)
    cfg = os.path.join(R10, "config.xml"); open(cfg, "w").write(config_xml())
    if not ch_up():
        with open(os.path.join(R10, "ch_stdout.log"), "a") as fh:
            pr = subprocess.Popen(["clickhouse", "server", f"--config-file={cfg}", "--", f"--path={CH_DATA}/", f"--http_port={HTTP}", f"--tcp_port={TCP}", "--mysql_port=", "--postgresql_port=",
                                   "--listen_host=127.0.0.1", f"--logger.log={CH_DATA}/ch.log", f"--logger.errorlog={CH_DATA}/ch.err.log", "--logger.level=warning", "--logger.console=0"],
                                  cwd=CH_DATA, stdout=fh, stderr=subprocess.STDOUT, start_new_session=True)
        open(os.path.join(R10, "server.pid"), "w").write(str(pr.pid))
        for _ in range(240):
            if ch_up(): break
            time.sleep(0.5)
    assert ch_up(), "clickhouse did not start"
    c = chc(); v = c.command("select version()"); lim = c.command("select value from system.server_settings where name='max_server_memory_usage'")
    pool = c.command("select value from system.server_settings where name='background_pool_size'"); c.close()
    d = dict(slot=SLOT, http=HTTP, version=v, max_server_memory_usage=lim, background_pool_size=pool, pool_zero_thresholds=POOL_ZERO, cpus_allowed=sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
             started=time.strftime("%Y-%m-%d %H:%M:%S %Z"))
    json.dump(d, open(os.path.join(RES, f"server_slot{SLOT}.json"), "w"), indent=1); return d


def stop():
    pid = server_pid()
    subprocess.run(["pkill", "-f", "--", f"--http_port={HTTP} "], capture_output=True)
    for _ in range(60):
        if not ch_up(): break
        time.sleep(0.5)


def chc():
    import clickhouse_connect
    return clickhouse_connect.get_client(host="127.0.0.1", port=HTTP, username="default", send_receive_timeout=7200, compress=False, settings={"max_memory_usage": 24_000_000_000})


def patch():
    """point the rev3-rev6 harness at this slot's server and scratch"""
    from eab_arrival import layouts as LY
    LY.SCRATCH = TMP; LY.ch_client = chc; LY.DB = DB
    c = chc(); dp = c.query("select path from system.disks limit 1").result_rows[0][0]; c.close()
    assert f"rev10s{SLOT}" in dp, f"not my server: {dp}"
    return LY


class RssSampler(threading.Thread):
    """samples RSS of the server process and the server memory tracker (system.metrics MemoryTracking) every `dt` s; marks reset the running maxima"""
    def __init__(self, dt=0.25):
        super().__init__(daemon=True); import psutil
        self.p = psutil.Process(server_pid()); self.dt = dt; self.stop_ = False; self.rss = 0; self.trk = 0; self.c = chc(); self.n = 0
    def run(self):
        k = 0
        while not self.stop_:
            self.rss = max(self.rss, self.cur())
            if k % 4 == 0:
                try: self.trk = max(self.trk, int(self.c.command("select value from system.metrics where metric='MemoryTracking'")))
                except Exception: pass
            k += 1; time.sleep(self.dt)
    def cur(self):
        """RSS of the server tree (clickhouse forks a watchdog parent and the real server as its child)"""
        try: return sum(q.memory_info().rss for q in [self.p] + self.p.children(recursive=True))
        except Exception: return 0
    def hwm(self):
        """kernel peak RSS (VmHWM) summed over the server tree; 0 if unavailable"""
        tot = 0
        try:
            for q in [self.p] + self.p.children(recursive=True):
                for l in open(f"/proc/{q.pid}/status"):
                    if l.startswith("VmHWM:"): tot += int(l.split()[1]) * 1024
        except Exception: return 0
        return tot
    def reset_hwm(self):
        try:
            for q in [self.p] + self.p.children(recursive=True): open(f"/proc/{q.pid}/clear_refs", "w").write("5")
        except Exception: pass
    def mark(self):
        r = (max(self.rss, self.hwm()), self.trk); self.reset_hwm(); self.rss = self.cur(); self.trk = 0
        return r
    def close(self): self.stop_ = True


# ----------------------------------------------------------------------------------------- windows
class Win:
    """one staged window with its arrival orders. order 'real' = calls.parquet timestamps, 'bulk' = session order, or any perm via add_order"""
    def __init__(self, tag, orders=("bulk", "real")):
        import numpy as np, pyarrow.parquet as pq
        from eab_arrival import core as C
        from eab_rev4 import realorder as RO
        self.np, self.C, self.RO = np, C, RO
        self.tag = tag; self.ws = C.WS(WINDOWS[tag], tag)
        cp = os.path.join(self.ws.d, "calls.parquet")
        self.TS = np.asarray(pq.read_table(cp, columns=["ts"]).column("ts").to_numpy(), dtype=np.float64) if os.path.exists(cp) else None   # synthetic-timestamp workloads (SWE-*) have none
        self.orders = {}
        for o in orders:
            self.add_order(o, RO.real_order(self.ws, self.TS)[0] if o == "real" else C.arrival_order(self.ws.n_req, 1)[0])
    def add_order(self, name, perm):
        mo, newc = self.ws.message_order(perm); self.orders[name] = (perm, mo, newc, self.ws.batches(perm))


# ----------------------------------------------------------------------------------------- DDL
BIG = {"req": "body", "msg": "content"}


def make_tables(c, view, key, cfg, DBN=DB, names_extra=""):
    """cfg: codec (all columns, default 'ZSTD(3)'), block_MiB (table-level min=max_compress_block_size), big_codec / big_block_MiB (only body / content column, column-level SETTINGS), partition (expr or ''), set (extra MergeTree settings)."""
    codec = cfg.get("codec") or "ZSTD(3)"; Z = f"CODEC({codec})"
    S = CH_SET + (", " + cfg["set"] if cfg.get("set") else "")
    if cfg.get("block_MiB"): B = int(cfg["block_MiB"] * MIB); S += f", min_compress_block_size = {B}, max_compress_block_size = {B}"
    P = f"PARTITION BY {cfg['partition']}" if cfg.get("partition") else ""
    def col(name, typ, big=False):
        if big and (cfg.get("big_codec") or cfg.get("big_block_MiB")):
            cz = f"CODEC({cfg.get('big_codec') or codec})"; st = ""
            if cfg.get("big_block_MiB"): b = int(cfg["big_block_MiB"] * MIB); st = f" SETTINGS (min_compress_block_size = {b}, max_compress_block_size = {b})"
            return f"{name} {typ} {cz}{st}"
        return f"{name} {typ} {Z}"
    seq = f", {col('seq', 'UInt64')}" if key == "time" else ""
    if cfg.get("extra_cols"): seq += "".join(f", {col(n, t_)}" for n, t_ in cfg["extra_cols"])
    for t in ("arr_api", "arr_msg", "arr_req"): c.command(f"drop table if exists {DBN}.{t} sync")
    if view == "req":
        o = cfg.get("order_by") or ("(sid, turn)" if key == "sess" else "(seq)")
        c.command(f"create table {DBN}.arr_api ({col('sid','String')}, {col('turn','Int32')}, {col('tenant','Nullable(String)')}, {col('ts','Float64')}, {col('tokens','Int64')}, {col('body','String',True)}{seq}) "
                  f"engine = MergeTree {P} order by {o} SETTINGS {S}"); return ["arr_api"]
    om, orr = ("(sid, ord)", "(sid, turn)") if key == "sess" else ("(seq)", "(seq)")
    c.command(f"create table {DBN}.arr_msg ({col('sid','String')}, {col('ord','Int32')}, {col('parent','Int32')}, {col('role','LowCardinality(String)')}, {col('content','Nullable(String)',True)}, "
              f"{col('tool_name','Nullable(String)')}, {col('tokens','Int64')}, {col('ts','Float64')}, {col('usr','String')}, {col('extra','Nullable(String)')}{seq}) engine = MergeTree {P} order by {om} SETTINGS {S}")
    c.command(f"create table {DBN}.arr_req ({col('sid','String')}, {col('turn','Int32')}, {col('ts','Float64')}, {col('tokens','Int64')}, {col('ords','Array(Int32)')}{seq}) engine = MergeTree {P} order by {orr} SETTINGS {S}")
    return ["arr_msg", "arr_req"]


def insert_batch(c, W, order, a, b, view, key, DBN=DB, cnew=None, mseq=None):
    import pyarrow as pa, numpy as np
    ws = W.ws; perm, msg_order, newc, _ = W.orders[order]; idx = pa.array(perm[a:b])
    if view == "req":
        t = ws.api.take(idx)
        if key == "time": t = t.append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
        for n_, f_ in (getattr(W, "extra", None) or {}).items(): t = t.append_column(n_, pa.array(f_(perm[a:b])))
        c.insert_arrow(f"{DBN}.arr_api", t)
    else:
        m0, m1 = int(cnew[a]), int(cnew[b]); tm = ws.msg.take(pa.array(msg_order[m0:m1])); tm = tm.rename_columns(["usr" if x == "user" else x for x in tm.column_names]); tr = ws.req.take(idx)
        if key == "time":
            tm = tm.append_column("seq", pa.array(mseq[m0:m1])); tr = tr.append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
        if tm.num_rows: c.insert_arrow(f"{DBN}.arr_msg", tm)
        c.insert_arrow(f"{DBN}.arr_req", tr)


def order_aux(W, order):
    import numpy as np
    perm, msg_order, newc, batches = W.orders[order]; cnew = np.concatenate([[0], np.cumsum(newc)])
    return cnew, np.repeat(np.arange(len(perm), dtype=np.uint64), newc)


# ----------------------------------------------------------------------------------------- measurements
def parts_state(c, DBN, names, spread_tbl):
    q = ",".join(f"'{n}'" for n in names)
    r = c.query(f"select sum(bytes_on_disk), count(), uniqExact(partition), max(bytes_on_disk), min(bytes_on_disk), sum(data_uncompressed_bytes), sum(rows), quantile(0.5)(bytes_on_disk) from system.parts "
                f"where active and database='{DBN}' and table in ({q})").result_rows[0]
    out = dict(bytes=int(r[0] or 0), parts=int(r[1] or 0), partitions=int(r[2] or 0), max_part_B=int(r[3] or 0), min_part_B=int(r[4] or 0), uncompressed_B=int(r[5] or 0), rows=int(r[6] or 0), p50_part_B=int(r[7] or 0))
    sp = c.query(f"select quantile(0.5)(n), max(n), avg(n), count() from (select sid, uniqExact(_part) n from {DBN}.{spread_tbl} group by sid)").result_rows[0]
    out.update(spread_p50=float(sp[0]), spread_max=int(sp[1]), spread_mean=round(float(sp[2]), 3), n_sessions=int(sp[3]))
    return out


def part_sizes(c, DBN, names):
    q = ",".join(f"'{n}'" for n in names)
    return c.query(f"select table, name, rows, bytes_on_disk, data_uncompressed_bytes from system.parts where active and database='{DBN}' and table in ({q}) order by table, min_block_number").result_rows


def settle(c, DBN, names, timeout=900, poll=2.0):
    t0 = time.time(); last, stable = None, 0; q = ",".join(f"'{n}'" for n in names); to = False
    while True:
        if time.time() - t0 > timeout: to = True; break
        time.sleep(poll)
        nm = c.query(f"select count() from system.merges where database='{DBN}'").result_rows[0][0]
        b = c.query(f"select sum(bytes_on_disk), count() from system.parts where active and database='{DBN}' and table in ({q})").result_rows[0]
        st = (int(b[0] or 0), int(b[1] or 0))
        stable = stable + 1 if (nm == 0 and st == last) else 0; last = st
        if stable >= 3: break
    return round(time.time() - t0 - 3 * poll, 1), to


def now(c): return c.query("select now64(6)").result_rows[0][0]


def table_uuids(c, DBN, names):
    return {n: str(u) for n, u in c.query(f"select name, uuid from system.tables where database='{DBN}' and name in ({','.join(repr(n) for n in names)})").result_rows}


MERGE_FIELDS = ("event_type", "event_time_microseconds", "table", "part_name", "size_in_bytes", "bytes_uncompressed", "read_bytes", "read_rows", "rows", "peak_memory_usage", "duration_ms", "length(merged_from)", "error", "merge_algorithm")


def partlog_rows(c, uuids):
    c.command("system flush logs")
    u = ",".join(f"toUUID('{x}')" for x in uuids.values())
    return c.query(f"select event_type, event_time_microseconds, table, part_name, size_in_bytes, bytes_uncompressed, read_bytes, read_rows, rows, peak_memory_usage, duration_ms, length(merged_from), error, merge_algorithm, merged_from "
                   f"from system.part_log where table_uuid in ({u}) and event_type in ('NewPart','MergeParts') order by event_time_microseconds").result_rows


def summarize_merges(rows, t_lo=None, t_hi=None):
    """rows from partlog_rows; merges with event time in [t_lo, t_hi) (datetime64 values). Failed merges (error != 0) are counted but excluded from sums."""
    size = {(r[2], r[3]): r[4] for r in rows if r[0] in ("NewPart", "MergeParts") and r[12] == 0}
    ins = [r for r in rows if r[0] == "NewPart" and r[12] == 0 and (t_lo is None or r[1] >= t_lo) and (t_hi is None or r[1] < t_hi)]
    m = [r for r in rows if r[0] == "MergeParts" and (t_lo is None or r[1] >= t_lo) and (t_hi is None or r[1] < t_hi)]
    ok = [r for r in m if r[12] == 0]; bad = [r for r in m if r[12] != 0]
    return dict(n_merges=len(ok), failed_merges=len(bad), merge_peak_B=max([r[9] for r in ok], default=0), merge_peak_failed_B=max([r[9] for r in bad], default=0),
                merge_written_B=sum(r[4] for r in ok), merge_written_uncompressed_B=sum(r[5] for r in ok), merge_read_logical_B=sum(r[6] for r in ok),
                merge_read_compressed_B=sum(size.get((r[2], p), 0) for r in ok for p in r[14]), merge_duration_sum_s=round(sum(r[10] for r in ok) / 1000, 2),
                inserted_B=sum(r[4] for r in ins), inserted_uncompressed_B=sum(r[5] for r in ins), n_inserts=len(ins))


def run_cell(LY, W, order, view, key, cfg, csv_path, extra, tables_dir=None, DBN=DB, settle_timeout=900, keep=False):
    """batch cell: merges stopped during the load (premerge), released (merged, settled), OPTIMIZE FINAL (final). One CSV row per state; part_log summaries by table_uuid; peak RSS per phase;
    per-merge rows go to <csv_path stem>_merges.csv and part sizes per state to <stem>_parts.csv (cell key columns first)."""
    ws = W.ws; perm, msg_order, newc, batches = W.orders[order]; cnew, mseq = order_aux(W, order)
    l0 = loadavg()[0]; c = chc(); c.command(f"create database if not exists {DBN}")
    names = make_tables(c, view, key, cfg, DBN); big = names[0]
    uu = table_uuids(c, DBN, names)
    for n in names: c.command(f"system stop merges {DBN}.{n}")
    rs = RssSampler(); rs.start(); idle_rss = rs.cur(); rs.reset_hwm()
    t_start = now(c)
    t0 = time.perf_counter()
    for a, b in batches: insert_batch(c, W, order, a, b, view, key, DBN, cnew, mseq)
    ingest = round(time.perf_counter() - t0, 1); rss_load, trk_load = rs.mark()
    cellkey = dict(tag=W.tag, view=view, order=order, key=key, **{k: ("" if v is None else v) for k, v in cfg.items() if k != "name"}, cfg_name=cfg.get("name", ""))
    base = dict(cellkey, ingest_s=ingest, n_inserts=len(batches), requests=len(perm), loadavg_start=round(l0, 2), idle_rss_B=idle_rss, **extra)
    rows = []; stem = os.path.splitext(csv_path)[0]
    def rec(st, **kw):
        r = dict(base, state=st, loadavg_now=round(loadavg()[0], 2), time=time.strftime("%H:%M:%S"), **parts_state(c, DBN, names, big), **kw); rows.append(r); append_csv(csv_path, r)
        for (tb, nm, rw, bd, du) in part_sizes(c, DBN, names): append_fast(stem + "_parts.csv", dict(tag=W.tag, view=view, order=order, key=key, cfg_name=cfg.get("name", ""), state=st, table=tb, part=nm, rows=rw, bytes_on_disk=bd, uncompressed=du))
    rec("premerge", rss_load_B=rss_load, trk_load_B=trk_load)
    t_rel = now(c)
    for n in names: c.command(f"system start merges {DBN}.{n}")
    w, to = settle(c, DBN, names, settle_timeout); rss_m, trk_m = rs.mark(); rec("merged", settle_s=w, settle_timeout=int(to), rss_merge_B=rss_m, trk_merge_B=trk_m)
    t_opt = now(c); t1 = time.perf_counter()
    for n in names: c.command(f"optimize table {DBN}.{n} final", settings={"alter_sync": 2, "optimize_throw_if_noop": 0, "max_execution_time": 7200})
    optimize_s = round(time.perf_counter() - t1, 1); rss_f, trk_f = rs.mark(); t_end = now(c)
    pl = partlog_rows(c, uu)
    sm_bg = summarize_merges(pl, t_rel, t_opt); sm_fin = summarize_merges(pl, t_opt, None); sm_all = summarize_merges(pl)
    fr = rec("final", optimize_s=optimize_s, rss_final_B=rss_f, trk_final_B=trk_f, **{f"bg_{k}": v for k, v in sm_bg.items()}, **{f"fin_{k}": v for k, v in sm_fin.items()}, merge_peak_all_B=sm_all["merge_peak_B"], failed_all=sm_all["failed_merges"])
    for r in pl:
        if r[0] == "MergeParts":
            ph = "bg" if t_rel <= r[1] < t_opt else ("final" if r[1] >= t_opt else "load")
            append_fast(stem + "_merges.csv", dict(tag=W.tag, view=view, order=order, key=key, cfg_name=cfg.get("name", ""), phase=ph, table=r[2], event_time=str(r[1]), size_in_bytes=r[4], bytes_uncompressed=r[5], read_bytes=r[6],
                                                  read_rows=r[7], rows=r[8], peak_memory_usage=r[9], duration_ms=r[10], n_from=r[11], error=r[12], algo=r[13]))
    rs.close()
    if not keep:
        for n in names: c.command(f"drop table if exists {DBN}.{n} sync")
    c.close()
    return rows


def env_json(path, extra=None):
    import psutil
    sh = lambda *a: subprocess.run(list(a), capture_output=True, text=True).stdout.strip()
    d = dict(date=time.strftime("%Y-%m-%d %H:%M:%S %Z"), machine=platform.platform(), cpu=(sh("lscpu").split("Model name:")[1].split("\n")[0].strip() if sys.platform.startswith("linux") else sh("sysctl", "-n", "machdep.cpu.brand_string")),
             ncpu=os.cpu_count(), mem_bytes=psutil.virtual_memory().total, python=platform.python_version(), clickhouse=sh("clickhouse", "--version"), loadavg=os.getloadavg(),
             kernel=sh("uname", "-r"), disk=sh("df", "-h", "/"), **(extra or {}))
    try:
        import zstandard, duckdb, pyarrow, numpy
        d.update(zstandard=zstandard.__version__, duckdb=duckdb.__version__, pyarrow=pyarrow.__version__, numpy=numpy.__version__)
    except Exception: pass
    json.dump(d, open(path, "w"), indent=1); return d


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "start": print(start(fresh="--fresh" in sys.argv))
    elif cmd == "stop": stop(); print("stopped", not ch_up())
    elif cmd == "status": print("ch", ch_up())
    elif cmd == "env": print(env_json(sys.argv[2]))
