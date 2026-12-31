"""E1 / E1b: live merges (merges never stopped) under a paced replay; rewrite bytes, convergence, size trajectory; real vs session ('bulk') order.
One cell = (tag, view, key, cfg, order, mibps). Batches are the harness batches (<= 1000 requests / 4 MiB of bodies) inserted at <= mibps MiB/s of REQUEST-BODY bytes for both views.
Sampled at 1 Hz in a thread: active bytes, inactive bytes, du of the table dirs, tmp_* bytes (merge output in progress), active parts, running merges, inserted MiB, server MemoryTracking and server-tree RSS.
After the last insert: poll every 2 s until no merge runs and (bytes, parts) are unchanged for 3 polls (cap --tail-s), record t_settled / active bytes, then OPTIMIZE FINAL once.
From system.part_log (by table_uuid): merge written bytes (compressed), logical read bytes, compressed input bytes, count, failures, peak merge memory; merges before OPTIMIZE counted as 'live'.
cfg default = ZSTD(3) every column, default blocks; tuned = 128 MiB blocks + ZSTD(3, 27) every column (rev9 tuned); tunedpart = tuned + PARTITION BY toDate(toDateTime(ts)).
usage: EAB10_SLOT=k python -I e1_live.py <tag>[,..] [--views req,msg] [--keys sess,time] [--cfgs default,tuned] [--orders real,bulk] [--mibps 20] [--out e1] [--tail-s 900]"""
import os, sys, argparse, threading, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--views", default="req,msg"); ap.add_argument("--keys", default="sess,time"); ap.add_argument("--cfgs", default="default,tuned")
ap.add_argument("--orders", default="real,bulk"); ap.add_argument("--mibps", type=float, default=20.0); ap.add_argument("--out", default="e1"); ap.add_argument("--tail-s", type=float, default=900.0); ap.add_argument("--sample-s", type=float, default=1.0); a = ap.parse_args()
CFG = {"default": dict(name="default", codec="ZSTD(3)"), "tuned": dict(name="tuned", codec="ZSTD(3, 27)", block_MiB=128),
       "tunedpart": dict(name="tunedpart", codec="ZSTD(3, 27)", block_MiB=128, partition="toDate(toDateTime(ts))")}
start(); LY = patch(); OUT = os.path.join(RES, a.out); RAW = os.path.join(OUT, "raw"); os.makedirs(RAW, exist_ok=True); CSV = os.path.join(OUT, f"e1_summary_slot{SLOT}.csv")


def du_of(paths):
    n = tmp = 0
    for p in paths:
        for r, ds, fs in os.walk(p):
            intmp = os.path.basename(r).startswith("tmp") or "/tmp_" in r
            for f in fs:
                try: sz = os.path.getsize(os.path.join(r, f))
                except OSError: continue
                n += sz; tmp += sz if intmp else 0
    return n, tmp


def cell(W, view, key, cname, order, mibps):
    c = chc(); c.command(f"create database if not exists {DB}")
    names = make_tables(c, view, key, CFG[cname], DB); big = names[0]; uu = table_uuids(c, DB, names)
    paths = [r[0] for r in c.query(f"select arrayJoin(data_paths) from system.tables where database='{DB}' and name in ({','.join(repr(n) for n in names)})").result_rows]
    q = ",".join(f"'{n}'" for n in names)
    perm, msg_order, newc, batches = W.orders[order]; cnew, mseq = order_aux(W, order); bl = W.ws.body_len[perm]
    series = []; stop = threading.Event(); ins = [0]; l0 = loadavg()[0]; rs = RssSampler(); rs.start()
    t0 = time.time()
    def sampler():
        cc = chc()
        while True:
            try:
                r = cc.query(f"select sumIf(bytes_on_disk, active), sumIf(bytes_on_disk, not active), countIf(active) from system.parts where database='{DB}' and table in ({q})").result_rows[0]
                m = cc.query(f"select count() from system.merges where database='{DB}'").result_rows[0][0]
                trk = int(cc.command("select value from system.metrics where metric='MemoryTracking'"))
                d, tmp = du_of(paths)
                series.append((round(time.time() - t0, 2), round(ins[0] / MIB, 2), int(r[0] or 0), int(r[1] or 0), d, tmp, int(r[2] or 0), int(m), trk, rs.cur(), round(loadavg()[0], 2)))
            except Exception as e: series.append((round(time.time() - t0, 2), -1, -1, -1, -1, -1, -1, -1, -1, -1, -1))
            if stop.is_set(): break
            time.sleep(a.sample_s)
    th = threading.Thread(target=sampler, daemon=True); th.start()
    t_ins0 = time.time(); sent = 0; t_start = now(c)
    for (i, j) in batches:
        insert_batch(c, W, order, i, j, view, key, DB, cnew, mseq)
        sent += int(bl[i:j].sum()); ins[0] = sent
        if mibps > 0:
            due = t_ins0 + sent / (mibps * MIB)
            if due > time.time(): time.sleep(due - time.time())
    t_last = time.time() - t0; ingest_s = round(time.time() - t_ins0, 1); pace = round(ingest_s / (sent / (mibps * MIB)), 3) if mibps > 0 else ""
    cs = chc(); last, stable, ts0 = None, 0, time.time(); t_conv_wait = None
    while time.time() - ts0 < a.tail_s:
        time.sleep(2)
        nm = cs.query(f"select count() from system.merges where database='{DB}'").result_rows[0][0]
        st = cs.query(f"select sum(bytes_on_disk), count() from system.parts where active and database='{DB}' and table in ({q})").result_rows[0]
        stable = stable + 1 if (nm == 0 and st == last) else 0; last = st
        if stable >= 3: break
    timed_out = int(time.time() - ts0 >= a.tail_s); t_settled = time.time() - t0; settled_bytes, settled_parts = int(last[0] or 0), int(last[1] or 0)
    t_opt = now(cs); t_opt_wall = time.time() - t0; t1 = time.time()
    for n in names: cs.command(f"optimize table {DB}.{n} final", settings={"alter_sync": 2, "optimize_throw_if_noop": 0, "max_execution_time": 7200})
    optimize_s = round(time.time() - t1, 1); time.sleep(2 * a.sample_s); stop.set(); th.join(); rss_peak, _ = rs.mark(); rs.close()
    fin = cs.query(f"select sum(bytes_on_disk), count() from system.parts where active and database='{DB}' and table in ({q})").result_rows[0]
    pl = partlog_rows(cs, uu); sm = summarize_merges(pl, None, t_opt); sf = summarize_merges(pl, t_opt, None)
    tag = f"{W.tag}_{view}_{key}_{cname}_{order}_r{mibps:g}"
    with open(os.path.join(RAW, f"series_{tag}.csv"), "w", newline="") as fh:
        w = csv.writer(fh); w.writerow("t_s inserted_MiB active_bytes inactive_bytes du_bytes tmp_bytes active_parts running_merges mem_tracking_B rss_B loadavg1".split()); w.writerows(series)
    for r in pl:
        if r[0] == "MergeParts": append_fast(os.path.join(RAW, f"merges_slot{SLOT}.csv"), dict(cell=tag, event_time=str(r[1]), table=r[2], size_in_bytes=r[4], bytes_uncompressed=r[5], read_bytes=r[6], rows=r[8], peak_memory_usage=r[9], duration_ms=r[10], n_from=r[11], error=r[12], live=int(r[1] < t_opt)))
    ser = [s for s in series if s[1] >= 0]
    row = dict(tag=W.tag, view=view, key=key, cfg=cname, order=order, mibps=mibps, requests=len(perm), logical_bytes=int(bl.sum()), n_batches=len(batches), ingest_s=ingest_s, pace_ratio=pace, t_last_insert_s=round(t_last, 1),
               t_settled_s=round(t_settled, 1), settle_timeout=timed_out, settled_bytes=settled_bytes, settled_parts=settled_parts, final_bytes=int(fin[0] or 0), final_parts=int(fin[1] or 0), optimize_s=optimize_s,
               peak_active_B=max(s[2] for s in ser), peak_du_B=max(s[4] for s in ser), peak_tmp_B=max(s[5] for s in ser), peak_parts=max(s[6] for s in ser), peak_running_merges=max(s[7] for s in ser), peak_tracking_B=max(s[8] for s in ser),
               peak_rss_B=rss_peak, loadavg_start=round(l0, 2), loadavg_mean=round(sum(s[10] for s in ser) / len(ser), 2), n_samples=len(ser), cpus=",".join(map(str, sorted(os.sched_getaffinity(0)))) if hasattr(os, "sched_getaffinity") else "",
               **{f"live_{k}": v for k, v in sm.items()}, **{f"fin_{k}": v for k, v in sf.items()})
    # active bytes at the end of ingest (first sample at or after t_last)
    row["active_at_end_of_ingest_B"] = next((s[2] for s in ser if s[0] >= t_last), "")
    append_csv(CSV, row); log(tag, {k: row[k] for k in ("ingest_s", "pace_ratio", "t_settled_s", "settled_bytes", "final_bytes", "live_merge_written_B", "live_failed_merges", "live_merge_peak_B")})
    for n in names: cs.command(f"drop table if exists {DB}.{n} sync")
    c.close(); cs.close()


for tag in a.tags.split(","):
    done = done_keys(CSV, ["tag", "view", "key", "cfg", "order", "mibps"]); W = None
    for view in a.views.split(","):
        for key in a.keys.split(","):
            for cname in a.cfgs.split(","):
                for order in a.orders.split(","):
                    if (tag, view, key, cname, order, f"{a.mibps:g}") in done or (tag, view, key, cname, order, str(a.mibps)) in done: continue
                    W = W or Win(tag, orders=tuple(sorted(set(a.orders.split(",")))))
                    try: cell(W, view, key, cname, order, a.mibps)
                    except Exception as e: log("CELL FAILED", tag, view, key, cname, order, repr(e)[:400]); time.sleep(5)
print("DONE", a.tags, flush=True)
