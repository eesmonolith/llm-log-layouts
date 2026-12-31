"""W4(c): ClickHouse with BACKGROUND MERGES ENABLED during a paced replay of an arrival-ordered request stream; on-disk bytes over time.
The harness of rev3-rev5 stops merges during ingest (premerge) and waits afterwards (merged); this script never stops them, so the series shows what a running server holds.
usage: python -I code/eab_rev6/ch_merge_trace.py <workload> <tag> <N> <timekey|sidkey> [--mibps 20] [--batch-mib 4] [--sample-s 2] [--tail-s 600] [--cleanup default|fast] [--out DIR]
  N: slot-model N (eab_arrival.core.arrival_order, SYNTHETIC; N = 300 gives 'all 300 sessions concurrent' for swe_rebench/full3g_v2) or 0 = real timestamp order (needs requests.parquet ts).
  Replay: batches of <= 1000 requests / batch-mib of bodies in arrival order, inserted at <= mibps MiB/s of body bytes (wall clock; 0 = unthrottled). Table = eab.arr_api with ZSTD(3) on every column,
  MergeTree ORDER BY seq (timekey) or (sid, turn) (sidkey), DEFAULT merge settings (cleanup default = old_parts_lifetime 480 s, so inactive parts stay visible; fast = 1 s as in the harness).
  Series (every sample-s): active bytes (system.parts active), inactive bytes (parts already merged away, not yet removed), du of the table's directory (os-level, includes both), active parts, running merges, MiB inserted.
  After the last insert the sampling continues until merges are idle and the part list is stable (or tail-s), then OPTIMIZE FINAL once and a last sample.
Output: <out>/ch_merge_series_<tag>_N<N>_<key>_r<mibps>_<cleanup>.csv and a one-row summary appended to <out>/ch_merge_summary.csv (peak du, peak active, bytes at end of ingest, after settle, after OPTIMIZE FINAL)."""
import argparse, csv, os, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import numpy as np, pyarrow as pa
ap = argparse.ArgumentParser()
ap.add_argument("workload"); ap.add_argument("tag"); ap.add_argument("N", type=int); ap.add_argument("key", choices=["timekey", "sidkey"])
ap.add_argument("--mibps", type=float, default=20.0); ap.add_argument("--batch-mib", type=float, default=4.0); ap.add_argument("--sample-s", type=float, default=2.0)
ap.add_argument("--tail-s", type=float, default=600.0); ap.add_argument("--cleanup", default="default"); ap.add_argument("--out", default=None)
ap.add_argument("--limit-requests", type=int, default=0)
a = ap.parse_args()
from eab_arrival import core as C, layouts as LY  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402
OUT = a.out or os.path.join(C.ROOT, "results", "eab", "rev6", "ch_merge"); os.makedirs(OUT, exist_ok=True)
ws = C.WS(a.workload, a.tag)
perm = RO.real_order(ws)[0] if a.N == 0 else C.arrival_order(ws.n_req, a.N)[0]
if a.limit_requests: perm = perm[:a.limit_requests]
bl = ws.body_len[perm]; MiB = 1 << 20
batches, s0, acc = [], 0, 0
for i, x in enumerate(bl.tolist()):
    if i > s0 and (i - s0 >= 1000 or acc + x > a.batch_mib * MiB): batches.append((s0, i)); s0, acc = i, 0
    acc += x
if s0 < len(bl): batches.append((s0, len(bl)))
c = LY.ch_client(); DB = LY.DB
c.command(f"create database if not exists {DB}")
Z = "CODEC(ZSTD(3))"; T = "arr_api_trace"
c.command(f"drop table if exists {DB}.{T} sync")
order = "(sid, turn)" if a.key == "sidkey" else "(seq)"
seqc = f", seq UInt64 {Z}" if a.key == "timekey" else ""
settings = "SETTINGS " + LY.CH_SET if a.cleanup == "fast" else ""
c.command(f"""create table {DB}.{T} (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}{seqc})
              engine = MergeTree order by {order} {settings}""")
paths = [r[0] for r in c.query(f"select arrayJoin(data_paths) from system.tables where database = '{DB}' and name = '{T}'").result_rows]
def du(ps):
    n = 0
    for p in ps:
        for r, _, fs in os.walk(p):
            for f in fs:
                try: n += os.path.getsize(os.path.join(r, f))
                except OSError: pass
    return n
series, stop, inserted = [], threading.Event(), [0]
t0 = time.time()
def sample():
    cc = LY.ch_client()
    while True:
        q = cc.query(f"""select sumIf(bytes_on_disk, active), sumIf(bytes_on_disk, not active), countIf(active) from system.parts where database = '{DB}' and table = '{T}'""").result_rows[0]
        nm = cc.query(f"select count() from system.merges where database = '{DB}' and table = '{T}'").result_rows[0][0]
        series.append((round(time.time() - t0, 2), round(inserted[0] / MiB, 2), int(q[0] or 0), int(q[1] or 0), du(paths), int(q[2] or 0), int(nm)))
        if stop.is_set(): break
        time.sleep(a.sample_s)
th = threading.Thread(target=sample); th.start()
tb = time.time(); sent = 0
for (i, j) in batches:
    idx = pa.array(perm[i:j]); t = ws.api.take(idx)
    if a.key == "timekey": t = t.append_column("seq", pa.array(np.arange(i, j, dtype=np.uint64)))
    c.insert_arrow(f"{DB}.{T}", t)
    nb = int(bl[i:j].sum()); sent += nb; inserted[0] = sent
    if a.mibps > 0:
        due = tb + sent / (a.mibps * MiB)
        if due > time.time(): time.sleep(due - time.time())
t_end_ingest = time.time() - t0
at_end = series[-1] if series else None
last, stable, ts0 = None, 0, time.time()
cs = LY.ch_client()
while time.time() - ts0 < a.tail_s:
    time.sleep(max(a.sample_s, 2))
    nm = cs.query(f"select count() from system.merges where database = '{DB}' and table = '{T}'").result_rows[0][0]
    st = cs.query(f"select sum(bytes_on_disk), count() from system.parts where database = '{DB}' and table = '{T}' and active").result_rows[0]
    stable = stable + 1 if (nm == 0 and st == last) else 0; last = st
    if stable >= 3: break
t_settled = time.time() - t0
settled_active = int(last[0] or 0) if last else 0
c.command(f"optimize table {DB}.{T} final")
time.sleep(a.sample_s * 2)
stop.set(); th.join()
fin = series[-1]
tag = f"{a.tag}_N{a.N}_{a.key}_r{a.mibps:g}_{a.cleanup}"
with open(os.path.join(OUT, f"ch_merge_series_{tag}.csv"), "w", newline="") as fh:
    w = csv.writer(fh); w.writerow("t_s inserted_MiB active_bytes inactive_bytes du_bytes active_parts running_merges".split()); w.writerows(series)
row = dict(workload=a.workload, tag=a.tag, N=a.N, key=a.key, mibps=a.mibps, cleanup=a.cleanup, requests=len(perm), logical_bytes=int(bl.sum()), n_batches=len(batches),
           ingest_s=round(t_end_ingest, 1), settled_s=round(t_settled, 1), peak_du=max(s[4] for s in series), peak_active=max(s[2] for s in series), peak_parts=max(s[5] for s in series),
           active_at_end_of_ingest=at_end[2] if at_end else "", parts_at_end_of_ingest=at_end[5] if at_end else "", active_settled=settled_active, active_after_optimize=fin[2], du_after_optimize=fin[4])
p = os.path.join(OUT, "ch_merge_summary.csv"); new = not os.path.exists(p)
with open(p, "a", newline="") as fh:
    w = csv.DictWriter(fh, list(row)); 
    if new: w.writeheader()
    w.writerow(row)
c.command(f"drop table if exists {DB}.{T} sync")
print(row)
