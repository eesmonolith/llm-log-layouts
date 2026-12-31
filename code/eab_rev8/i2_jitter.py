"""rev8 item 2 (W2/Q4): timestamp-jitter sensitivity. Per-request timestamps (calls.parquet.ts, the span time used for the real-order replay in rev7) are perturbed by an
independent U(-J, J) draw (J = 1, 10, 60 s; seeds 0..2); within each session the perturbed values are sorted so that the turn order (a prefix property of the request view) is kept.
The arrival order is re-derived (rev4 realorder.real_order) and, for each perturbation:
  * in-scope fraction of re-sent bytes (same definition as eab_arrival/mech_scope.py: z2M, pq16, tk_hard, tk_soft, chb),
  * stored bytes: request view zstd-3 default stream (2 MiB window), request view Parquet 16 MiB files (DuckDB, same settings as layouts.parquet_sizes),
    message view ClickHouse time key after OPTIMIZE FINAL (arr_msg + arr_req, same DDL and batching as layouts.ch_run, private server).
J = 0 is the unperturbed baseline (must equal rev7 matrix_all.csv).
usage: python -I code/eab_rev8/i2_jitter.py <tag> [--J 1,10,60] [--seeds 0,1,2]"""
from __future__ import annotations
import argparse, os, sys, time, json, shutil
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
import os as _o, sys as _s; _s.path.insert(0, _o.path.dirname(_o.path.abspath(__file__)))
from common8 import *
import env8
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--J", default="1,10,60"); ap.add_argument("--seeds", default="0,1,2"); a = ap.parse_args()
LY, PG = env8.patch()
from eab_arrival import core as C
from eab_rev4 import realorder as RO
OUT = os.path.join(RES, "i2_jitter"); os.makedirs(os.path.join(OUT, "raw"), exist_ok=True)
CSV = os.path.join(OUT, "jitter_rows.csv")
tag = a.tag; wl = WINDOWS[tag]
ws = C.WS(wl, tag); S = len(ws.sids)
TS0 = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
mj, _, _ = ws.mj(); mlen = np.array([len(m.encode("utf-8")) for m in mj], dtype=np.int64)
hdr = np.array([28 + len(ws.sids[s]) + len(str(t)) for s, t in zip(ws.req_sess.tolist(), ws.req_turn.tolist())])
line = ws.body_len + hdr
MIB = 1 << 20
def jitter(J, seed):
    if J == 0: return TS0.copy()
    rng = np.random.default_rng(1_000_003 * seed + int(J)); ts = TS0 + rng.uniform(-J, J, size=len(TS0))
    for s in range(S):
        x, y = int(ws.off[s]), int(ws.off[s + 1])
        if y - x > 1: ts[x:y] = np.sort(ts[x:y])
    return ts
def scope(perm):
    base = np.concatenate([[0], np.cumsum(line[perm])])[:-1]
    p16 = np.zeros(len(perm), dtype=np.int32); p128 = np.zeros(len(perm), dtype=np.int32)
    for arr, F in ((p16, 16), (p128, 128)):
        for k, (x, y) in enumerate(ws.partitions(perm, F * MIB)): arr[x:y] = k
    bt = np.zeros(len(perm), dtype=np.int32)
    for k, (x, y) in enumerate(ws.batches(perm)): bt[x:y] = k
    nm = len(mlen); LP = np.full(nm, -1.0); L16 = np.full(nm, -1, dtype=np.int32); LB = np.full(nm, -1, dtype=np.int32)
    acc = dict(R=0.0, z2M=0.0, pq16=0.0, chb=0.0, tk_hard=0.0, tk_soft=0.0)
    for i, r in enumerate(perm.tolist()):
        s = int(ws.req_sess[r]); o = np.asarray(ws.ords[r], dtype=np.int64); ix = ws.moff[s] + o; ln = mlen[ix]
        st = 1 + np.cumsum(ln + 1) - (ln + 1); pos = base[i] + hdr[r] + st; last = LP[ix]; m = last >= 0
        if m.any():
            w_ = ln[m]; d = pos[m] - last[m]; acc["R"] += float(w_.sum()); w2 = d <= (1 << 21)
            acc["z2M"] += float(w_[w2].sum()); acc["pq16"] += float(w_[w2 & (L16[ix][m] == p16[i])].sum()); acc["chb"] += float(w_[LB[ix][m] == bt[i]].sum())
            acc["tk_hard"] += float(w_[d <= MIB].sum()); acc["tk_soft"] += float((w_ * np.clip(1 - d / MIB, 0, 1)).sum())
        LP[ix] = pos; L16[ix] = p16[i]; LB[ix] = bt[i]
    return {"inscope_" + k: v / acc["R"] for k, v in acc.items() if k != "R"}
def pq_api(perm, name):
    d = os.path.join(env8.TMP, name); shutil.rmtree(d, ignore_errors=True); os.makedirs(d); con = LY._duck(); n = 0; tot = 0
    for i, (x, y) in enumerate(ws.partitions(perm, 16 * MIB)):
        p = os.path.join(d, f"api_{i}.parquet"); con.register("t", ws.api.take(pa.array(perm[x:y])))
        con.execute(f"COPY t TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')"); con.unregister("t")
        tot += os.path.getsize(p); os.remove(p); n += 1
    con.close(); shutil.rmtree(d, ignore_errors=True); return tot, n
def ch_msg_timekey(perm, msg_order, newc, batches):
    c = LY.ch_client(); c.command(f"create database if not exists {LY.DB}"); names = LY.ch_tables(c, "timekey", "norm")
    cnew = np.concatenate([[0], np.cumsum(newc)]); mseq = np.repeat(np.arange(len(perm), dtype=np.uint64), newc)
    for x, y in batches:
        idx = pa.array(perm[x:y]); m0, m1 = int(cnew[x]), int(cnew[y]); tm = ws.msg.take(pa.array(msg_order[m0:m1]))
        tm = tm.rename_columns(["usr" if q == "user" else q for q in tm.column_names]); tr = ws.req.take(idx)
        tm = tm.append_column("seq", pa.array(mseq[m0:m1])); tr = tr.append_column("seq", pa.array(np.arange(x, y, dtype=np.uint64)))
        if tm.num_rows: c.insert_arrow(f"{LY.DB}.arr_msg", tm)
        c.insert_arrow(f"{LY.DB}.arr_req", tr)
    t0 = time.time()
    for n in names: c.command(f"optimize table {LY.DB}.{n} final")
    opt = time.time() - t0; fin = LY.ch_state(c, names)
    for n in names: c.command(f"drop table if exists {LY.DB}.{n} sync")
    c.close(); return fin, opt
cells = [(0, 0)] + [(int(J), int(s)) for J in a.J.split(",") for s in a.seeds.split(",")]
ref_perm = RO.real_order(ws, TS0)[0]
for J, seed in cells:
    if (tag, str(J), str(seed)) in done_keys(CSV, ["tag", "J_s", "seed"]): continue
    l1, waited, ok = wait_load(4.0, 0)   # bytes are deterministic: the load average is logged, not waited on
    t0 = time.time(); ts = jitter(J, seed); perm, tt, act = RO.real_order(ws, ts)
    pos = np.empty(len(perm), dtype=np.int64); pos[perm] = np.arange(len(perm)); pos0 = np.empty(len(perm), dtype=np.int64); pos0[ref_perm] = np.arange(len(perm))
    row = dict(tag=tag, J_s=J, seed=seed, loadavg_cell_start=l1, waited_s=waited, load_ok_lt4=int(ok), sessions=S, requests=len(perm), mean_active=round(float(act.mean()), 3),
               frac_requests_rank_changed=round(float((pos != pos0).mean()), 4), mean_abs_rank_shift=round(float(np.abs(pos - pos0).mean()), 2))
    row.update({k: round(v, 5) for k, v in scope(perm).items()})
    parts16 = ws.partitions(perm, 16 * MIB)
    za, raw = LY.zstd_api(ws, perm, parts16, ["z3_default"]); row["req_zstd_default_B"] = za["z3_default"]
    row["req_parquet16_B"], row["req_parquet16_files"] = pq_api(perm, f"jit_pq_{tag}")
    msg_order, newc = ws.message_order(perm); batches = ws.batches(perm)
    (b, p), opt = ch_msg_timekey(perm, msg_order, newc, batches); row["msg_ch_timekey_final_B"] = b; row["msg_ch_timekey_final_parts"] = p; row["optimize_s"] = round(opt, 2)
    row["cell_s"] = round(time.time() - t0, 1); row["loadavg_cell_end"] = round(os.getloadavg()[0], 2)
    append_csv(CSV, row); print(json.dumps(row), flush=True)
print("DONE", tag, flush=True)
