"""Ingest-service experiments (rev5, W4). usage:
  python -I code/eab_rev5/run_ingest.py oracle                      # round-trip oracle on small workloads (no timing)
  python -I code/eab_rev5/run_ingest.py state <order>               # state-memory pass (tracemalloc, no backend)
  python -I code/eab_rev5/run_ingest.py cells <order> <backends> <views> [--key sidkey] [--batch-rows 1000 --batch-bytes 4194304] [--limit N] [--out CSV]
orders: studychat_real | wildchat_real_week | swerebench3g_N1 | swerebench3g_N1000 | sweagent3g_ghcpNa100 | sweagent3g_ghcpNa400"""
import argparse, csv, json, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import numpy as np
from eab_arrival import core as C
from eab_rev4 import realorder as RO
from eab_rev5 import ingest as IG, replay_ts as RT

ROOT = C.ROOT
GHCP = os.path.join(ROOT, "processed", "eab_rev5", "ghcp_0601.npz")
ORDERS = {
    "studychat_real": ("studychat", "full_pop", "real"),
    "wildchat_real_week": ("wildchat", "real_week_20240331", "real"),
    "swerebench3g_N1": ("swe_rebench", "full3g_v2", 1),
    "swerebench3g_N1000": ("swe_rebench", "full3g_v2", 1000),
    "sweagent3g_ghcpNa100": ("swe_agent", "full3g_r4", ("ghcp", 100)),
    "sweagent3g_ghcpNa400": ("swe_agent", "full3g_r4", ("ghcp", 400)),
    "sweagent3g_N1": ("swe_agent", "full3g_r4", 1),
    "sweagent3g_N1000": ("swe_agent", "full3g_r4", 1000),
    "smoke_sweagent": ("swe_agent", "smoke_v2", 50),
    "smoke_studychat": ("studychat", "smoke_v2", "real"),
}

def make_order(name):
    w, tag, mode = ORDERS[name]
    ws = C.WS(w, tag)
    if mode == "real":
        perm = RO.real_order(ws)[0]
    elif isinstance(mode, tuple):
        ts = RT.build(ws, RO, mode[1], 1, GHCP)
        perm, _, act = RO.real_order(ws, ts)
        print(name, "mean active", float(act.mean()), flush=True)
    elif mode == 1:
        perm = np.arange(ws.api.num_rows)
    else:
        perm = C.arrival_order(ws.n_req, mode)[0]
    return ws, np.asarray(perm, dtype=np.int64)

def chunks(ws, perm, limit=None, size=2000):
    api = ws.api
    p = perm if limit is None else perm[:limit]
    for a in range(0, len(p), size):
        t = api.take(p[a:a + size]).to_pydict()
        yield list(zip(t["sid"], t["turn"], t["tenant"], t["ts"], t["tokens"], t["body"]))

class Cap:
    def __init__(self): self.rows = {}
    def write(self, t, rows): self.rows.setdefault(t, []).extend(rows)
    def end_batch(self): pass
    def close(self): return {}

class Null:
    def write(self, t, rows): pass
    def end_batch(self): pass
    def close(self): return {}

def oracle():
    out = []
    for name in ("smoke_sweagent", "smoke_studychat"):
        ws, perm = make_order(name)
        mj, _, _ = ws.mj()
        bodies = ws.api.column("body").to_pylist(); sids = ws.api.column("sid").to_pylist(); turns = ws.api.column("turn").to_pylist()
        orig = {(sids[i], turns[i]): bodies[i] for i in range(len(bodies))}
        for view in ("req", "msg", "msgglob"):
            cap = Cap(); svc = IG.Service(view, cap, 1000, 4 << 20)
            for ch in chunks(ws, perm):
                for it in ch: svc.handle(*it)
            svc.flush()
            ok = True; note = ""
            if view == "req":
                got = {(r[0], r[1]): r[5] for r in cap.rows["api"]}
                ok = got == orig
            else:
                req = {(r[0], r[1]): r[4] for r in cap.rows["requests"]}
                if view == "msg":
                    ms = {(r[0], r[1]): r[10] for r in cap.rows["messages"]}
                    nm = len(ms)
                else:
                    cont = {r[0]: r for r in cap.rows["content"]}
                    inst = {(r[0], r[1]): r for r in cap.rows["instances"]}
                    nm = len(inst); note = f"content_rows={len(cont)}"
                    ms = None
                # rebuild bodies
                bad = 0
                for (s, t), ords in req.items():
                    if view == "msg":
                        b = "[" + ",".join(ms[(s, o)] for o in ords) + "]"
                    else:
                        parts = []
                        for o in ords:
                            i = inst[(s, o)]; c = cont[i[3]]
                            m = {"role": c[1], "content": c[2]}
                            if c[3] is not None: m["tool_name"] = c[3]
                            m["tokens"] = int(c[4]); m["ts"] = i[4]; m["user"] = i[5]
                            if c[5]: m.update(json.loads(c[5]))
                            parts.append(IG.mjson(m))
                        b = "[" + ",".join(parts) + "]"
                    bad += (b != orig[(s, t)])
                ok = bad == 0 and set(req) == set(orig)
                note += f" new_msgs={svc.n_new_msgs} staged_msgs={ws.msg.num_rows} equal_count={svc.n_new_msgs == ws.msg.num_rows} bad_bodies={bad}"
            out.append(dict(workload=name, view=view, requests=len(orig), round_trip_ok=ok, note=note.strip()))
            print(out[-1], flush=True)
    p = os.path.join(ROOT, "results", "eab", "rev5", "ingest", "oracle.csv"); os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", newline="") as fh:
        w = csv.DictWriter(fh, list(out[0].keys())); w.writeheader(); w.writerows(out)
    assert all(r["round_trip_ok"] for r in out), "oracle failed"

def state_bytes(svc):
    """analytic size of the service state: per-session state (dict hash->ord, previous hash list, previous ords list) and the global content table.
    Python object sizes (sys.getsizeof): 16-byte digest = 49 B, int > 256 = 28 B; container overheads from getsizeof of the containers."""
    import sys as _s
    dg, it = _s.getsizeof(b"\x00" * 16), _s.getsizeof(1 << 20)
    per = 0
    for seen, ph, po in svc.sess.values():
        per += _s.getsizeof(seen) + len(seen) * (dg + it) + _s.getsizeof(ph) + len(ph) * dg + _s.getsizeof(po)
    return per, _s.getsizeof(svc.glob) + len(svc.glob) * (dg + it)

def state(name):
    ws, perm = make_order(name)
    last = {}
    sid_arr = ws.api.column("sid").to_pylist()
    for i, r in enumerate(perm.tolist()): last[sid_arr[r]] = i
    rows = []
    import resource
    for view, evict in (("msg", False), ("msg", True), ("msgglob", False)):
        svc = IG.Service(view, Null(), 1000, 4 << 20)
        i = 0; peak_per = peak_glob = 0; peak_live = 0; rss0 = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        for ch in chunks(ws, perm):
            for it in ch:
                svc.handle(*it)
                if evict and last[it[0]] == i:
                    svc.sess.pop(it[0], None)
                i += 1
                if i % 500 == 0:
                    pb, gb = state_bytes(svc); peak_per = max(peak_per, pb); peak_glob = max(peak_glob, gb); peak_live = max(peak_live, len(svc.sess))
        svc.flush()
        pb, gb = state_bytes(svc); peak_per = max(peak_per, pb); peak_glob = max(peak_glob, gb); peak_live = max(peak_live, len(svc.sess))
        rows.append(dict(order=name, view=view, state_policy="evict_at_last_request" if evict else "retained_forever", requests=i,
                         peak_per_session_state_MB=peak_per / 1e6, final_per_session_state_MB=pb / 1e6, peak_global_table_MB=peak_glob / 1e6, global_entries=len(svc.glob),
                         peak_live_sessions=peak_live, sessions_total=len(last), seen_entries_final=sum(len(v[0]) for v in svc.sess.values()),
                         prev_hash_entries_final=sum(len(v[1]) for v in svc.sess.values()), maxrss_delta_MB=(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss - rss0) / 1e6))
        print(rows[-1], flush=True)
        del svc
    p = os.path.join(ROOT, "results", "eab", "rev5", "ingest", "state_memory.csv"); os.makedirs(os.path.dirname(p), exist_ok=True)
    new = not os.path.exists(p)
    keys = list(rows[0].keys())
    if not new: keys = next(csv.reader(open(p)))
    with open(p, "a", newline="") as fh:
        w = csv.DictWriter(fh, keys, extrasaction="ignore")
        if new: w.writeheader()
        w.writerows(rows)

def cells(a):
    ws, perm = make_order(a.order)
    lim = a.limit
    n = len(perm) if lim is None else min(lim, len(perm))
    bl = ws.body_len[perm[:n]]
    p = os.path.join(ROOT, "results", "eab", "rev5", "ingest", a.out); os.makedirs(os.path.dirname(p), exist_ok=True)
    for backend in a.backends.split(","):
        for view in a.views.split(","):
            t0 = time.time()
            row = IG.run_cell(chunks(ws, perm, lim), n, float(bl.sum()), view, backend, a.order + a.tag_suffix, a.key, a.batch_rows, a.batch_bytes)
            if view == "msg" and lim is None:
                row["staged_msgs"] = ws.msg.num_rows
            row["order"] = a.order
            allrows = list(csv.DictReader(open(p))) if os.path.exists(p) else []
            keys = list(allrows[0].keys()) if allrows else []
            for k in row:
                if k not in keys: keys.append(k)
            allrows.append(row)
            with open(p, "w", newline="") as fh:
                w = csv.DictWriter(fh, keys, restval="")
                w.writeheader()
                w.writerows(allrows)
            print(time.strftime("%H:%M:%S"), a.order, backend, view, {k: (round(v, 2) if isinstance(v, float) else v) for k, v in row.items() if k in ("req_per_s", "MB_per_s", "bytes", "ack_ms_p95", "e2e_s", "premerge_bytes")}, "cell_s", round(time.time() - t0), flush=True)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd"); ap.add_argument("order", nargs="?"); ap.add_argument("backends", nargs="?"); ap.add_argument("views", nargs="?")
    ap.add_argument("--key", default="sidkey"); ap.add_argument("--batch-rows", type=int, default=1000, dest="batch_rows")
    ap.add_argument("--batch-bytes", type=int, default=4 << 20, dest="batch_bytes"); ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--out", default="ingest_cells.csv"); ap.add_argument("--tag-suffix", default="", dest="tag_suffix")
    a = ap.parse_args()
    if a.cmd == "oracle": oracle()
    elif a.cmd == "state": state(a.order)
    else: cells(a)
