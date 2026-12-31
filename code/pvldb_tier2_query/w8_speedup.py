"""W8: same-host re-measurement of the Sec. 8 speedup claim (CH-E estimate vs materialize-and-merge) on this Mac.
Grid points (SWE-agent 3 GB, W27 = ZSTD(3,27) with 128 MiB blocks, as in rev10/e7): bulk/sess and na400/time, request and message views.
Materialize = the e7 protocol (merges stopped during load, released, settle, OPTIMIZE FINAL): wall = ingest_s + settle_s + optimize_s of run_cell().
CH-E = che_lib.run_group (SQL reorder + estimateCompressionRatio over all stored columns, clickhouse local), 1 untimed warm-up + REPS timed scans.
Both are timed alternately on the same host in one session (loadavg recorded). Usage: python w8_speedup.py [reps]"""
import os, sys, csv, time, json, shutil
import common as X
H = X.H
sys.path.insert(0, os.path.join(X.CODE, "pvldb_che"))
import che_lib as CL
WL, TAG = "swe_agent", "full3g_r4"; H.WINDOWS[TAG] = WL
POINTS = [("bulk", "sess"), ("na400", "time")]
REPS = int(sys.argv[1]) if len(sys.argv) > 1 else 3
OUTCSV = os.path.join(X.RAW, "w8_cells.csv"); ESTCSV = os.path.join(X.RAW, "w8_che_columns.csv")
def append(row):
    new = not os.path.exists(OUTCSV)
    with open(OUTCSV, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new: w.writeheader()
        w.writerow(row)
def main():
    X.assert_disk(2.0)
    H.stop(); shutil.rmtree(H.R10, ignore_errors=True)  # fresh data dir for this experiment; the Q1/Q2 tables are no longer needed
    H.start(); from eab_arrival import layouts as LY; LY.SCRATCH = H.TMP; LY.ch_client = H.chc; LY.DB = H.DB
    from eab_rev5 import replay_ts as RT
    NPZ = os.path.join(H.ROOT, "processed", "eab_rev5", "ghcp_0601.npz")
    W = H.Win(TAG, orders=())
    for o in ("bulk", "na400"):
        if o == "bulk": perm = W.C.arrival_order(W.ws.n_req, 1)[0]
        else:
            ts = RT.build(W.ws, W.RO, 400.0, 1, NPZ); perm, _, act = W.RO.real_order(W.ws, ts)
        W.add_order(o, perm)
    cfg = dict(name="W27", codec="ZSTD(3, 27)", block_MiB=128)
    DIRP = CL.STAGED["swe_agent"] + "full3g_r4/"
    for rep in range(REPS + 1):   # rep 0 = untimed warm-up for both methods
        for order, key in POINTS:
            for view in ("req", "msg"):
                X.assert_disk(1.5)
                l0 = os.getloadavg()[0]
                rows = H.run_cell(LY, W, order, view, key, dict(cfg), os.path.join(X.RAW, "w8_build_states.csv"), {}, DBN="w8", keep=False)
                fin = rows[-1]; mrg = [r for r in rows if r["state"] == "merged"][0]
                mat = fin["ingest_s"] + mrg["settle_s"] + fin["optimize_s"]
                l1 = os.getloadavg()[0]
                t_est = 0.0
                for t in (["api"] if view == "req" else ["msg", "req"]):
                    n, dt = CL.run_group("e7", TAG, order, t, "rev10", key, DIRP, {"W27": (cfg["codec"], 128 << 20)}, ESTCSV, rep=rep); t_est += dt
                est_bytes = None
                append(dict(rep=rep, timed=int(rep > 0), order=order, key=key, view=view, ingest_s=fin["ingest_s"], settle_s=mrg["settle_s"], optimize_s=fin["optimize_s"], materialize_s=round(mat, 2),
                            che_s=round(t_est, 2), speedup=round(mat / t_est, 2), final_bytes=fin["bytes"], failed_merges=fin["failed_all"], loadavg_before=round(l0, 1), loadavg_after=round(l1, 1)))
                print(rep, order, key, view, round(mat, 1), round(t_est, 2), flush=True)
    H.stop(); shutil.rmtree(H.R10, ignore_errors=True)
if __name__ == "__main__":
    main()
