"""Task 1B summary: measured stored-byte inflation of the semi-synthetic GHCP-gap replay vs bulk (N=1, rev4 run) and the Eq. 5 prediction
from the exact one-pass in-scope fraction (mech_scope direct measurement) with theta = 1 and the rev3 fitted theta.
usage: python -I code/eab_rev5/replay_analyze.py <replay_dir> <bulk_bytes_csv> <bulk_scope_csv_with_N1> -> <replay_dir>/replay_inflation.csv"""
import csv, os, sys
rd, bulk_bytes, bulk_scope = sys.argv[1:4]
B = {}
for r in csv.DictReader(open(bulk_bytes)):
    if r["N"] == "1": B[(r["view"], r["layout"], r["config"], r["state"])] = float(r["bytes"])
rows = list(csv.DictReader(open(os.path.join(rd, "arrival_bytes.csv"))))
sc = {r["N"]: r for r in csv.DictReader(open(os.path.join(rd, "mechanism", "scope_direct.csv")))}
sc1 = [r for r in csv.DictReader(open(bulk_scope)) if r["N"] == "1" and r["workload"] == rows[0]["workload"] and r["tag"] == rows[0]["tag"]]
modes = {r["N_code"]: r for r in csv.DictReader(open(os.path.join(rd, "modes.csv")))}
THETA = {"zp": {"one": 1.0, "agent_min": 0.6313, "agent_max": 0.8834}, "ch": {"one": 1.0, "agent_min": 0.2011, "agent_max": 0.5366}}
LAY = {("zstd_stream", "z3_default", "stream"): ("z2M", "zp"), ("zstd_stream", "z3_long27", "stream"): ("z128M", "zp"),
       ("zstd_stream", "z3_long31", "stream"): ("z2G", "zp"), ("parquet", "F16MiB", "files"): ("pq16", "zp"),
       ("clickhouse", "timekey", "final"): ("tk_soft", "ch")}
out = []
for r in rows:
    if r["view"] != "api" and r["view"] != "norm": continue
    key = (r["view"], r["layout"], r["config"], r["state"])
    if key not in B: continue
    row = dict(label=modes[r["N"]]["label"], mean_active=modes[r["N"]]["mean_active_sessions"], view=r["view"], layout=r["layout"], config=r["config"], state=r["state"],
               bytes=float(r["bytes"]), bulk_bytes=B[key], inflation=float(r["bytes"]) / B[key])
    k3 = key[1:]
    if r["view"] == "api" and (k3 in LAY or (k3[:2] == ("clickhouse", "timekey") and k3[2] == "final")):
        col, cls = LAY[k3]
        s = sc[r["N"]]; s1 = sc1[0]
        U, R = float(s["msg_bytes_unique_in_session"]), float(s["resent_bytes"])
        mN, m1 = 1 - float(s["inscope_" + col]), 1 - float(s1["inscope_" + col])
        for tn, th in THETA[cls].items():
            row["pred_" + tn] = (U + th * mN * R) / (U + th * m1 * R)
        row["inscope_N"], row["inscope_bulk"] = 1 - mN, 1 - m1
    out.append(row)
keys = []
for r in out:
    for k in r:
        if k not in keys: keys.append(k)
with open(os.path.join(rd, "replay_inflation.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys); w.writeheader(); w.writerows(out)
for r in out:
    if r["view"] == "api" or True:
        print(r["label"], r["view"], r["layout"], r["config"], r["state"], round(r["bytes"] / 1e6, 1), "infl", round(r["inflation"], 2), {k: round(v, 2) for k, v in r.items() if k.startswith("pred_")})
