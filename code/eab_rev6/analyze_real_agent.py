"""Measured stored-byte inflation of the real-order agent log vs bulk (N = 1) and the Eq. 5 prediction (theta = 1) from the exact one-pass
in-scope fraction (mech_scope direct measurement). Same layout/scope mapping as code/eab_rev5/replay_analyze.py.
usage: python -I code/eab_rev6/analyze_real_agent.py <out_dir>   (reads arrival_bytes.csv, mechanism/scope_direct.csv, modes.csv) -> <out_dir>/real_inflation.csv"""
import csv, os, sys
rd = sys.argv[1]
rows = list(csv.DictReader(open(os.path.join(rd, "arrival_bytes.csv"))))
sc = {r["N"]: r for r in csv.DictReader(open(os.path.join(rd, "mechanism", "scope_direct.csv")))}
modes = list(csv.DictReader(open(os.path.join(rd, "modes.csv"))))[0]
Nsyn = modes["matched_synthetic_N"]
label = {"0": "real", "1": "bulk", Nsyn: "slot_matched"}
B = {}
for r in rows:
    if r["N"] == "1": B[(r["view"], r["layout"], r["config"], r["state"])] = float(r["bytes"])
LAY = {("zstd_stream", "z3_default", "stream"): ("z2M", "zp"), ("zstd_stream", "z3_long27", "stream"): ("z128M", "zp"),
       ("zstd_stream", "z3_long31", "stream"): ("z2G", "zp"), ("parquet", "F16MiB", "files"): ("pq16", "zp"),
       ("clickhouse", "timekey", "final"): ("tk_soft", "ch")}
out = []
for r in rows:
    key = (r["view"], r["layout"], r["config"], r["state"])
    if key not in B or r["N"] not in label: continue
    row = dict(label=label[r["N"]] if not (r["N"] == "1" and Nsyn == "1") else "bulk", N_code=r["N"], view=r["view"], layout=r["layout"], config=r["config"], state=r["state"],
               bytes=float(r["bytes"]), bulk_bytes=B[key], inflation=float(r["bytes"]) / B[key])
    k3 = key[1:]
    if r["view"] == "api" and k3 in LAY:
        col, _ = LAY[k3]
        s, s1 = sc[r["N"]], sc["1"]
        U, R = float(s["msg_bytes_unique_in_session"]), float(s["resent_bytes"])
        mN, m1 = 1 - float(s["inscope_" + col]), 1 - float(s1["inscope_" + col])
        row["pred_theta1"] = (U + mN * R) / (U + m1 * R)
        row["inscope_N"], row["inscope_bulk"] = 1 - mN, 1 - m1
        row["pred_over_meas"] = row["pred_theta1"] / row["inflation"]
    out.append(row)
keys = []
for r in out:
    for k in r:
        if k not in keys: keys.append(k)
with open(os.path.join(rd, "real_inflation.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys); w.writeheader(); w.writerows(out)
for r in out:
    print(r["label"], r["view"], r["layout"], r["config"], r["state"], round(r["bytes"] / 1e6, 2), "infl", round(r["inflation"], 3), "pred", round(r.get("pred_theta1", float("nan")), 3))
