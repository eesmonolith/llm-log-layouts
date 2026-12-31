#!/usr/bin/env python3
"""Smoke test of the measurement pipeline on ONE small public input (OpenHands run 1, MIT, 154 MB download).

Steps (each writes a log to <workdir>/logs, and the final JSON to <workdir>/SMOKE_RESULT.json):
  1. pinned download of the run files + sha256 verification            (data/download.py, data/sources.json)
  2. staging with the original loader                                  (code/eab_rev6/openhands_loader.py) -> 300 sessions / 8,475 requests
  3. worked-example rows re-derived from the staged data and compared byte-for-byte with paper_pvldb/tables/nl4_worked_example.tex
  4. ClickHouse tables built with the original harness (code/eab_rev10/e2_sweep.py), cell ohs21 / session key / B128 (ZSTD(3,27), 128 MiB blocks),
     request and message view; FINAL bytes compared with the saved cells of the paper
  5. CH-E (estimateCompressionRatio, code/pvldb_che) estimate of the same two cells compared with the saved estimate and with step 4

Pass criteria are printed with the numbers.  Timing values of this run are NOT paper results.
Needs: python 3.11 with requirements-measure.txt, clickhouse 26.10.2.103 on PATH, ~4 GB free disk, network access to huggingface.co.
usage: python3.11 scripts/smoke_measure.py --workdir /path/to/fresh_dir
"""
import argparse, csv, hashlib, json, os, shutil, subprocess, sys, time
from pathlib import Path

PKG = Path(__file__).resolve().parents[1]
MIB = 1 << 20
REF = {  # saved cells of the paper (package results/); tolerance = |new/saved - 1|
    ("req", "e2"): 7159545, ("msg", "e2"): 4648955,        # results/eab/rev10/e2/e2_final.csv (Linux, 32 vCPU)
    ("req", "i1"): 7159390, ("msg", "i1"): 4647668,        # results/eab/rev9/i1_tuned/tuned_cells.csv (macOS, real order)
    ("req", "che"): 7206600, ("msg", "che"): 4655642,      # results/pvldb_che/e1_cells.csv est_all_B
}

def port_busy(port):
    import socket
    with socket.socket() as c:
        c.settimeout(1); return c.connect_ex(("127.0.0.1", port)) == 0

def stop_server(py, env, log):
    """the harness leaves its private ClickHouse server running; stop it (vmrun.sh does the same after every job)"""
    with open(log, "w") as f: subprocess.run([py, "-I", "-B", str(PKG / "code/eab_rev10/common10.py"), "stop"], env=env, stdout=f, stderr=subprocess.STDOUT)

def run(argv, log, env, cwd=None):
    t = time.time()
    with open(log, "w") as f:
        r = subprocess.run(argv, env=env, cwd=cwd, stdout=f, stderr=subprocess.STDOUT)
    if r.returncode: sys.exit("step failed (%s); see %s" % (" ".join(map(str, argv[:3])), log))
    return time.time() - t

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--workdir", required=True, type=Path); ap.add_argument("--max-rel-diff", type=float, default=0.001)
    ap.add_argument("--skip-ch", action="store_true", help="only download, staging and worked example (no ClickHouse)")
    a = ap.parse_args()
    work = a.workdir.resolve()
    if work.exists(): sys.exit("workdir must not exist")
    if port_busy(58623) or port_busy(59523): sys.exit("ports 58623/59523 of the harness server are in use; stop the other ClickHouse server first")
    (work / "logs").mkdir(parents=True); logs = work / "logs"
    env = os.environ.copy()
    env.update(EAB_ROOT=str(work), EAB_DATA=str(work / "data"), EAB10_OUT=str(work / "results/rev10"), EAB10_MEMGB="8", EAB10_POOL="4",
               EAB10_POOL_ZERO="1", EAB10_SLOT="0", CHE_TMP=str(work / "chtmp"), PYTHONDONTWRITEBYTECODE="1")
    py = sys.executable; res = dict(package=str(PKG.name), python=sys.version.split()[0], steps={})
    chv = subprocess.run(["clickhouse", "--version"], capture_output=True, text=True).stdout.strip() if shutil.which("clickhouse") else None
    res["clickhouse"] = chv
    if not a.skip_ch and (not chv or "26.10.2.103" not in chv): sys.exit("clickhouse 26.10.2.103 required, found: %s" % chv)
    # 1 download
    t = run([py, "-I", "-B", str(PKG / "data/download.py"), "fetch", "--dest", str(work / "downloads"), "--source", "openhands", "--only", "v2.1-no-hint/output.jsonl", "v2.1-no-hint/metadata.json", "README.md"], logs / "1_download.log", env)
    res["steps"]["1_download_verified"] = dict(seconds=round(t, 1), log_tail=(logs / "1_download.log").read_text().strip().splitlines()[-1])
    src = json.loads((PKG / "data/sources.json").read_text())["sources"]["openhands"]
    run_dir = work / "downloads/openhands" / src["revision"] / "outputs/SWE-bench_Lite-test/CodeActAgent/claude-3-5-sonnet-20241022_maxiter_100_N_v2.1-no-hint"
    # 2 stage
    t = run([py, "-I", "-B", str(PKG / "code/eab_rev6/openhands_loader.py"), str(run_dir), "ohs21"], logs / "2_stage.log", env)
    import pyarrow.parquet as pq
    stage = work / "processed/eab/openhands/ohs21"
    ns, nr = pq.read_table(stage / "sessions.parquet").num_rows, pq.read_table(stage / "requests.parquet").num_rows
    ok2 = (ns, nr) == (300, 8475); res["steps"]["2_stage"] = dict(seconds=round(t, 1), sessions=ns, requests=nr, expected=[300, 8475], passed=ok2)
    # 3 worked example
    t = run([py, "-I", "-B", str(PKG / "scripts/derive_worked_example.py"), "--stage", str(stage), "--output", str(work / "worked_example"),
             "--table-out", str(work / "worked_example/nl4_worked_example.tex")], logs / "3_worked_example.log", env)
    new = (work / "worked_example/nl4_worked_example.tex").read_bytes(); old = (PKG / "paper_pvldb/tables/nl4_worked_example.tex").read_bytes()
    res["steps"]["3_worked_example_table"] = dict(seconds=round(t, 1), byte_identical_to_paper_pvldb_table=new == old, sha256=hashlib.sha256(new).hexdigest())
    if not a.skip_ch:
        # 4 tables
        t = run([py, "-I", "-B", str(PKG / "code/eab_rev10/e2_sweep.py"), "ohs21", "--views", "req,msg", "--keys", "sess", "--cfgs", "B128", "--out", "e2"], logs / "4_build.log", env)
        stop_server(py, env, logs / "4b_stop_server.log")
        rows = list(csv.DictReader(open(work / "results/rev10/e2/e2_cells_slot0.csv")))
        got = {r["view"]: int(float(r["bytes"])) for r in rows if r["state"] == "final" and r["cfg_name"] == "B128" and r["key"] == "sess"}
        s4 = dict(seconds=round(t, 1), cells=len(got), passed=True)
        for v in ("req", "msg"):
            for ref in ("e2", "i1"):
                d = got[v] / REF[(v, ref)] - 1; s4[f"{v}_final_B"] = got[v]; s4[f"{v}_vs_{ref}_saved"] = dict(saved=REF[(v, ref)], rel_diff=round(d, 6), within=abs(d) <= a.max_rel_diff)
                s4["passed"] &= abs(d) <= a.max_rel_diff
        res["steps"]["4_clickhouse_tables_B128_sess"] = s4
        # 5 CH-E on the same cells
        code = r'''
import sys, os, json
sys.path.insert(0, sys.argv[1] + "/code/pvldb_che")
from che_lib import *
d = PROC + "openhands/ohs21/"; out = {}
for view, tbls in (("req", ["api"]), ("msg", ["msg", "req"])):
    for t in tbls:
        n, dt = run_group("smoke", "ohs21", "", t, "rev10", "sess", d, {"B128": ("ZSTD(3, 27)", 128 * MIB)}, os.environ["EAB_ROOT"] + "/che_cols.csv")
    out[view] = None
rows = list(csv.DictReader(open(os.environ["EAB_ROOT"] + "/che_cols.csv")))
est = {"req": sum(float(r["est_B"]) for r in rows if r["table"] == "api"), "msg": sum(float(r["est_B"]) for r in rows if r["table"] in ("msg", "req"))}
print(json.dumps(est))
'''
        t0 = time.time(); (work / "che_driver.py").write_text(code)
        run([py, "-I", "-B", str(work / "che_driver.py"), str(PKG)], logs / "5_che.log", env, cwd=work)
        est = json.loads((logs / "5_che.log").read_text().strip().splitlines()[-1]); s5 = dict(seconds=round(time.time() - t0, 1), passed=True)
        for v in ("req", "msg"):
            d1 = est[v] / REF[(v, "che")] - 1; d2 = est[v] / got[v] - 1
            s5[v] = dict(estimate_B=round(est[v]), saved_estimate_B=REF[(v, "che")], rel_diff_to_saved_estimate=round(d1, 6), rel_diff_to_new_final_bytes=round(d2, 6))
            s5["passed"] &= abs(d1) <= 1e-3 and abs(d2) <= 0.02
        res["steps"]["5_che_estimate"] = s5
    res["passed"] = all(s.get("passed", s.get("byte_identical_to_paper_pvldb_table", True)) is not False for s in res["steps"].values())
    (work / "SMOKE_RESULT.json").write_text(json.dumps(res, indent=1) + "\n"); print(json.dumps(res, indent=1))
    sys.exit(0 if res["passed"] else 1)

if __name__ == "__main__": main()
