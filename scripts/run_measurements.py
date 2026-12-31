#!/usr/bin/env python3
"""Runner for the PUBLIC-data part of the measurement pipeline on one machine (macOS or Linux), using the original harness code.

Groups (all use the pinned public OpenHands run 1 = window ohs21; the downloads are hash-verified):
  e2-ohs21     code/eab_rev10/e2_sweep.py ohs21: block-size x window sweep, 28 cells (7 settings x 2 tables x 2 keys), real arrival order.
               Compared with results/eab/rev10/e2/e2_final.csv (the saved Linux-VM run): FINAL bytes must agree within --max-rel-diff.
  che-ohs21    CH-E estimate (code/pvldb_che/run_est.py, family e2, tag ohs21) of the same 28 cells; compared with results/pvldb_che/raw/est_columns.csv.

Everything is written below --workdir (EAB_ROOT); saved results of the package are never modified.  Timings of this run are NOT paper results; stored bytes are.
Options: --cfgs B1,B16,... restricts e2-ohs21 to some settings (names as in e2_sweep.py: B1 B4 B16 B64 B128 B128w0 percol), --views, --keys.
The cells of the paper's other public inputs (SWE-agent, SWE-rebench, WildChat, ToolBench, replay cohorts) and all Exgentic windows follow the same pattern with
the scripts listed in docs/EXPERIMENTS.md; they were not re-run for this package.
usage: python3.11 scripts/run_measurements.py --group e2-ohs21|che-ohs21 --workdir NEW_DIR [--cfgs ...] [--memgb 8]
"""
import argparse, csv, json, os, shutil, subprocess, sys, time
from pathlib import Path

PKG = Path(__file__).resolve().parents[1]
MIB = 1 << 20

def port_busy(port):
    import socket
    with socket.socket() as c:
        c.settimeout(1); return c.connect_ex(("127.0.0.1", port)) == 0

def stop_server(py, env, log):
    """the harness leaves its private ClickHouse server running; stop it (vmrun.sh does the same after every job)"""
    with open(log, "w") as f: subprocess.run([py, "-I", "-B", str(PKG / "code/eab_rev10/common10.py"), "stop"], env=env, stdout=f, stderr=subprocess.STDOUT)

def run(argv, log, env, cwd=None):
    t = time.time()
    with open(log, "w") as f: r = subprocess.run(argv, env=env, cwd=cwd, stdout=f, stderr=subprocess.STDOUT)
    if r.returncode: sys.exit("step failed: %s (see %s)" % (" ".join(map(str, argv[:3])), log))
    return round(time.time() - t, 1)

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--group", required=True, choices=["e2-ohs21", "che-ohs21"]); ap.add_argument("--workdir", type=Path, required=True)
    ap.add_argument("--cfgs", default="all"); ap.add_argument("--views", default="req,msg"); ap.add_argument("--keys", default="sess,time")
    ap.add_argument("--memgb", default="8"); ap.add_argument("--max-rel-diff", type=float, default=0.001)
    a = ap.parse_args(); work = a.workdir.resolve()
    if work.exists(): sys.exit("workdir must not exist");
    if port_busy(58623) or port_busy(59523): sys.exit("ports 58623/59523 of the harness server are in use; stop the other ClickHouse server first")
    (work / "logs").mkdir(parents=True); logs = work / "logs"
    env = dict(os.environ, EAB_ROOT=str(work), EAB_DATA=str(work / "data"), EAB10_OUT=str(work / "results/rev10"), EAB10_MEMGB=a.memgb, EAB10_POOL="4",
               EAB10_POOL_ZERO="1", EAB10_SLOT="0", CHE_TMP=str(work / "chtmp"), PYTHONDONTWRITEBYTECODE="1")
    py = sys.executable; res = dict(group=a.group, steps={})
    res["steps"]["download_s"] = run([py, "-I", "-B", str(PKG / "data/download.py"), "fetch", "--dest", str(work / "downloads"), "--source", "openhands", "--only",
                                      "v2.1-no-hint/output.jsonl", "v2.1-no-hint/metadata.json", "README.md"], logs / "download.log", env)
    rev = json.loads((PKG / "data/sources.json").read_text())["sources"]["openhands"]["revision"]
    rd = work / "downloads/openhands" / rev / "outputs/SWE-bench_Lite-test/CodeActAgent/claude-3-5-sonnet-20241022_maxiter_100_N_v2.1-no-hint"
    res["steps"]["stage_s"] = run([py, "-I", "-B", str(PKG / "code/eab_rev6/openhands_loader.py"), str(rd), "ohs21"], logs / "stage.log", env)
    if a.group == "e2-ohs21":
        res["steps"]["e2_sweep_s"] = run([py, "-I", "-B", str(PKG / "code/eab_rev10/e2_sweep.py"), "ohs21", "--views", a.views, "--keys", a.keys, "--cfgs", a.cfgs, "--out", "e2"], logs / "e2.log", env)
        stop_server(py, env, logs / "stop_server.log")
        saved = {(r["view"], r["key"], r["cfg"]): int(float(r["final_B"])) for r in csv.DictReader(open(PKG / "results/eab/rev10/e2/e2_final.csv")) if r["tag"] == "ohs21"}
        new = {(r["view"], r["key"], r["cfg_name"]): int(float(r["bytes"])) for r in csv.DictReader(open(work / "results/rev10/e2/e2_cells_slot0.csv")) if r["state"] == "final"}
        cmp = []
        for k, v in sorted(new.items()):
            d = v / saved[k] - 1; cmp.append(dict(view=k[0], key=k[1], cfg=k[2], new_B=v, saved_B=saved[k], rel_diff=round(d, 6), within=abs(d) <= a.max_rel_diff))
        res.update(cells=len(cmp), cells_within_tolerance=sum(c["within"] for c in cmp), max_abs_rel_diff=max(abs(c["rel_diff"]) for c in cmp), comparison=cmp,
                   passed=all(c["within"] for c in cmp), tolerance=a.max_rel_diff, saved_run="results/eab/rev10/e2/e2_final.csv (Linux VM)")
    else:
        (work / "results/pvldb_che/raw").mkdir(parents=True)
        shutil.copyfile(PKG / "results/pvldb_che/cells_measured.csv", work / "results/pvldb_che/cells_measured.csv")
        res["steps"]["orders_s"] = run([py, "-I", "-B", str(PKG / "code/pvldb_che/gen_orders.py"), "ohs21"], logs / "orders.log", env)   # insertion orders for the time-key cells
        res["steps"]["che_s"] = run([py, "-I", "-B", str(PKG / "code/pvldb_che/run_est.py"), "e2", "ohs21"], logs / "che.log", env)
        key = lambda r: (r["family"], r["tag"], r["order"], r["table"], r["key"], r["cfg"], r["col"])
        new = {key(r): float(r["est_B"]) for r in csv.DictReader(open(work / "results/pvldb_che/raw/est_columns.csv"))}
        old = {key(r): float(r["est_B"]) for r in csv.DictReader(open(PKG / "results/pvldb_che/raw/est_columns.csv")) if r["family"] == "e2" and r["tag"] == "ohs21"}
        miss = [k for k in old if k not in new]; diffs = [abs(new[k] / old[k] - 1) if old[k] else abs(new[k]) for k in old if k in new]
        res.update(saved_columns=len(old), new_columns=len(new), missing_in_new=len(miss), max_abs_rel_diff=max(diffs) if diffs else None, passed=not miss and bool(diffs) and max(diffs) <= 1e-6)
    (work / "RESULT.json").write_text(json.dumps(res, indent=1) + "\n"); print(json.dumps({k: v for k, v in res.items() if k != "comparison"}, indent=1))
    sys.exit(0 if res["passed"] else 1)

if __name__ == "__main__": main()
