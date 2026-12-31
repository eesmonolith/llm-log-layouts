#!/usr/bin/env python3
"""Exgentic v2 checks from the downloaded data (the package ships no Exgentic record).

  1. verifies size + sha256 of every pinned file (data/download.py verify)
  2. stages the requested UTC-day windows with the original loader (code/eab_rev6/exgentic_loader.py) into <workdir>/processed and compares the
     session and request counts with data/exgentic/windows.json
  3. (--q2) regenerates the Q2 search literals of window v2r0421 with the original selector (prepare_patterns in code/eab_rev11/practical.py)
     and compares the SHA-256 of the produced pattern file with the digest recorded in the saved run manifest
     (data/q2_patterns/pattern_digests.json, copied from the manifest of the saved run).  The literals are written only under <workdir> and never printed.

usage: python3.11 scripts/exgentic/check_exgentic.py --downloads DIR --workdir NEW_DIR [--windows v2r0125 v2r0412] [--q2]
DIR has the layout of data/download.py (DIR/exgentic_v2/<revision>/data/train/*.parquet).  Needs requirements-measure.txt.
The staged data stay in <workdir> and must not be redistributed (no licence).
"""
import argparse, hashlib, importlib.util, json, os, subprocess, sys
from pathlib import Path

PKG = Path(__file__).resolve().parents[2]

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--downloads", type=Path, required=True); ap.add_argument("--workdir", type=Path, required=True)
    ap.add_argument("--windows", nargs="*", default=["v2r0125", "v2r0412"]); ap.add_argument("--q2", action="store_true")
    a = ap.parse_args()
    if a.workdir.exists(): sys.exit("workdir must not exist")
    a.workdir.mkdir(parents=True)
    src = json.loads((PKG / "data/sources.json").read_text())["sources"]["exgentic_v2"]
    win = json.loads((PKG / "data/exgentic/windows.json").read_text())["windows"]
    r = subprocess.run([sys.executable, "-I", "-B", str(PKG / "data/download.py"), "verify", "--dest", str(a.downloads), "--source", "exgentic_v2"], capture_output=True, text=True)
    res = dict(download_verified=r.returncode == 0, verify_tail=r.stdout.strip().splitlines()[-1] if r.stdout.strip() else r.stderr[-300:], windows={})
    if r.returncode: print(json.dumps(res, indent=1)); sys.exit("hash verification failed")
    root = a.downloads / "exgentic_v2" / src["revision"]
    env = dict(os.environ, EAB_ROOT=str(a.workdir), EAB_DATA=str(a.workdir / "data"), PYTHONDONTWRITEBYTECODE="1")
    import pyarrow.parquet as pq
    for t in a.windows:
        w = win[t]
        (a.workdir / "logs").mkdir(exist_ok=True)
        with open(a.workdir / "logs" / ("stage_%s.log" % t), "w") as f:
            p = subprocess.run([sys.executable, "-I", "-B", str(PKG / "code/eab_rev6/exgentic_loader.py"), str(root), t, w["subset"], w["version"]], env=env, stdout=f, stderr=subprocess.STDOUT)
        if p.returncode: sys.exit("staging failed; see %s" % (a.workdir / "logs" / ("stage_%s.log" % t)))
        st = a.workdir / "processed/eab/exgentic" / t
        ns, nr = pq.read_table(st / "sessions.parquet").num_rows, pq.read_table(st / "requests.parquet").num_rows
        res["windows"][t] = dict(sessions=ns, requests=nr, expected=[w["sessions"], w["requests"]], match=(ns, nr) == (w["sessions"], w["requests"]))
    if a.q2:
        t = "v2r0421"
        if t not in a.windows:
            with open(a.workdir / "logs" / "stage_v2r0421.log", "w") as f:
                subprocess.run([sys.executable, "-I", "-B", str(PKG / "code/eab_rev6/exgentic_loader.py"), str(root), t, win[t]["subset"], "v2"], env=env, stdout=f, stderr=subprocess.STDOUT, check=True)
        spec = importlib.util.spec_from_file_location("practical", PKG / "code/eab_rev11/practical.py"); sys.path[:0] = [str(PKG / "code"), str(PKG / "code/eab_rev10")]
        os.environ.update(env); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
        dest = a.workdir / "private_patterns/patterns_v2r0421.json"
        m.prepare_patterns(a.workdir / "processed/eab/exgentic" / t, dest, a.workdir / "none.json")
        want = json.loads((PKG / "data/q2_patterns/pattern_digests.json").read_text())["pattern_sha256"][t]
        got = hashlib.sha256(dest.read_bytes()).hexdigest()
        res["q2_selector_v2r0421"] = dict(sha256_regenerated=got, sha256_recorded=want, match=got == want)
    res["passed"] = all(w["match"] for w in res["windows"].values()) and res.get("q2_selector_v2r0421", {"match": True})["match"]
    (a.workdir / "EXGENTIC_CHECK.json").write_text(json.dumps(res, indent=1) + "\n"); print(json.dumps(res, indent=1)); sys.exit(0 if res["passed"] else 1)

if __name__ == "__main__": main()
