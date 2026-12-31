#!/usr/bin/env python3
"""Build processed/eab_rev5/ghcp_0601.npz (the gap sequences of the e7 / replay schedules) from the pinned public GitHub Copilot release asset.

  python3 data/download.py fetch --dest DL --source ghcp_release        # date.2026-06-01.tar.gz, sha256-verified (CC-BY-4.0, no text in the dump)
  python3.11 scripts/prepare_ghcp.py --downloads DL --workdir NEW [--compare SAVED.npz]

Extracts with tarfile filter='data' into WORKDIR/ghcp_extracted, runs code/eab_rev5/ghcp_load.py (unchanged), writes WORKDIR/processed/eab_rev5/ghcp_0601.npz,
and (with --compare) checks that every array equals the array of another npz (e.g. the one of the original run).
"""
import argparse, json, subprocess, sys, tarfile
from pathlib import Path
PKG = Path(__file__).resolve().parents[1]
ap = argparse.ArgumentParser(); ap.add_argument("--downloads", type=Path, required=True); ap.add_argument("--workdir", type=Path, required=True); ap.add_argument("--compare", type=Path)
a = ap.parse_args()
src = json.loads((PKG / "data/sources.json").read_text())["sources"]["ghcp_release"]
tar = a.downloads / "ghcp_release" / src["revision"] / "date.2026-06-01.tar.gz"
ex = a.workdir / "ghcp_extracted"; out = a.workdir / "processed/eab_rev5/ghcp_0601.npz"
ex.mkdir(parents=True); out.parent.mkdir(parents=True)
with tarfile.open(tar) as t: t.extractall(ex, filter="data")
r = subprocess.run([sys.executable, "-I", "-B", str(PKG / "code/eab_rev5/ghcp_load.py"), str(ex / "date=2026-06-01"), str(out)], capture_output=True, text=True)
print(r.stdout.strip(), r.stderr[-500:]);  r.check_returncode()
if a.compare:
    import numpy as np
    x, y = np.load(out), np.load(a.compare); ok = sorted(x.files) == sorted(y.files) and all(np.array_equal(x[k], y[k]) for k in x.files)
    print(json.dumps(dict(arrays=sorted(x.files), identical_to_compare=ok)));  sys.exit(0 if ok else 1)
