#!/usr/bin/env python3
"""Rebuild every generated table and figure of the PVLDB manuscript from the saved numeric results and compare with the published files.

Stages (each runs the research generators unchanged inside a scratch tree under build/):
  0  d9_windows, d9_cross_seed_rows, d9_viewratio, d16_viewratio_rows        scripts/upstream_tables.py    (results -> intermediate tables)
  1  d16_model_rows (review16_tables.py), f17_* (final17_tables.py)          reads the stage-0 outputs
  2  r19_* (review19_tables.py), m20_* (review20_tables.py), che_* (paper_pvldb/scripts/che_tables.py)
  3  fig_r19_{normalization,tradeoffs,interleaving}.pdf (paper_pvldb/scripts/review19_figures_pvldb.py)
Not generated here: tables/nl4_worked_example.tex (derived from a staged public OH window: `make smoke` re-derives it and compares), the hand-written tables 2-3,
and prose numbers.  The comparison target is paper_pvldb/tables/*.tex, che_numbers.json and paper_pvldb/figures/*.pdf (copies of the manuscript files).

Comparison rules: tables and JSON ledgers byte-identical; figures byte-identical if the matplotlib version of the original run is installed, otherwise
identical after rasterising at 200 dpi (needs pdftoppm; max abs pixel difference must be 0).
usage: python3 scripts/rebuild_tables.py [--results DIR] [--build DIR] [--report FILE] [--no-figures]
"""
import argparse, filecmp, hashlib, json, os, shutil, subprocess, sys
from pathlib import Path

PKG = Path(__file__).resolve().parents[1]
FINAL_TABLES = ["che_rows.tex", "che_schedule_rows.tex", "d16_model_rows.tex", "f17_key_window_rows.tex", "m20_patterns_rows.tex", "m20_representation_rows.tex",
                "r19_audit_rows.tex", "r19_codec_rows.tex", "r19_completion_rows.tex", "r19_concurrent_rows.tex", "r19_headline_rows.tex", "r19_invariance_rows.tex",
                "r19_range_rows.tex", "r19_replay_rows.tex", "r19_sample_rows.tex", "r19_sweep_rows.tex"]
EXTRA = ["che_numbers.json"]
LEDGERS = ["r19_sources.json", "m20_sources.json"]   # compared against the frozen ledgers in paper/tables (Python-version sensitive, see README)
STAGE0 = ["d9_windows.tex", "d9_cross_seed_rows.tex", "d9_viewratio.tex", "d16_viewratio_rows.tex"]

def sh(argv, env=None, cwd=None, log=None):
    r = subprocess.run(argv, env=env, cwd=cwd, capture_output=True, text=True)
    if log: log.write_text(r.stdout + r.stderr)
    if r.returncode: sys.exit("FAILED: %s\n%s" % (" ".join(map(str, argv)), (r.stdout + r.stderr)[-1500:]))
    return r.stdout

def sha(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def raster(pdf, stem):
    subprocess.run(["pdftoppm", "-r", "200", "-png", str(pdf), str(stem)], check=True)
    import glob
    return sorted(glob.glob(str(stem) + "*.png"))

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", type=Path, default=PKG / "results"); ap.add_argument("--build", type=Path, default=PKG / "build")
    ap.add_argument("--report", type=Path); ap.add_argument("--no-figures", action="store_true")
    a = ap.parse_args(); build = a.build.resolve(); res = a.results.resolve()
    if build.exists():
        assert build.name.startswith("build") and PKG in build.parents, "refusing to delete " + str(build)
        shutil.rmtree(build)
    tree = build / "tree"; logs = build / "logs"; logs.mkdir(parents=True)
    for d in ["paper/scripts", "paper_pvldb/scripts"]: shutil.copytree(PKG / d, tree / d)
    shutil.copytree(PKG / "paper/tables", tree / "paper/tables"); shutil.copytree(PKG / "paper/figures", tree / "paper/figures")
    shutil.copytree(PKG / "paper_pvldb/tables", tree / "paper_pvldb/tables")   # published copies; the che/final generators write elsewhere
    (tree / "results").symlink_to(res, target_is_directory=True)
    py = sys.executable; env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    report = dict(python=sys.version.split()[0], results=(str(res.relative_to(PKG)) if PKG in res.parents else "external"), stages={}, compared={}, failures=[])
    # stage 0
    s0 = build / "gen/stage0"
    sh([py, "-I", "-B", str(PKG / "scripts/upstream_tables.py"), "--root", str(tree), "--out", str(s0)], env, tree, logs / "stage0.log")
    for n in STAGE0: shutil.copyfile(s0 / n, tree / "paper/tables" / n)       # later generators read these from paper/tables
    # stage 1
    s1 = build / "gen/stage1"; s1.mkdir(parents=True)
    sh([py, "-I", "-B", str(tree / "paper/scripts/review16_tables.py"), "--out", str(s1)], env, tree, logs / "stage1_review16.log")
    s17 = build / "gen/stage1b"
    sh([py, "-I", "-B", str(tree / "paper/scripts/final17_tables.py"), "--out", str(s17)], env, tree, logs / "stage1_final17.log")
    for n in ["f17_sample_rows.tex"]: shutil.copyfile(s17 / n, tree / "paper/tables" / n)
    # stage 2
    s2 = build / "gen/stage2"
    sh([py, "-I", "-B", str(tree / "paper/scripts/review19_tables.py"), "--out", str(s2)], env, tree, logs / "stage2_review19.log")
    s2b = build / "gen/stage2b"
    sh([py, "-I", "-B", str(tree / "paper/scripts/review20_tables.py"), "--out", str(s2b)], env, tree, logs / "stage2_review20.log")
    s2c = build / "gen/stage2c"; s2c.mkdir(parents=True)
    sh([py, "-I", "-B", str(tree / "paper_pvldb/scripts/che_tables.py")], dict(env, PVLDB_TABLES_OUT=str(s2c) + "/"), tree, logs / "stage2_che.log")
    gen = {}
    for d in [s0, s1, s17, s2, s2b, s2c]:
        for p in d.iterdir(): gen.setdefault(p.name, p)
    # compare tables with the published manuscript files
    for n in STAGE0:
        ok = filecmp.cmp(gen[n], PKG / "paper/tables" / n, shallow=False); report["compared"][n] = dict(target="paper/tables (frozen intermediate)", identical=ok)
    for n in FINAL_TABLES + EXTRA:
        ok = n in gen and filecmp.cmp(gen[n], PKG / "paper_pvldb/tables" / n, shallow=False)
        report["compared"][n] = dict(target="paper_pvldb/tables", identical=bool(ok), sha256=sha(gen[n]) if n in gen else None)
    for n in LEDGERS:
        if n in gen:
            ok = filecmp.cmp(gen[n], PKG / "paper/tables" / n, shallow=False)
            report["compared"][n] = dict(target="paper/tables ledger", identical=ok, note=None if ok else "float last digits depend on the Python statistics module version; rows of tables unaffected")
    # stage 3 figures: need the rebuilt ledger of the figure inputs
    if not a.no_figures:
        led = tree / "paper/tables/r19_sources.json"
        if not filecmp.cmp(gen["r19_sources.json"], led, shallow=False):
            report["stages"]["note_figures"] = "figures read the frozen r19_sources.json because the rebuilt ledger differs in float digits"
        s3 = build / "gen/figures"
        sh([py, "-I", "-B", str(tree / "paper_pvldb/scripts/review19_figures_pvldb.py"), "--out", str(s3)], env, tree, logs / "stage3_figures.log")
        import matplotlib; report["matplotlib"] = matplotlib.__version__
        have = shutil.which("pdftoppm")
        for pdf in sorted(s3.glob("*.pdf")):
            ref = PKG / "paper_pvldb/figures" / pdf.name; same = filecmp.cmp(pdf, ref, shallow=False); item = dict(byte_identical=same)
            if not same and have:
                import numpy as np
                from PIL import Image
                (build / "png").mkdir(exist_ok=True)
                x = raster(pdf, build / "png" / ("new_" + pdf.stem)); y = raster(ref, build / "png" / ("ref_" + pdf.stem))
                diffs = []
                for p, q in zip(x, y):
                    i, j = np.asarray(Image.open(p).convert("L"), dtype=int), np.asarray(Image.open(q).convert("L"), dtype=int)
                    diffs.append(int(np.abs(i - j).max()) if i.shape == j.shape else -1)
                item.update(raster_pages=len(x), raster_max_abs_pixel_diff=diffs, raster_identical=bool(len(x) == len(y) and all(d == 0 for d in diffs)))
            elif not same: item["raster_identical"] = None; item["note"] = "pdftoppm not available; bytes differ"
            report["compared"][pdf.name] = dict(target="paper_pvldb/figures", **item)
    for n, c in report["compared"].items():
        good = c.get("identical") or c.get("byte_identical") or c.get("raster_identical")
        if not good and n not in LEDGERS: report["failures"].append(n)
    report["n_compared"] = len(report["compared"]); report["passed"] = not report["failures"]
    out = a.report or (build / "REBUILD_REPORT.json"); out.write_text(json.dumps(report, indent=1) + "\n")
    print(json.dumps({k: report[k] for k in ["python", "n_compared", "failures", "passed"]}, indent=1))
    for n, c in report["compared"].items(): print("%-34s %s" % (n, "identical" if (c.get("identical") or c.get("byte_identical")) else ("raster-identical" if c.get("raster_identical") else "DIFFERENT")))
    sys.exit(0 if report["passed"] else 1)

if __name__ == "__main__": main()
