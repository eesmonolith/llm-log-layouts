#!/usr/bin/env python3
"""Stage 0 of the table rebuild: the three intermediate tables that later generators read as inputs.

  d9_windows.tex, d9_cross_seed_rows.tex, d9_viewratio.tex   <- paper/scripts/draft9_tables.py (functions t_windows, t_cross, t_viewratio)
  d16_viewratio_rows.tex                                     <- paper/scripts/review16_mark_reversals.py (dagger marks on d9_viewratio.tex)

draft9_tables.py builds 14 more tables that no PVLDB table uses; they are skipped here because some of their inputs are not public.
The generator code is the research code, imported unchanged; only the output directory is redirected (module global TAB).
usage: python3 scripts/upstream_tables.py --root TREE --out DIR
TREE contains paper/scripts/{draft9_tables,review16_mark_reversals}.py and results/.   Requires numpy and pandas.
"""
import argparse, importlib.util, os, re, sys
from pathlib import Path

ap = argparse.ArgumentParser(); ap.add_argument("--root", type=Path, required=True); ap.add_argument("--out", type=Path, required=True); a = ap.parse_args()
root = a.root.resolve(); out = a.out.resolve(); out.mkdir(parents=True, exist_ok=True)
spec = importlib.util.spec_from_file_location("draft9_tables", root / "paper/scripts/draft9_tables.py")
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
assert Path(m.ROOT).resolve() == root, (m.ROOT, root)
m.TAB = str(out)
m.t_windows(); m.t_viewratio(); m.t_cross()
# review16_mark_reversals.py is a script with fixed output paths under ROOT/paper/tables; run its text with the output path redirected
src = (root / "paper/scripts/review16_mark_reversals.py").read_text()
src = src.replace("ROOT/'paper/tables/d9_viewratio.tex'", "Path(%r)/'d9_viewratio.tex'" % str(out))
src = src.replace("(ROOT/'paper/tables/d16_viewratio_rows.tex')", "(Path(%r)/'d16_viewratio_rows.tex')" % str(out))
src = src.replace("(ROOT/'paper/tables/d16_viewratio_markers.json')", "(Path(%r)/'d16_viewratio_markers.json')" % str(out))
assert src.count(str(out)) == 3
g = {"__file__": str(root / "paper/scripts/review16_mark_reversals.py"), "__name__": "__main__"}
exec(compile(src, "review16_mark_reversals.py", "exec"), g)
