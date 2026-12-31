"""Persist the "AGG" / "AGG2" fact lines printed by paper/scripts/eab_aggregate.py and eab_phase2.py as CSV, WITHOUT modifying paper/.
The scripts are read and executed from memory with two changes: (1) every `fact(...)` call is also recorded, (2) open() in write mode on a
path under paper/ is redirected to a scratch directory (the scripts also write paper/tables/*.tex; those writes are discarded).
usage: python -I code/eab_rev5/facts_export.py   -> results/eab/rev5/facts/{facts_agg.csv,facts_agg2.csv,facts_agg.txt,facts_agg2.txt}
Columns: key, value, source (the file named in the script), script. The text files are the unmodified stdout."""
import builtins, contextlib, csv, io, os, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE))
PAPER = os.path.join(ROOT, "paper"); OUT = os.path.join(ROOT, "results", "eab", "rev5", "facts"); os.makedirs(OUT, exist_ok=True)
SCR = tempfile.mkdtemp(prefix="facts_scratch_")
real_open = builtins.open
def guarded_open(f, mode="r", *a, **k):
    if isinstance(f, (str, os.PathLike)) and any(c in mode for c in "wax+") and os.path.abspath(str(f)).startswith(PAPER + os.sep):
        f = os.path.join(SCR, os.path.basename(str(f)))
    return real_open(f, mode, *a, **k)
PAT = 'print(f"{key:58s} {val}    [{src}]")'
for name, tag in (("eab_aggregate.py", "agg"), ("eab_phase2.py", "agg2")):
    path = os.path.join(PAPER, "scripts", name)
    code = real_open(path).read()
    assert PAT in code, name
    code = code.replace(PAT, "_REC.append((key, val, src)); " + PAT)
    rec = []
    g = {"__name__": "__main__", "__file__": path, "_REC": rec}
    buf = io.StringIO()
    builtins.open = guarded_open
    try:
        with contextlib.redirect_stdout(buf):
            exec(compile(code, path, "exec"), g)
    finally:
        builtins.open = real_open
    real_open(os.path.join(OUT, f"facts_{tag}.txt"), "w").write(buf.getvalue())
    with real_open(os.path.join(OUT, f"facts_{tag}.csv"), "w", newline="") as fh:
        w = csv.writer(fh); w.writerow(["key", "value", "source", "script"])
        for k, v, s in rec: w.writerow([k, v, s, name])
    print(name, "facts", len(rec), "lines", len(buf.getvalue().splitlines()))
print("scratch (discarded table writes):", sorted(os.listdir(SCR)))
