#!/usr/bin/env python3
"""E1/E2 driver: per-column CH-E for every public measured cell of families rev14, e2, i1, rev5 (e7 is run by run_e3.py).
Output (append): results/pvldb_che/raw/est_columns.csv. Usage: run_est.py <family> [tag]
One scan per (family, tag, order, table, key) with all cfgs needed by the measured cells at once."""
import sys, os, csv, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from che_lib import *
fam_sel = sys.argv[1]; tag_sel = sys.argv[2] if len(sys.argv) > 2 else None
cells = [r for r in csv.DictReader(open(OUTDIR + "/cells_measured.csv")) if r["family"] == fam_sel and (tag_sel is None or r["tag"] == tag_sel)]
OUT = OUTDIR + "/raw/est_columns.csv"
W2 = {"B1": ("ZSTD(3, 20)", 1), "B4": ("ZSTD(3, 22)", 4), "B16": ("ZSTD(3, 24)", 16), "B64": ("ZSTD(3, 26)", 64), "B128": ("ZSTD(3, 27)", 128), "B128w0": ("ZSTD(3)", 128)}
def spec(fam, cfg):
    if fam == "rev14": return {"default": ("ZSTD(3)", 1 * MIB), "B16_W16": ("ZSTD(3, 24)", 16 * MIB), "B128_W2": ("ZSTD(3)", 128 * MIB), "B128_W128": ("ZSTD(3, 27)", 128 * MIB)}[cfg]
    if fam == "e2": return "percol" if cfg == "percol" else (W2[cfg][0], W2[cfg][1] * MIB)
    if fam == "i1": return ("ZSTD(3)", 128 * MIB) if cfg == "W2" else ("ZSTD(3, 27)", 128 * MIB)
    if fam == "rev5": return ("ZSTD(3)", (1 if cfg.endswith("B1") else 128) * MIB)
    raise ValueError
def dirpath(fam, tag):
    if fam == "rev14": return STAGED["rev14"] + tag + "/"
    return STAGED[{"ohs21": "openhands", "ohs22": "openhands", "full3g_r4": "swe_agent", "full3g_v2": "swe_rebench"}[tag]] + (tag + "/" if tag.startswith("ohs") else ("full3g_r4/" if tag == "full3g_r4" else "full3g_v2/"))
groups = collections.OrderedDict()
for c in cells:
    key = c["key"]; order = c["order"] if key in ("time",) else ""
    tbls = ["api"] if c["view"] == "req" else ["msg", "req"]
    for t in tbls:
        g = (c["family"], c["tag"], order, t, key)
        groups.setdefault(g, {})[c["cfg"]] = spec(c["family"], c["cfg"])
print(len(groups), "groups", flush=True)
for (fam, tag, order, t, key), cfgs in groups.items():
    harness = "rev14" if fam == "rev14" else "rev10"
    assert free_gb() > 8, "free disk below 8 GB"
    n, dt = run_group(fam, tag, order, t, harness, key, dirpath(fam, tag), cfgs, OUT)
    print(fam, tag, order or "-", t, key, "cfgs", len(cfgs), "rows", n, "wall", round(dt, 1), flush=True)
