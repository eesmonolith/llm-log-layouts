"""design5: re-evaluate the keep-or-normalize rule of design4_rules.py with MEASURED sampled r1 on the real slices.

Identical to code/eab_arrival/design4_rules.py (same cells, labels, law, metrics), except r1_factors: a cell whose own (workload, tag)
has session-sample draws in results/eab/rev5/r1_sample_slices.csv (StudyChat smoke_v2 = 727-session subset, WildChat
real_day_20231029, real_week_20240331, real_week_20230605) uses the factor of its own tag (r1_source = measured_own); every other
cell keeps the design-4 factor (rev4 r1_sample.csv: measured on the sampled tag, transferred elsewhere). Draws 0..9 are used.
usage: python3 -I code/eab_rev5/design5_rules.py   -> results/eab/rev5/design5/rules/ (scope_cells.csv copied from design4)"""
import os, shutil, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pandas as pd
from eab_arrival import design4_rules as R4

OUT = os.path.join(R4.ROOT, "results", "eab", "rev5", "design5", "rules"); os.makedirs(OUT, exist_ok=True)
shutil.copyfile(os.path.join(R4.ROOT, "results", "eab", "rev5", "design4", "scope_cells.csv"), os.path.join(OUT, "scope_cells.csv"))
SL = pd.read_csv(os.path.join(R4.EAB, "rev5", "r1_sample_slices.csv"))
OWN = set(zip(SL.workload, SL.tag))
_orig = R4.r1_factors


def r1_factors(cells):
    out, src = _orig(cells)
    src = np.array(src, dtype=object)
    full = {(r.workload, r.tag): r for r in SL[SL.frac == 1.0].itertuples()}
    idx = [i for i, c in enumerate(cells.itertuples()) if (c.workload, c.tag) in OWN]
    for i in idx:
        c = cells.iloc[i]
        src[i] = "measured_own" if c.layout == "zstd_stream" and c.config in ("z3_default", "z3_long31") else "own_tag_transferred_layout"
    for (f, d), fac in out.items():
        for i in idx:
            c = cells.iloc[i]
            x = SL[(SL.workload == c.workload) & (SL.tag == c.tag) & np.isclose(SL.frac, f) & (SL.draw == d)]
            col = "r1_z3_long31" if c.config in ("z3_long27", "z3_long31") else "r1_z3_default"
            fac[i] = float(x[col].iloc[0]) / getattr(full[(c.workload, c.tag)], col)
    return out, src


R4.r1_factors = r1_factors
if __name__ == "__main__":
    R4.main(OUT)
    rc = pd.read_csv(os.path.join(OUT, "rule_cells.csv"))
    print(rc.groupby(["set", "r1_source"]).size().to_string())
