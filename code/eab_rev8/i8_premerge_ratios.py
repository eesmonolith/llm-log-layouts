"""rev8 item 8a: ClickHouse session key, pre-merge real over (i) pre-merge bulk (what the paper sentence computes), (ii) merged OPTIMIZE FINAL real (what the sentence says), (iii) background-merged real over FINAL real.
Source: results/eab/rev7/matrix_all.csv. usage: python -I code/eab_rev8/i8_premerge_ratios.py"""
import os, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
d = pd.read_csv(os.path.join(ROOT, "results/eab/rev7/matrix_all.csv"))
def v(t, view, o, l): return float(d[(d.tag == t) & (d.view == view) & (d.order == o) & (d.layout == l)].MB.iloc[0])
rows = []
for t in d.tag.unique():
    for view in ("req", "msg"):
        pre_r = v(t, view, "real", "CH session key, pre-merge"); pre_b = v(t, view, "bulk", "CH session key, pre-merge"); fin_r = v(t, view, "real", "CH session key, OPTIMIZE FINAL")
        fin_b = v(t, view, "bulk", "CH session key, OPTIMIZE FINAL"); mg_r = v(t, view, "real", "CH session key, merged")
        rows.append(dict(tag=t, view=view, premerge_real_MB=pre_r, premerge_bulk_MB=pre_b, merged_bg_real_MB=mg_r, final_real_MB=fin_r, final_bulk_MB=fin_b, premerge_real_over_premerge_bulk=round(pre_r / pre_b, 3),
                         premerge_real_over_final_real=round(pre_r / fin_r, 3), premerge_real_over_final_bulk=round(pre_r / fin_b, 3), merged_bg_real_over_final_real=round(mg_r / fin_r, 3)))
o = pd.DataFrame(rows); o.to_csv(os.path.join(ROOT, "results/eab/rev8/i8_spotcheck/chsess_premerge_ratios.csv"), index=False); print(o[o.view == "msg"].to_string())
