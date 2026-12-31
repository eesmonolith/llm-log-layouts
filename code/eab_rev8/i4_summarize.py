"""rev8 item 4: summary of OPTIMIZE FINAL cost per window and view. usage: python -I code/eab_rev8/i4_summarize.py"""
import os, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R = os.path.join(ROOT, "results/eab"); O = os.path.join(R, "rev8/i4_optimize")
d = pd.read_csv(os.path.join(O, "optimize_cost.csv")); pd.set_option("display.width", 280)
M = pd.read_csv(os.path.join(R, "rev7/matrix_all.csv"))
def m(t, view, o, l): return float(M[(M.tag == t) & (M.view == view) & (M.order == o) & (M.layout == l)].MB.iloc[0])
rows = []
for _, r in d.iterrows():
    fin = r.optimize_after_bytes
    o = dict(tag=r["tag"], order=r["order"], view=r["view"], mode=r["mode"], requests=r.requests, end_of_load_MB=round(r.end_of_load_bytes / 1e6, 2), end_of_load_parts=r.end_of_load_parts,
             settled_MB=round(r.settled_bytes / 1e6, 2) if pd.notna(r.get("settled_bytes")) else "", settled_parts=r.get("settled_parts", ""), settle_s=r.get("settle_s", ""), bg_merges=r.get("bg_n_merges", ""),
             bg_merge_read_compressed_MB=round(r.bg_merge_read_compressed_B / 1e6, 1) if pd.notna(r.get("bg_merge_read_compressed_B")) else "", bg_merge_written_compressed_MB=round(r.bg_merge_written_compressed_B / 1e6, 1) if pd.notna(r.get("bg_merge_written_compressed_B")) else "",
             optimize_wall_s=r.optimize_s, optimize_before_MB=round(r.optimize_before_bytes / 1e6, 2), optimize_before_parts=r.optimize_before_parts, final_MB=round(fin / 1e6, 2), final_parts=r.optimize_after_parts,
             opt_merges=r.opt_n_merges, opt_read_compressed_MB=round(r.opt_merge_read_compressed_B / 1e6, 1), opt_written_compressed_MB=round(r.opt_merge_written_compressed_B / 1e6, 1), opt_read_uncompressed_MB=round(r.opt_merge_read_uncompressed_B / 1e6, 1),
             opt_written_over_final=round(r.opt_merge_written_compressed_B / fin, 2), peak_MB_active_plus_inactive=round(r.optimize_peak_bytes_active_plus_inactive / 1e6, 1), peak_over_final=round(r.optimize_peak_bytes_active_plus_inactive / fin, 2),
             rev7_final_MB=m(r["tag"], r["view"], "real" if r["order"] == "real" else "bulk", "CH session key, OPTIMIZE FINAL"), rev7_merged_bg_MB=m(r["tag"], r["view"], "real" if r["order"] == "real" else "bulk", "CH session key, merged"),
             rev7_premerge_MB=m(r["tag"], r["view"], "real" if r["order"] == "real" else "bulk", "CH session key, pre-merge"), loadavg_start=r.loadavg_cell_start, load_ok_lt4=r.load_ok_lt4)
    rows.append(o)
o = pd.DataFrame(rows); o.to_csv(os.path.join(O, "optimize_summary.csv"), index=False)
print(o[["tag", "view", "mode", "end_of_load_MB", "end_of_load_parts", "settled_MB", "settle_s", "optimize_before_parts", "optimize_wall_s", "final_MB", "opt_read_compressed_MB", "opt_written_compressed_MB", "opt_written_over_final", "peak_over_final", "loadavg_start"]].to_string())
