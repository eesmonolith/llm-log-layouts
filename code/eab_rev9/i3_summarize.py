"""rev9 item 3 summary: per-column bytes of the Langfuse tables at premerge / merged / final (langfuse_columns.csv; premerge parts are Compact parts, which carry no per-column sizes, so
the premerge row uses the part totals of langfuse_parts_totals.csv) and the input-column compression ratio. Output: langfuse_growth.csv, langfuse_input_column.csv.
usage: python -I code/eab_rev9/i3_summarize.py"""
import os
import pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); O = os.path.join(ROOT, "results/eab/rev9/i3_langfuse")
C = pd.read_csv(os.path.join(O, "langfuse_columns.csv")); T = pd.read_csv(os.path.join(O, "langfuse_parts_totals.csv"))
g = T.pivot_table(index=["tag", "schema", "order"], columns="state", values="bytes_on_disk").reset_index()[["tag", "schema", "order", "premerge", "merged", "final"]]
g["merged_over_premerge"] = (g.merged / g.premerge).round(3); g["final_over_merged"] = (g.final / g.merged).round(3); g["final_over_premerge"] = (g.final / g.premerge).round(3)
for c in ("premerge", "merged", "final"): g[c + "_MB"] = (g[c] / 1e6).round(2)
g.drop(columns=["premerge", "merged", "final"]).to_csv(os.path.join(O, "langfuse_growth.csv"), index=False); print(g.drop(columns=["premerge", "merged", "final"]).to_string())
i = C[C["column"] == "input"].copy(); i["ratio"] = (i.uncompressed_B / i.compressed_B.where(i.compressed_B > 0)).round(2)
rest = C[C["column"] != "input"].groupby(["tag", "schema", "order", "state"]).bytes_on_disk_B.sum().rename("all_other_columns_B").reset_index()
i = i.merge(rest, on=["tag", "schema", "order", "state"], how="left"); i.to_csv(os.path.join(O, "langfuse_input_column.csv"), index=False)
print(i[["tag", "schema", "order", "state", "compressed_B", "uncompressed_B", "ratio", "all_other_columns_B"]].to_string())
