#!/usr/bin/env python3
"""Inventory of existing PUBLIC measured FINAL cells (read-only on results/eab). Output results/pvldb_che/cells_measured.csv
Columns: cell_id, family, dataset, tag, order, view, key, cfg, measured_final_B, measured_rows, source.
families: rev14 (4 replay sets), e2 (ohs21 sweep), i1 (ohs21/ohs22 tuned, bulk+real), e7 (SWE-agent / SWE-rebench 3 GB schedules), rev5 (SWE-rebench 3 GB sess key)."""
import os as _os
import csv, collections, os
ROOT = _os.environ.get("EAB_ROOT") or str(__import__("pathlib").Path(__file__).resolve().parents[2]); E = ROOT + "/results/eab/"
rows = []
def add(**k): rows.append(k)
# rev14
LAB = {"general_chat": "WildChat", "tool_trajectories": "ToolBench", "one_turn_negative": "single-turn", "oh_anchor": "OH replay (public)"}
for d, lab in LAB.items():
    seen = {}
    for r in csv.DictReader(open(E + f"rev14/20261109_generalization_v1/{d}/cells.csv")):
        if r["state"] != "final": continue
        seen[(r["view"], r["key"], r["cfg_name"])] = r
    for (v, k, c), r in seen.items():
        add(family="rev14", dataset=lab, tag=d, order="replay", view=v, key=k, cfg=c, measured_final_B=int(r["bytes"]), measured_rows=int(r["rows"]), source=f"rev14/20261109_generalization_v1/{d}/cells.csv")
# e2 (ohs21)
for r in csv.DictReader(open(E + "rev10/e2/e2_final.csv")):
    if r["tag"] != "ohs21": continue
    add(family="e2", dataset="ohs21", tag="ohs21", order="real", view=r["view"], key=r["key"], cfg=r["cfg"], measured_final_B=int(r["final_B"]), measured_rows="", source="rev10/e2/e2_final.csv")
# i1 tuned
seen = {}
for r in csv.DictReader(open(E + "rev9/i1_tuned/tuned_cells.csv")):
    if r["tag"] in ("ohs21", "ohs22") and r["state"] == "final" and r["partition"] == "none" and r["cap_MiB"] == "default":
        seen[(r["tag"], r["view"], r["order"], r["key"], r["codec"])] = r
for (t, v, o, k, c), r in seen.items():
    add(family="i1", dataset=t, tag=t, order=o, view=v, key=k, cfg=("W2" if c == "ZSTD(3)" else "W128"), measured_final_B=int(r["bytes"]), measured_rows=int(r["n_sessions"]) * 0 or "", source="rev9/i1_tuned/tuned_cells.csv")
# e7
for s in (0, 1, 2):
    seen = {}
    for r in csv.DictReader(open(E + f"rev10/e7/e7_cells_slot{s}.csv")):
        if r["state"] == "final": seen[(r["tag"], r["view"], r["order"], r["key"], r["cfg_name"])] = r
    for (t, v, o, k, c), r in seen.items():
        add(family="e7", dataset={"full3g_r4": "SWE-agent 3GB", "full3g_v2": "SWE-rebench 3GB"}[t], tag=t, order=o, view=v, key=k, cfg=c, measured_final_B=int(r["bytes"]), measured_rows=int(r["rows"]), source=f"rev10/e7/e7_cells_slot{s}.csv")
# rev5 SWE-rebench 3 GB, sess key
seen = {}
for r in csv.DictReader(open(E + "rev5/blocks/sorted_tuned.csv")):
    if r["tag"] == "full3g_v2" and r["codec"] == "ZSTD(3)" and r["final_bytes"]:
        seen[(r["view"], r["N"], r["block_MiB"])] = r
for (v, N, b), r in seen.items():
    add(family="rev5", dataset="SWE-rebench 3GB", tag="full3g_v2", order=f"N{N}", view=("req" if v == "api" else "msg"), key="sess", cfg=f"ZSTD3_B{int(float(b))}", measured_final_B=int(r["final_bytes"]), measured_rows="", source="rev5/blocks/sorted_tuned.csv")
for i, r in enumerate(rows): r["cell_id"] = i
with open(ROOT + "/results/pvldb_che/cells_measured.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["cell_id", "family", "dataset", "tag", "order", "view", "key", "cfg", "measured_final_B", "measured_rows", "source"]); w.writeheader(); w.writerows(rows)
print(collections.Counter((r["family"], r["dataset"]) for r in rows), len(rows))
