"""E2 summary. usage: python -I summarize_e2.py <results/eab/rev10/e2 dir>. Writes e2_final.csv (one row per cell, FINAL), e2_gate.csv, e2_repro.csv, e2_memory_fit.csv; prints the tables."""
import csv, glob, os, sys, math, statistics as st
D = sys.argv[1]; REV9 = os.path.join(D, "..", "..", "rev9", "i1_tuned", "tuned_cells.csv")
rows = [r for f in sorted(glob.glob(os.path.join(D, "e2_cells_slot?.csv"))) for r in csv.DictReader(open(f))]
fin = {}; mer = {}; pre = {}
for r in rows:
    k = (r["tag"], r["view"], r["key"], r["cfg_name"])
    {"final": fin, "merged": mer, "premerge": pre}[r["state"]][k] = r
G = 2 ** 30; out = []
for k, r in sorted(fin.items()):
    m, p = mer.get(k, {}), pre.get(k, {})
    out.append(dict(tag=k[0], view=k[1], key=k[2], cfg=k[3], premerge_B=p.get("bytes"), merged_B=m.get("bytes"), final_B=r["bytes"], final_MB=round(int(r["bytes"]) / 1e6, 3), uncompressed_B=r.get("uncompressed_B"), parts_premerge=p.get("parts"),
                    parts_merged=m.get("parts"), merge_peak_GiB=round(float(r["merge_peak_all_B"]) / G, 3), bg_peak_GiB=round(float(r.get("bg_merge_peak_B") or 0) / G, 3), failed_merges=r["failed_all"],
                    rss_load_GiB=round(float(p.get("rss_load_B") or 0) / G, 3), rss_merge_GiB=round(float(m.get("rss_merge_B") or 0) / G, 3), rss_final_GiB=round(float(r["rss_final_B"]) / G, 3), idle_rss_GiB=round(float(r["idle_rss_B"]) / G, 3),
                    settle_s=m.get("settle_s"), settle_timeout=m.get("settle_timeout"), optimize_s=r["optimize_s"], max_part_B_merged=m.get("max_part_B"), loadavg=r["loadavg_start"]))
w = csv.DictWriter(open(os.path.join(D, "e2_final.csv"), "w", newline=""), list(out[0])); w.writeheader(); w.writerows(out)
F = {(o["tag"], o["view"], o["key"], o["cfg"]): o for o in out}
# gate
gate = []
for (t, v, key, c), o in sorted(F.items()):
    if c != "percol": continue
    b = F.get((t, v, key, "B128")); b1 = F.get((t, v, key, "B1")); b16 = F.get((t, v, key, "B16")); w0 = F.get((t, v, key, "B128w0"))
    if not b: continue
    gain16 = (b1["final_B"] and b16) and (int(b1["final_B"]) - int(b16["final_B"])) / max(1, int(b1["final_B"]) - int(b["final_B"]))
    gate.append(dict(tag=t, view=v, key=key, B128_bytes=b["final_B"], percol_bytes=o["final_B"], percol_over_B128=round(int(o["final_B"]) / int(b["final_B"]), 4), B128_peak_GiB=b["merge_peak_GiB"], percol_peak_GiB=o["merge_peak_GiB"],
                     peak_ratio=round(o["merge_peak_GiB"] / b["merge_peak_GiB"], 3), B128_rss_merge=b["rss_merge_GiB"], percol_rss_merge=o["rss_merge_GiB"], B1_bytes=b1 and b1["final_B"], B16_bytes=b16 and b16["final_B"],
                     B16_gain_fraction_of_B128_gain=round(gain16, 3) if gain16 is not False and gain16 is not None else "", B16_over_B128=round(int(b16["final_B"]) / int(b["final_B"]), 3) if b16 else "", B16_gain_fraction_log=round(math.log(int(b1["final_B"]) / int(b16["final_B"])) / math.log(int(b1["final_B"]) / int(b["final_B"])), 3) if (b16 and b1 and int(b1["final_B"]) > int(b["final_B"])) else "",
                     B128w0_over_B128=round(int(w0["final_B"]) / int(b["final_B"]), 3) if w0 else ""))
if gate:
    w = csv.DictWriter(open(os.path.join(D, "e2_gate.csv"), "w", newline=""), list(gate[0])); w.writeheader(); w.writerows(gate)
# repro vs rev9 (tuned B128: ZSTD(3,27) -> cfg B128, ZSTD(3) -> B128w0), FINAL real
rp = []
if os.path.exists(REV9):
    r9 = {}
    for r in csv.DictReader(open(REV9)):
        if r["order"] == "real" and r["state"] == "final" and r["block_MiB"] == "128": r9[(r["tag"], r["view"], r["key"], r["codec"])] = int(r["bytes"])
    for (t, v, key, c), o in sorted(F.items()):
        cd = {"B128": "ZSTD(3, 27)", "B128w0": "ZSTD(3)"}.get(c)
        if cd and (t, v, key, cd) in r9: rp.append(dict(tag=t, view=v, key=key, cfg=c, rev10_B=o["final_B"], rev9_B=r9[(t, v, key, cd)], ratio=round(int(o["final_B"]) / r9[(t, v, key, cd)], 5)))
    if rp:
        w = csv.DictWriter(open(os.path.join(D, "e2_repro.csv"), "w", newline=""), list(rp[0])); w.writeheader(); w.writerows(rp)
# memory vs B
fit = []
for v in ("req", "msg"):
    for key in ("sess", "time"):
        for c in ("B1", "B4", "B16", "B64", "B128", "B128w0", "percol"):
            xs = [o for (t, vv, kk, cc), o in F.items() if vv == v and kk == key and cc == c]
            if xs: fit.append(dict(view=v, key=key, cfg=c, n=len(xs), peak_GiB_min=min(x["merge_peak_GiB"] for x in xs), peak_GiB_median=round(st.median(x["merge_peak_GiB"] for x in xs), 3), peak_GiB_max=max(x["merge_peak_GiB"] for x in xs),
                                   rss_merge_GiB_median=round(st.median(x["rss_merge_GiB"] for x in xs), 3), rss_final_GiB_median=round(st.median(x["rss_final_GiB"] for x in xs), 3), idle_rss_GiB_median=round(st.median(x["idle_rss_GiB"] for x in xs), 3), failed_total=sum(int(x["failed_merges"]) for x in xs)))
if fit:
    w = csv.DictWriter(open(os.path.join(D, "e2_memory_fit.csv"), "w", newline=""), list(fit[0])); w.writeheader(); w.writerows(fit)
for name, tb in (("GATE", gate), ("REPRO", rp), ("MEMORY vs cfg", fit)):
    print("==", name)
    for r in tb: print(*r.values(), sep=" | ")
print("cells with FINAL:", len(out), "failed merges total:", sum(int(o["failed_merges"]) for o in out))
