"""E7 summary: tuned time key vs tuned session key, FINAL bytes. usage: python -I summarize_e7.py <e7 dir>. Writes e7_ratios.csv. Falsifier: time/sess stays under 2 at N_a = 400."""
import csv, glob, os, sys
D = sys.argv[1]; rows = [r for f in sorted(glob.glob(os.path.join(D, "e7_cells_slot?.csv"))) for r in csv.DictReader(open(f)) if r["state"] == "final"]
F = {(r["tag"], r["order"], r["view"], r["key"], r["cfg_name"]): r for r in rows}; out = []
for (tag, order, view, key, cfg), r in sorted(F.items()):
    if key != "sess": continue
    t = F.get((tag, order, view, "time", cfg))
    if t: out.append(dict(tag=tag, order=order, mean_active=r.get("mean_active", ""), view=view, window=cfg, sess_MB=round(int(r["bytes"]) / 1e6, 3), time_MB=round(int(t["bytes"]) / 1e6, 3), time_over_sess=round(int(t["bytes"]) / int(r["bytes"]), 3),
                          merge_peak_sess_GiB=round(float(r["merge_peak_all_B"]) / 2**30, 2), merge_peak_time_GiB=round(float(t["merge_peak_all_B"]) / 2**30, 2), failed=int(float(r["failed_all"])) + int(float(t["failed_all"]))))
if out:
    w = csv.DictWriter(open(os.path.join(D, "e7_ratios.csv"), "w", newline=""), list(out[0])); w.writeheader(); w.writerows(out)
for o in out: print(*o.values(), sep=" | ")
