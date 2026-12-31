"""rev7 item 7 (W5): document how the existing Exgentic windows relate to the population of days and draw uniformly random one-day v2 windows with a seeded RNG.
Input: results/eab/rev6/real_agent/candidates/exgentic_v2_sessions.csv (one row per session: first/last span start, ok spans, estimated API bytes), written by code/eab_rev6/v2_scan.py.
Day = UTC calendar day of the session's first span start (the loader's subset rule is the first END time; the two agree for >99% of sessions, the staged session counts differ slightly, see loader_stats).
Eligibility for the random draw: not one of the four already staged v2 days, >= 20 sessions, estimated API bytes <= 3.5 GB (laptop disk/time cap; the largest day, 6.25 GB, is excluded by this cap).
Draw: numpy.random.default_rng(SEED).choice(eligible days, 3, replace=False), SEED = 20261102.
Output: results/eab/rev7/windows/{day_table.csv, draw.json}"""
import csv, collections, datetime as dt, json, os
import numpy as np
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SEED = 20261102
rows = list(csv.DictReader(open(os.path.join(ROOT, "results/eab/rev6/real_agent/candidates/exgentic_v2_sessions.csv"))))
D = collections.defaultdict(lambda: dict(sessions=0, ok_spans=0, api_bytes_est=0, iv=[]))
for r in rows:
    d = dt.datetime.fromtimestamp(float(r["t_first"]), dt.timezone.utc).strftime("%Y-%m-%d"); x = D[d]
    x["sessions"] += 1; x["ok_spans"] += int(r["n_ok"]); x["api_bytes_est"] += int(r["api_bytes_est"]); x["iv"].append((float(r["t_first"]), float(r["t_last_start"])))
USED = {"2026-01-28": "v2d0128", "2026-02-24": "v2d0224", "2026-04-23": "v2d0423", "2026-05-03": "v2d0503"}
out = []
for d in sorted(D):
    iv = D[d]["iv"]; ev = sorted([(a, 1) for a, b in iv] + [(b, -1) for a, b in iv]); c = m = 0
    for _, k in ev: c += k; m = max(m, c)
    out.append(dict(day=d, sessions=D[d]["sessions"], ok_spans=D[d]["ok_spans"], api_GB_est=round(D[d]["api_bytes_est"] / 1e9, 3), peak_concurrent_sessions=m, staged_as=USED.get(d, "")))
byte_rank = {r["day"]: i + 1 for i, r in enumerate(sorted(out, key=lambda r: -r["api_GB_est"]))}
conc_rank = {r["day"]: i + 1 for i, r in enumerate(sorted(out, key=lambda r: -r["peak_concurrent_sessions"]))}
for r in out: r["rank_by_api_bytes"] = byte_rank[r["day"]]; r["rank_by_peak_concurrency"] = conc_rank[r["day"]]
elig = [r["day"] for r in out if r["day"] not in USED and r["sessions"] >= 20 and r["api_GB_est"] <= 3.5]
rng = np.random.default_rng(SEED); pick = sorted(rng.choice(elig, 3, replace=False).tolist())
od = os.path.join(ROOT, "results/eab/rev7/windows"); os.makedirs(od, exist_ok=True)
with open(os.path.join(od, "day_table.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, list(out[0])); w.writeheader(); w.writerows(out)
json.dump(dict(seed=SEED, days_total=len(out), eligible=elig, n_eligible=len(elig), picked=pick, rule="not already staged, >=20 sessions, est API bytes <= 3.5 GB"), open(os.path.join(od, "draw.json"), "w"), indent=1)
for r in out: print(r)
print("eligible", len(elig), elig); print("picked", pick)
