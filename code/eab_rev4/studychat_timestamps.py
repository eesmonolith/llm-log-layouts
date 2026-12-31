"""Timestamp semantics of StudyChat (aggregates only): resolution, ties, offset to chatStartTime (zone), intra-chat gaps, request rate. -> results/eab/rev4/studychat_timestamps.json"""
import collections, datetime as dt, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np
from eab.common import DS, ROOT
rows = []
for l in open(f"{DS}/StudyChat/data.jsonl", encoding="utf-8"):
    d = json.loads(l); rows.append((d["chatId"], d["interactionCount"], int(d["timestamp"]), d["chatStartTime"], d.get("semester")))
ts = np.array([r[2] for r in rows], dtype=np.int64)
by = collections.defaultdict(list)
for r in rows: by[r[0]].append(r)
off, gaps, nonmono, dup = [], [], 0, 0
for c, rs in by.items():
    rs.sort(key=lambda x: (x[1], x[2])); t = [x[2] for x in rs]
    nonmono += any(b < a for a, b in zip(t, t[1:])); dup += len({x[1] for x in rs}) != len(rs)
    gaps += [(b - a) / 1000 for a, b in zip(t, t[1:])]
    cs = dt.datetime.fromisoformat(rs[0][3]).replace(tzinfo=dt.timezone.utc).timestamp() * 1000
    off.append((rs[0][2] - cs) / 3.6e6)
off, g = np.array(off), np.array(gaps)
hrs = ((ts // 3600000) % 24).astype(int)
out = {"requests": len(rows), "chats": len(by), "type": "int Unix epoch ms (UTC)", "span_utc": [str(dt.datetime.utcfromtimestamp(ts.min() / 1000)), str(dt.datetime.utcfromtimestamp(ts.max() / 1000))],
       "frac_ms_part_zero": float((ts % 1000 == 0).mean()), "global_ties": int(len(ts) - len(np.unique(ts))), "chats_with_nonmonotone_ts_vs_interactionCount": int(nonmono),
       "chats_with_duplicate_interactionCount": int(dup),
       "first_ts_minus_chatStartTime_hours_pct_0_1_50_99": [round(float(x), 3) for x in np.percentile(off, [0, 1, 50, 99])],
       "interpretation": "chatStartTime is a naive local (US/Eastern: UTC-4 in daylight time, UTC-5 in winter) string; timestamp is UTC epoch ms. Whether the clock is client or server is not stated by the dataset card",
       "intra_chat_gap_s_pct_1_10_50_90_99": [round(float(x), 1) for x in np.percentile(g, [1, 10, 50, 90, 99])],
       "requests_per_hour_of_day_utc": [int((hrs == h).sum()) for h in range(24)]}
json.dump(out, open(os.path.join(ROOT, "results", "eab", "rev4", "studychat_timestamps.json"), "w"), indent=1)
print(json.dumps({k: v for k, v in out.items() if k != "requests_per_hour_of_day_utc"}, indent=1))
