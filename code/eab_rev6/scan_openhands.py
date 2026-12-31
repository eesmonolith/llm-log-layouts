"""Per-run facts of the OpenHands evaluation outputs: sessions, events, share of events with a timestamp, time span, and concurrency from first/last event times of every instance.
usage: python -I code/eab_rev6/scan_openhands.py <openhands_evaluation_outputs dir> <out_csv>"""
import glob, json, os, sys, csv
from datetime import datetime, timezone
import numpy as np
root, out = sys.argv[1:3]
def P(s): return datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()
rows = []
for f in sorted(glob.glob(root + "/outputs/*/*/*/output.jsonl")):
    d = os.path.dirname(f); meta = json.load(open(d + "/metadata.json")); sp = []; ne = nts = 0; first_ts_kinds = set(); nrec = 0; nobs_ts = nobs = 0
    for line in open(f):
        r = json.loads(line); nrec += 1; ts = []
        for e in (x for h in (r.get("history") or []) for x in (h if isinstance(h, list) else [h])):
            ne += 1
            if e.get("observation") is not None: nobs += 1
            if e.get("timestamp"):
                nts += 1; ts.append(P(e["timestamp"]))
                if e.get("observation") is not None: nobs_ts += 1
        if ts: sp.append((min(ts), max(ts)))
    if not sp: continue
    ev = sorted([(a, 1) for a, b in sp] + [(b, -1) for a, b in sp]); c = mx = 0
    for t, x in ev:
        c += x; mx = max(mx, c)
    # mean active at the first-event instants of all sessions (same definition as the harness, on session start times)
    f_ = np.sort([a for a, _ in sp]); l_ = np.sort([b for _, b in sp])
    act = np.searchsorted(f_, f_, side="right") - np.searchsorted(l_, f_, side="left")
    rows.append(dict(run=os.path.basename(d), agent=meta.get("agent_class"), max_iter=meta.get("max_iterations"), records=nrec, sessions_with_ts=len(sp), events=ne, events_with_ts=nts,
                     share_ts=round(nts / ne, 4), obs_with_ts_share=round(nobs_ts / max(nobs, 1), 4), span_h=round((max(b for _, b in sp) - min(a for a, _ in sp)) / 3600, 2),
                     max_concurrent=mx, mean_active_at_session_start=round(float(act.mean()), 1), output_MB=round(os.path.getsize(f) / 1e6, 1)))
    print(rows[-1], flush=True)
with open(out, "w", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0])); w.writeheader(); w.writerows(rows)
