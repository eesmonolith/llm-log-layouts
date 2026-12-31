"""shared helpers of the rev8 scripts: load average gate, csv append, env8 patch."""
import os, sys, time, csv, json
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); ROOT = os.path.dirname(CODE)
sys.path.insert(0, CODE); sys.path.insert(0, HERE)
ROOT = os.environ.get("EAB_ROOT") or ROOT   # Linux rerun: work tree and output directory from the environment
RES = os.environ.get("EAB8_OUT") or os.path.join(ROOT, "results", "eab", "rev8"); SCR = os.path.join(ROOT, "processed", "eab", "rev8")
def wait_load(limit=4.0, max_wait=600, poll=15):
    """block until the 1-min load average < limit (at most max_wait s). Returns (load1 at start of the cell, seconds waited, ok)"""
    if os.environ.get("EAB8_NOWAIT"): max_wait = 0     # smoke tests / byte-only runs
    max_wait = min(max_wait, float(os.environ.get("EAB8_MAXWAIT", "45")))   # the laptop load rarely drops below 4 (desktop background services); wait at most 45 s, then run and log the load
    t0 = time.time()
    while True:
        l1 = os.getloadavg()[0]
        if l1 < limit or time.time() - t0 > max_wait: return round(l1, 2), round(time.time() - t0, 1), l1 < limit
        time.sleep(poll)
def append_csv(path, row):
    """append one row; if the row has columns the file does not have yet, rewrite the file with the union header (earlier rows get empty cells)"""
    old = list(csv.DictReader(open(path))) if os.path.exists(path) else []
    keys = list(old[0].keys()) if old else []
    for k in row:
        if k not in keys: keys.append(k)
    if old and set(keys) != set(old[0].keys()):
        with open(path, "w", newline="") as fh:
            w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(old); w.writerow(row)
    else:
        with open(path, "a", newline="") as fh:
            w = csv.DictWriter(fh, keys, restval="", extrasaction="ignore")
            if not old: w.writeheader()
            w.writerow(row)
def done_keys(path, cols):
    if not os.path.exists(path): return set()
    return {tuple(r[c] for c in cols) for r in csv.DictReader(open(path))}
WINDOWS = {"d0224": "exgentic", "d0128": "exgentic", "v2d0224": "exgentic", "v2d0503": "exgentic", "v2d0423": "exgentic", "v2d0128": "exgentic", "v2r0125": "exgentic",
           "v2r0412": "exgentic", "v2r0421": "exgentic", "ohs21": "openhands", "ohs22": "openhands"}
