"""Full-pass workload profiles -> results/eab/workloads.csv (aggregates only).

usage: python -I -m eab.profile_all [names...]        # profiles (one process per workload)
       python -I -m eab.profile_all --collect           # merge profile.json files into the CSV
"""
import csv
import json
import os
import subprocess
import sys

from .common import CODE, PROCESSED, RESULTS
from . import loaders as L

COLS = ["workload", "kind", "public", "api_view", "ts", "users_semantics", "sessions", "requests", "messages",
        "context_occurrences", "api_view_bytes", "message_view_bytes", "content_bytes", "api_over_msg",
        "nctx_over_msgs", "mutated_requests", "dropped_tail_msgs", "tokens_distinct", "tokens_billed_context",
        "tenants", "users", "tools", "ts_span_days",
        "req_per_session_mean", "req_per_session_p50", "req_per_session_p90", "req_per_session_p99",
        "req_per_session_max", "msgs_per_session_p50", "msgs_per_session_p90", "msgs_per_session_max",
        "api_bytes_per_session_p50", "api_bytes_per_session_p99", "api_bytes_per_session_max", "profile_s",
        "notes"]


def collect():
    rows = []
    for name, w in L.REGISTRY.items():
        p = os.path.join(PROCESSED, name, "profile.json")
        if not os.path.exists(p):
            continue
        s = json.load(open(p))["summary"]
        r = {"workload": name, "kind": w.kind, "public": w.public, "api_view": w.api_view, "ts": w.ts,
             "users_semantics": w.users, "notes": w.notes}
        for k in COLS:
            if k in s:
                r[k] = s[k]
        for grp in ("req_per_session", "msgs_per_session", "api_bytes_per_session"):
            for q, v in s.get(grp, {}).items():
                if f"{grp}_{q}" in COLS:
                    r[f"{grp}_{q}"] = v
        rows.append(r)
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "workloads.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, COLS)
        w.writeheader()
        w.writerows(rows)
    return rows


def main():
    args = sys.argv[1:]
    if args == ["--collect"]:
        collect()
        return
    if len(args) == 1 and args[0] in L.REGISTRY:
        from .stage import profile
        s = profile(args[0])
        print(args[0], {k: s[k] for k in ("sessions", "requests", "api_view_bytes", "message_view_bytes",
                                          "profile_s")}, flush=True)
        return
    names = args or list(L.REGISTRY)
    procs = []
    par = int(os.environ.get("EAB_PAR", "4"))
    os.makedirs(os.path.join(RESULTS, "logs"), exist_ok=True)
    pending = list(names)
    while pending or procs:
        while pending and len(procs) < par:
            n = pending.pop(0)
            log = open(os.path.join(RESULTS, "logs", f"profile_{n}.log"), "w")
            procs.append((n, subprocess.Popen([sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "profile_all", n], cwd=CODE,
                                              stdout=log, stderr=subprocess.STDOUT)))
        for n, p in list(procs):
            if p.poll() is not None:
                print(n, "exit", p.returncode, flush=True)
                procs.remove((n, p))
        import time
        time.sleep(2)
    collect()


if __name__ == "__main__":
    main()
