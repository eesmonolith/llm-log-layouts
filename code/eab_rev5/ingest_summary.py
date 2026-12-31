"""Summarise results/eab/rev5/ingest/*.csv into compact tables (prints markdown-ready rows). usage: python -I code/eab_rev5/ingest_summary.py"""
import os as _os
import csv, collections, os
R = _os.environ.get("EAB_ROOT", ".") + "/results/eab/rev5/ingest/"
rows = list(csv.DictReader(open(R + "ingest_cells.csv")))
f = lambda x, n=1: "" if x in ("", None) else f"{float(x):.{n}f}"
orders = []
for r in rows:
    if r["order"] not in orders: orders.append(r["order"])
for o in orders:
    print(f"\n### {o}")
    print("| backend | view | req/s | MB/s | handle p50/p95 us | batch flush p50/p95 ms | ack p50/p95 ms | e2e s | stored MB (final) | premerge MB | seen/global entries |")
    for r in rows:
        if r["order"] != o: continue
        print(f"| {r['backend']} | {r['view']} | {f(r['req_per_s'],0)} | {f(r['MB_per_s'],1)} | {f(r['handle_us_p50'],0)}/{f(r['handle_us_p95'],0)} | {f(r['flush_ms_p50'])}/{f(r['flush_ms_p95'])} | {f(r['ack_ms_p50'])}/{f(r['ack_ms_p95'])} | {f(r['e2e_s'])} | {f(float(r['bytes'])/1e6)} | {f(float(r['premerge_bytes'])/1e6) if r.get('premerge_bytes') else ''} | {r.get('seen_entries','')}/{r.get('global_entries','')} |")
