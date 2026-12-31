"""Aggregate tables from results/eab/raw_v2 (phase 2) next to phase-1 numbers (results/eab/matrix.csv).
Writes results/eab/summary_v2/{erasure,q3role,duck_tuning,cold}.csv and prints compact views.
usage: python -I code/eabcli.py summarize_v2
"""
from __future__ import annotations

import csv
import glob
import json
import os
from collections import defaultdict

import numpy as np

from .common import RESULTS

RAW2 = os.path.join(RESULTS, "raw_v2")
OUT = os.path.join(RESULTS, "summary_v2")


def _w(name, rows):
    os.makedirs(OUT, exist_ok=True)
    if not rows:
        return
    cols = list(rows[0].keys())
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    with open(os.path.join(OUT, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, cols)
        w.writeheader()
        w.writerows(rows)


def p1_matrix():
    m = {}
    for r in csv.DictReader(open(os.path.join(RESULTS, "matrix.csv"))):
        m[(r["workload"], r["tag"], r["system"], r["query"])] = r
    return m


def load():
    out = []
    for f in sorted(glob.glob(os.path.join(RAW2, "*.json"))):
        if f.endswith("__cold.json"):
            continue
        out.append(json.load(open(f)))
    return out


def med(xs):
    xs = [x for x in xs if x is not None]
    return round(float(np.median(xs)), 4) if xs else None


def erasure(cells, p1):
    rows = []
    for o in cells:
        q4 = o.get("queries", {}).get("q4")
        if not q4 or "users" not in q4:
            continue
        us = q4["users"][1:]
        base = o["system"].replace("_lwd", "").replace("_mut", "")
        for suf in ("_t1", "_t2", "_t4", "_tall"):
            if base.endswith(suf):
                base = base[: -len(suf)]
        base = {"parquet_api": "parquet_api_zstd", "parquet_norm": "parquet_norm_zstd"}.get(base, base)
        tag1 = o["tag"].replace("_v2", "")
        p1q4 = p1.get((o["workload"], tag1, base, "q4"), {})
        r = {"workload": o["workload"], "tag": tag1, "system": o["system"], "e1_kind": q4.get("e1_kind"),
             "users_timed": len(us), "E1_p50_s": med([u["e1_s"] for u in us]),
             "E1_max_s": max([u["e1_s"] for u in us]) if us else None,
             "derived_maint_p50_s": med([u["derived_maint_s"] for u in us]),
             "phase1_q4_p50_s": round(float(p1q4["p50_ms"]) / 1000, 4) if p1q4.get("p50_ms") else None,
             "E1_invisible_all": all(u.get("visible_after_e1", 0) == 0 for u in q4["users"]),
             "verified_post": q4.get("verified"), "control_markers_found_pre": q4.get("control_found"),
             "control_by_class": json.dumps(q4.get("control_by_class")),
             "found_after_E1_frac": med([1.0 if u.get("found_after_e1") else 0.0 for u in us]) if us and "found_after_e1" in us[0] else None,
             "bytes_before": o.get("bytes_total"), "bytes_after_all": q4.get("bytes_after")}
        steps = [x["step"] for x in us[0]["e2"]] if us else []
        cum = [0.0] * len(us)
        for j, sname in enumerate(steps):
            ts = [u["e2"][j]["s"] for u in us]
            cum = [c + t for c, t in zip(cum, ts)]
            r[f"E2.{j + 1}"] = sname
            r[f"E2.{j + 1}_p50_s"] = med(ts)
            r[f"E1+E2.{j + 1}_p50_s"] = med([u["e1_s"] + c for u, c in zip(us, cum)])
            # fraction of timed users whose marker is still recoverable after this step (per file class)
            fc = defaultdict(int)
            for u in us:
                for c in u["e2"][j].get("found_classes", []):
                    fc[c] += 1
            r[f"E2.{j + 1}_found_users"] = json.dumps(dict(fc))
            r[f"E2.{j + 1}_errors"] = sum(1 for u in us if u["e2"][j]["error"])
        rows.append(r)
    _w("erasure.csv", rows)
    return rows


def q3role(cells):
    rows = []
    for o in cells:
        qs = o.get("queries", {})
        if "q3_role" not in qs and "q3_role_pre" not in qs:
            continue
        g = lambda q, k="p50_ms": qs.get(q, {}).get(k)
        rows.append({"workload": o["workload"], "tag": o["tag"].replace("_v2", ""), "system": o["system"],
                     "query_time_p50_ms": g("q3_role"), "query_time_p95_ms": g("q3_role", "p95_ms"),
                     "pre_p50_ms": g("q3_role_pre"), "pre_p95_ms": g("q3_role_pre", "p95_ms"),
                     "mv_p50_ms": g("q3_role_mv"), "mv_p95_ms": g("q3_role_mv", "p95_ms"),
                     "q3_session_p50_ms": g("q3_session"),
                     "verified": all(qs.get(q, {}).get("verified", True) for q in ("q3_role", "q3_role_pre", "q3_role_mv")),
                     "verified_post_erasure": (qs.get("q4") or {}).get("verify_detail"),
                     "derive_s": (o.get("derive") or {}).get("derive_s"),
                     "derived_bytes": sum(v for v in ((o.get("derive") or {}).get("bytes") or {}).values() if v) or None,
                     "bytes_total": o.get("bytes_total"), "ingest_s": (o.get("build") or {}).get("ingest_s"),
                     "error": "; ".join(o.get("errors", []))[:200]})
    _w("q3role.csv", rows)
    return rows


def duck(cells):
    rows = []
    for o in cells:
        if o.get("family") not in ("duckdb", "parquet"):
            continue
        qs = o.get("queries", {})
        st = o.get("settings") or {}
        r = {"workload": o["workload"], "tag": o["tag"].replace("_v2", ""), "system": o["system"],
             "threads": st.get("threads"), "pio": st.get("preserve_insertion_order"), "row_group": st.get("row_group"),
             "qstyle": st.get("qstyle"), "memory_limit": st.get("memory_limit"),
             "ingest_s": (o.get("build") or {}).get("ingest_s"), "ingest_notes": json.dumps((o.get("build") or {}).get("notes")),
             "bytes_total": o.get("bytes_total"), "client_peak_rss": o.get("client_peak_rss"),
             "failed_stage": o.get("failed_stage"), "errors": "; ".join(e[:90] for e in o.get("errors", []))}
        for q in ("q1", "q2_tool", "q2_sub", "q3_session", "q3_role", "q3_role_pre", "q4"):
            v = qs.get(q)
            r[f"{q}_p50_ms"] = v.get("p50_ms") if v else None
            r[f"{q}_ok"] = (v.get("verified") if "error" not in v else "ERR:" + v["error"][:40]) if v else None
        rows.append(r)
    _w("duck_tuning.csv", rows)
    return rows


def cold():
    rows = []
    for f in sorted(glob.glob(os.path.join(RAW2, "*__cold.json"))):
        o = json.load(open(f))
        for q, r in o.get("q", {}).items():
            rows.append({"workload": o["workload"], "tag": o["tag"].replace("_v2", ""), "system": o["system"], "query": q,
                         "cold_p50_ms": r["cold"]["p50_ms"], "cold_p95_ms": r["cold"]["p95_ms"], "cold_n": r["cold"]["n"],
                         "warm_p50_ms": (r.get("warm") or {}).get("p50_ms"), "warm_p95_ms": (r.get("warm") or {}).get("p95_ms"),
                         "verified": r["verified"],
                         "resident_after_invalidate_max": max(c["resident_after_invalidate"] for c in r["cycles"]),
                         "resident_before_mean": round(float(np.mean([c["resident_before"] for c in r["cycles"]])), 3)})
        if o.get("errors"):
            rows.append({"workload": o["workload"], "tag": o["tag"], "system": o["system"], "query": "ERROR",
                         "verified": "; ".join(o["errors"])[:200]})
    _w("cold.csv", rows)
    return rows


def main():
    p1 = p1_matrix()
    cells = load()
    e = erasure(cells, p1)
    q = q3role(cells)
    d = duck(cells)
    c = cold()
    print(f"erasure rows {len(e)}, q3role rows {len(q)}, duck rows {len(d)}, cold rows {len(c)} -> {OUT}")


if __name__ == "__main__":
    main()
