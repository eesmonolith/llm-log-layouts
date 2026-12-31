"""E4: deployed sort keys x scope. Request view (one row per request: sid, turn, tenant, ts, tokens, body + rid), real order, batch protocol, FINAL.
Keys and PARTITION BY follow the pinned DDL ((internal design note, not published) section 4.2). Mapping of one logged request to one row (our choice, an upper bound where a session has many traces):
trace_id / session = sid; id / span_id / request_id = rid (pseudo-random bijection of the global request index, UUID-like); user_id = tenant; every constant field (ServiceName, SpanName, org, provider, model, team, project_id, type, workspace) is a CONSTANT
and is dropped from the sorting key (a constant does not change the order). Opik span id is UUIDv7 (time-ordered): replaced by (ts, turn).
  otel_traces   PARTITION BY toDate(ts)       ORDER BY (toDateTime(ts))                          [ServiceName, SpanName, toDateTime(Timestamp)]
  otel_logs     PARTITION BY toDate(ts)       ORDER BY (toStartOfFiveMinutes(ts), ts)            [toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp]
  helicone      PARTITION BY toYYYYMM(ts)     ORDER BY (ifNull(tenant,''), ts, rid)              [org, provider, model, user_id, request_created_at, request_id]
  litellm       PARTITION BY toYYYYMM(ts)     ORDER BY (ts, rid)                                 [team_id, start_time, request_id]
  lf_obs        PARTITION BY toYYYYMM(ts)     ORDER BY (toDate(ts), rid)                         [project_id, type, toDate(start_time), id]
  lf_events     PARTITION BY toYYYYMM(ts)     ORDER BY (toStartOfMinute(ts), xxHash32(sid), rid, ts)   [project_id, toStartOfMinute(start_time), xxHash32(trace_id), span_id, start_time]
  opik_spans    PARTITION BY toMonday(ts)     ORDER BY (sid, ts, turn)                           [workspace_id, project_id, trace_id, id]
  laminar_spans (none)                        ORDER BY (sid, ts, rid)                            [project_id, trace_id, start_time, span_id]
Scope: default = ZSTD(3) every column, default blocks; tuned = column-level 128 MiB blocks + ZSTD(3, 27) on body only (E2 'percol'), others ZSTD(3). Skip indexes, TTL, materialized columns of the products are NOT reproduced.
usage: EAB10_SLOT=k python -I e4_deployed.py <tag>[,..] [--keys ...] [--scopes default,tuned]"""
import os, sys, argparse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--scopes", default="default,tuned"); ap.add_argument("--out", default="e4"); ap.add_argument("--keys", default="otel_traces,otel_logs,helicone,litellm,lf_obs,lf_events,opik_spans,laminar_spans"); a = ap.parse_args()
import numpy as np
KEYS = {"otel_traces": ("toDate(toDateTime(ts))", "(toDateTime(ts))"), "otel_logs": ("toDate(toDateTime(ts))", "(toStartOfFiveMinutes(toDateTime(ts)), ts)"),
        "helicone": ("toYYYYMM(toDateTime(ts))", "(ifNull(tenant, ''), ts, rid)"), "litellm": ("toYYYYMM(toDateTime(ts))", "(ts, rid)"),
        "lf_obs": ("toYYYYMM(toDateTime(ts))", "(toDate(toDateTime(ts)), rid)"), "lf_events": ("toYYYYMM(toDateTime(ts))", "(toStartOfMinute(toDateTime(ts)), xxHash32(sid), rid, ts)"),
        "opik_spans": ("toMonday(toDateTime(ts))", "(sid, ts, turn)"), "laminar_spans": ("", "(sid, ts, rid)")}
SCOPES = {"default": dict(codec="ZSTD(3)"), "tuned": dict(codec="ZSTD(3)", big_codec="ZSTD(3, 27)", big_block_MiB=128)}
start(); LY = patch(); OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, f"e4_cells_slot{SLOT}.csv")
for tag in a.tags.split(","):
    W = None
    for kn in a.keys.split(","):
        for sc in a.scopes.split(","):
            if (tag, "req", "real", kn, f"{kn}_{sc}", "final") in done_keys(CSV, ["tag", "view", "order", "key", "cfg_name", "state"]) or any(r[0] == tag for r in []): continue
            if W is None:
                W = Win(tag, orders=("real",)); W.extra = {"rid": lambda p: (p.astype(np.uint64) + np.uint64(1)) * np.uint64(11400714819323198485)}
            part, ob = KEYS[kn]; cfg = dict(SCOPES[sc], name=f"{kn}_{sc}", order_by=ob, partition=part, extra_cols=[("rid", "UInt64")])
            rows = None
            for attempt in range(2):
                try: rows = run_cell(LY, W, "real", "req", kn, cfg, CSV, dict(deployed_key=kn, scope=sc)); break
                except Exception as e: log("RETRY", tag, kn, sc, attempt, repr(e)[:300]); time.sleep(10)
            log(tag, kn, sc, [(r["state"], r["bytes"], r["parts"]) for r in rows] if rows else "FAILED")
print("DONE", a.tags, flush=True)
