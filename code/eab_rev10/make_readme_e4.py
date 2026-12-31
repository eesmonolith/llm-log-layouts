"""writes results/eab/rev10/e4/README.md (run summarize_pq_e4.py first)"""
import os, sys, csv, glob, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
R = sys.argv[1]; D = os.path.join(R, "e4"); M = rd(os.path.join(D, "e4_matrix.csv")); E2 = rd(os.path.join(R, "e2", "e2_final.csv"))
fin = [r for f in sorted(glob.glob(os.path.join(D, "e4_cells_slot?.csv"))) for r in csv.DictReader(open(f)) if r["state"] == "final"]
tags = [t for t in ("v2d0224", "ohs21", "v2d0423", "v2r0421") if any(m["tag"] == t for m in M)]
KEYS = ["otel_traces", "otel_logs", "helicone", "litellm", "lf_obs", "lf_events", "opik_spans", "laminar_spans"]
ref = {(r["tag"]): r for r in E2 if r["view"] == "req" and r["key"] == "sess" and r["cfg"] == "B128w0"}
refp = {(r["tag"]): r for r in E2 if r["view"] == "req" and r["key"] == "sess" and r["cfg"] == "percol"}
s = f"""# E4: deployed sort keys x scope (request view, real order, FINAL)

Script `code/eab_rev10/e4_deployed.py`, summary `summarize_pq_e4.py` -> `e4_matrix.csv`; raw `e4_cells_slot{{0,1,2}}.csv` (+ `_merges.csv`, `_parts.csv`). 2026-11-04. {len(fin)} cells (of 64 planned: 8 keys x 2 scopes x 4 windows).

## What ran
Keys and PARTITION BY from the pinned DDL (design note section 4.2; commits in that table), mapped onto the request view's six columns (sid, turn, tenant, ts, tokens, body) plus a pseudo-random 64-bit `rid` (bijection of the global request index, UUID-like). Mapping (our choice, an upper bound where a session has many traces): trace_id / session = sid; id / span_id / request_id = rid; user_id = tenant; every constant field (ServiceName, SpanName, organization, provider, model, team, project_id, type, workspace) is a constant and is dropped from the sorting key because a constant does not change the order; Opik's UUIDv7 span id (time-ordered) is replaced by (ts, turn). Skip indexes, TTLs, materialized columns and the products' other columns are NOT reproduced.
| key | PARTITION BY | ORDER BY used | DDL key |
|---|---|---|---|
| otel_traces | toDate(ts) | (toDateTime(ts)) | (ServiceName, SpanName, toDateTime(Timestamp)) |
| otel_logs | toDate(ts) | (toStartOfFiveMinutes(ts), ts) | (toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp) |
| helicone | toYYYYMM(ts) | (ifNull(tenant,''), ts, rid) | (org, provider, model, user_id, request_created_at, request_id) |
| litellm | toYYYYMM(ts) | (ts, rid) | (team_id, start_time, request_id) |
| lf_obs | toYYYYMM(ts) | (toDate(ts), rid) | (project_id, type, toDate(start_time), id) |
| lf_events | toYYYYMM(ts) | (toStartOfMinute(ts), xxHash32(sid), rid, ts) | (project_id, toStartOfMinute(start_time), xxHash32(trace_id), span_id, start_time) |
| opik_spans | toMonday(ts) | (sid, ts, turn) | (workspace_id, project_id, trace_id, id) |
| laminar_spans | none | (sid, ts, rid) | (project_id, trace_id, start_time, span_id) |
Scope: default = `ZSTD(3)` every column, default blocks (the shipped products set no block size, see the audit); tuned = the per-column variant of E2 (body only: column-level 128 MiB blocks and `ZSTD(3, 27)`; other columns `ZSTD(3)`). Batch protocol (merges stopped during load, released, settled, `OPTIMIZE FINAL`), three lanes in parallel (cores 0-9, 10-19, 20-29), pool 4 with zero thresholds, 30 GiB per lane, per-query limit 24 GB (macOS rev9: 8.5 GB / 6 GB; raised). Timings are informational.

## FINAL bytes (MB), default and tuned, gain = default / tuned
"""
for t in tags:
    rows = [m for m in M if m["tag"] == t]; rows.sort(key=lambda m: KEYS.index(m["key"]))
    s += f"### {t} (reference: E2 session-key table, default `B128w0`-style scope not shipped; E2 percol {num(float(refp[t]['final_MB']),2) if t in refp else ''} MB; rev9 default session key in the rev9 report)\n" + md(rows, ["key", "default_MB", "tuned_percol_MB", "gain", "parts", "partitions", "merge_peak_default_GiB", "merge_peak_tuned_GiB"], ["deployed key", "default MB", "per-column tuned MB", "gain", "parts at FINAL", "partitions", "merge peak default GiB", "merge peak tuned GiB"]) + "\n"
g = [float(m["gain"]) for m in M if m["gain"]]
s += f"""## Reading
* Gain of the one per-column setting over the default scope on the same schema: min {min(g):.1f}, median {st.median(g):.1f}, max {max(g):.1f} over {len(g)} (window, key) pairs (see tables). This is the "how much the same schema gains from one setting" outcome of the design.
* The keys that put the session first (opik_spans, laminar_spans) and the time-keyed ones differ in default bytes by the order effect measured in rev9; with the tuned scope the differences shrink or not, see the tables.
* Several shipped keys end in a random id (lf_obs); `lf_events` hashes the trace id inside a minute.
* The comparison is made on one column (the body) of a six-column table; real product tables carry more columns, which are not reproduced, so absolute bytes are not those of a deployment.

## Caveats
* Mapping session -> trace is an upper bound for the benefit of trace-first keys (sessions with several traces gain less).
* Constant fields were dropped from the keys; products with real cardinality in those fields would interleave differently.
* Windows are harness logs, not production traffic. Exgentic v2 windows (v2d0224, v2d0423, v2r0421): aggregates only leave the VM.
"""
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
