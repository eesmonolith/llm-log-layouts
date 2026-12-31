"""Loader + staging of the Exgentic agent-llm-traces (v1, CDLA-Permissive-2.0) as a NATIVE content-bearing API view with REAL per-call
timestamps (rev6, W1). One span = one LLM call logged by a LiteLLM / OTel exporter. Request t of a session = [tool_schema message] + the
`gen_ai.input.messages` of call t + the call's `gen_ai.output.messages` (the same input+output convention as the StudyChat loader).
Timestamp of request t = span `start_time` (ISO 8601; spans with a naive string are read as UTC, see REPORT section 2).
Calls with status.code != 1 or empty input/output (failed calls) are dropped and counted.
Messages: OTel message {role, parts[]} -> {role, content = compact JSON of parts, tool_name, tokens = ceil(bytes/4) (approx), ts, user}.
usage: python -I code/eab_rev6/exgentic_loader.py <exgentic_dir> <tag> <subset> [v1|v2]   subset = all | day:YYYY-MM-DD | range:YYYY-MM-DD:YYYY-MM-DD | bench:<name>
v2 (Exgentic/agent-llm-traces-v2): all timestamps are zone-aware UTC; the record time of a request is the span END time (the instant the logged call
completed; 38 to 77 % of the spans have a duration <= 10 ms, i.e. start == end, so end time is the only instant defined for every span); the optional
`gen_ai.system_instructions` is prepended as a system message. v1 (Exgentic/agent-llm-traces): naive strings read as UTC (WRONG for part of the
claude_code sessions, see REPORT), record time = span start_time.
Writes processed/eab/exgentic/<tag>/{sessions,messages,requests}.parquet (+ api.parquet on demand) and calls.parquet (per request:
input_tokens, output_tokens, span_ms) in staged request order."""
from __future__ import annotations
import glob, json, os, sys, collections
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(HERE)
sys.path.insert(0, CODE)
from eab.common import make_msg, est_tokens, PROCESSED  # noqa: E402
from eab import loaders as L  # noqa: E402
from eab import stage as ST  # noqa: E402

SIDE = []          # sidecar rows in staged order
STATS = collections.Counter()


def P(s):
    d = datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
        STATS["naive_ts"] += 1
    return d.timestamp()


def conv(m, t, user):
    parts = m["parts"]
    content = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    tool = None
    for p in parts:
        if p.get("type") == "tool_call" and m["role"] == "assistant":
            tool = p.get("name"); break
    return m["role"], content, tool


def load_exgentic(root, subset="all", version="v1"):
    SIDE.clear(); STATS.clear()
    pat = "/data/train/*.parquet" if version == "v2" else "/data/*.parquet"
    TK = "end_time" if version == "v2" else "start_time"
    for f in sorted(glob.glob(root + pat)):
        import pyarrow.parquet as pq
        pf = pq.ParquetFile(f)
        for rg in range(pf.metadata.num_row_groups):
            for r in pf.read_row_group(rg, columns=["session_id", "harness", "benchmark", "spans"]).to_pylist():
                sp = r["spans"]
                if not sp:
                    continue
                t0 = min(P(s[TK]) for s in sp)
                if subset.startswith("day:"):
                    if datetime.fromtimestamp(t0, timezone.utc).strftime("%Y-%m-%d") != subset[4:]:
                        continue
                elif subset.startswith("range:"):          # range:YYYY-MM-DD:YYYY-MM-DD, sessions whose first record falls in [start, end) UTC, real contiguous window
                    a_, b_ = subset[6:].split(":")
                    lo = datetime.fromisoformat(a_).replace(tzinfo=timezone.utc).timestamp(); hi = datetime.fromisoformat(b_).replace(tzinfo=timezone.utc).timestamp()
                    if not (lo <= t0 < hi): continue
                elif subset.startswith("bench:") and r["benchmark"] != subset[6:]:
                    continue
                ok = []
                for s in sp:
                    a = s["attributes"]
                    if s["status"]["code"] == 1 and a.get("gen_ai.input.messages") and a.get("gen_ai.output.messages"):
                        ok.append(s)
                    else:
                        STATS["dropped_failed_or_empty"] += 1
                ok.sort(key=lambda s: P(s[TK]))     # stable: keeps source order for ties
                if not ok:
                    continue
                sid = r["session_id"]; tenant = sid.split("_")[0]; user = r["harness"] + "/" + r["benchmark"]
                prev, reqs = [], []
                for s in ok:
                    a = s["attributes"]; t = P(s[TK])
                    im = json.loads(a["gen_ai.input.messages"]); om = json.loads(a["gen_ai.output.messages"])
                    cur = []
                    td = a.get("gen_ai.tool.definitions")
                    items = []
                    si = a.get("gen_ai.system_instructions")
                    if si and si != "None":
                        items.append(("system", si if isinstance(si, str) else json.dumps(si, ensure_ascii=False, separators=(",", ":")), None))
                    if td:
                        items.append(("tool_schema", td, None))
                    for m in im:
                        role, content, tool = conv(m, t, user); items.append((role, content, tool))
                    for m in om:
                        role, content, tool = conv({"role": m["role"], "parts": m["parts"]}, t, user); items.append((role, content, tool))
                    # the output message is the last item(s); reuse earlier dict objects where the (role, content) at the same position is unchanged
                    for i, (role, content, tool) in enumerate(items):
                        key = (role, content)
                        if i < len(prev) and prev[i][0] == key:
                            cur.append(prev[i])
                        else:
                            cur.append((key, make_msg(role, content, est_tokens(content), t, user, tool)))
                    if prev and (len(cur) < len(prev) or not all(prev[i][0] == cur[i][0] for i in range(len(prev)))):
                        STATS["mutated_history"] += 1
                    reqs.append([x[1] for x in cur])
                    prev = cur
                    SIDE.append((sid, len(reqs) - 1, t, int(a.get("gen_ai.usage.input_tokens") or 0), int(a.get("gen_ai.usage.output_tokens") or 0),
                                 (P(s["end_time"]) - P(s["start_time"])) * 1000.0))
                STATS["sessions"] += 1; STATS["requests"] += len(reqs)
                yield {"sid": sid, "tenant": tenant, "requests": reqs, "meta": {"dropped_tail": 0, "native_api": True}}


if __name__ == "__main__":
    root, tag, subset = sys.argv[1:4]
    version = sys.argv[4] if len(sys.argv) > 4 else "v1"
    L.REGISTRY["exgentic"] = L.Workload("exgentic", load_exgentic, "agent", True, "native", "real", "derived", "error", "tool",
                                        "Exgentic agent-llm-traces v1 (CDLA-Permissive-2.0); native LLM calls with real timestamps",
                                        {"root": root, "subset": subset, "version": version})
    summ, params = ST.stage("exgentic", tag, None, verify=False)
    import pyarrow as pa, pyarrow.parquet as pq
    d = os.path.join(PROCESSED, "exgentic", tag)
    pq.write_table(pa.table({"sid": [x[0] for x in SIDE], "turn": [x[1] for x in SIDE], "ts": [x[2] for x in SIDE],
                             "input_tokens": [x[3] for x in SIDE], "output_tokens": [x[4] for x in SIDE], "span_ms": [x[5] for x in SIDE]}),
                   os.path.join(d, "calls.parquet"))
    with open(os.path.join(d, "loader_stats.json"), "w") as fh:
        json.dump(dict(STATS, subset=subset, source=root, version=version), fh, indent=1)
    print(json.dumps(summ)[:1500]); print(dict(STATS))
