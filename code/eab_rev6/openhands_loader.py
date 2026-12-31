"""Loader + staging of OpenHands SWE-bench evaluation outputs (HF OpenHands/openhands-evaluation-outputs, MIT) as a content-bearing log with REAL per-event timestamps (rev6, W1).
One output.jsonl = one evaluation run = 300 SWE-bench Lite instances executed by parallel workers; `history` holds the agent's events (action: agent step incl. the LLM-chosen command; observation: tool output).
Reconstruction (APPROXIMATE, labelled): the system prompt and the function-calling tool schema are NOT in the output, so every request lacks them (F is a lower bound of the F of the real LLM request).
Messages: first user action -> role user; agent action -> role assistant, content = compact JSON {thought, action, args}; observation with non-empty content -> role tool, content = its text.
Request t = prefix of the session messages up to the end of the t-th assistant step (eab.common.requests_from_conv, same rule as the other agent loaders).
Timestamp of a message = the event's `timestamp` (naive ISO string, host-local, microseconds; read as UTC, only differences matter inside one run). In the v1.9 runs observations carry no
timestamp: they inherit the previous event's. The timestamp of an action is when the agent created the action (after the LLM response arrived), i.e. response time, not request time.
usage: python -I code/eab_rev6/openhands_loader.py <run_dir containing output.jsonl and metadata.json> <tag>
Writes processed/eab/openhands/<tag>/{sessions,messages,requests}.parquet; calls.parquet = per request prompt-token proxy (= body bytes // 4, because the log has no token counts)."""
from __future__ import annotations
import json, os, sys, collections
from datetime import datetime, timezone
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
from eab.common import make_msg, est_tokens, requests_from_conv, PROCESSED  # noqa: E402
from eab import loaders as L, stage as ST  # noqa: E402
STATS = collections.Counter()


def P(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()


def events(h):
    for e in h:
        if isinstance(e, list):
            for x in e: yield x
        else:
            yield e


def load_openhands(run_dir):
    STATS.clear()
    meta = json.load(open(os.path.join(run_dir, "metadata.json")))
    model = str(meta.get("llm_config", ""))[:200].split("'model': '")[-1].split("'")[0] if meta.get("llm_config") else "unknown"
    run = os.path.basename(run_dir.rstrip("/"))
    with open(os.path.join(run_dir, "output.jsonl")) as fh:
        for line in fh:
            r = json.loads(line)
            sid = f"{run[:40]}/{r['instance_id']}"; msgs = []; last_ts = None; prev = None
            for e in events(r.get("history") or []):
                ts = P(e["timestamp"]) if e.get("timestamp") else None
                if ts is None:
                    ts = last_ts; STATS["inherited_ts"] += 1
                if ts is None: ts = 0.0
                if last_ts is not None and ts < last_ts:
                    STATS["non_monotone_fixed"] += 1; ts = last_ts
                last_ts = ts
                if e.get("action") is not None:
                    args = e.get("args") or {}
                    if e.get("source") == "user":
                        content = args.get("content") if isinstance(args, dict) else str(args)
                        msgs.append(make_msg("user", content or e.get("message") or "", est_tokens(content), ts, model))
                    else:
                        if isinstance(args, dict):
                            thought = args.get("thought"); a2 = {k: v for k, v in args.items() if k != "thought"}
                        else:
                            thought, a2 = None, args
                        content = json.dumps({"thought": thought, "action": e["action"], "args": a2}, ensure_ascii=False, separators=(",", ":"))
                        msgs.append(make_msg("assistant", content, est_tokens(content), ts, model, e["action"]))
                elif e.get("observation") is not None:
                    c = e.get("content")
                    if c:
                        msgs.append(make_msg("tool", c, est_tokens(c), ts, model, e["observation"]))
                    else:
                        STATS["empty_observation_skipped"] += 1
            reqs, dropped = requests_from_conv(msgs)
            if not reqs:
                STATS["sessions_without_request"] += 1; continue
            STATS["sessions"] += 1; STATS["requests"] += len(reqs)
            yield {"sid": sid, "tenant": run[:40], "requests": reqs, "meta": {"dropped_tail": dropped, "native_api": False}}


if __name__ == "__main__":
    run_dir, tag = sys.argv[1:3]
    L.REGISTRY["openhands"] = L.Workload("openhands", load_openhands, "agent", True, "semi-synthetic", "real", "derived", "error", "tool",
                                         "OpenHands SWE-bench eval outputs; real event timestamps; no system prompt", {"run_dir": run_dir})
    summ, params = ST.stage("openhands", tag, None, verify=False)
    import pyarrow as pa, pyarrow.parquet as pq
    d = os.path.join(PROCESSED, "openhands", tag)
    ST.materialize_api(d)
    req = pq.read_table(os.path.join(d, "requests.parquet"), columns=["sid", "turn", "ts"]).to_pydict()
    bl = pq.read_table(os.path.join(d, "api.parquet"), columns=["body"]).column("body")
    import pyarrow.compute as pc
    blen = pc.binary_length(bl).to_numpy()
    pq.write_table(pa.table({"sid": req["sid"], "turn": req["turn"], "ts": req["ts"], "input_tokens": blen // 4, "output_tokens": [0] * len(blen), "span_ms": [0.0] * len(blen)}), os.path.join(d, "calls.parquet"))
    json.dump(dict(STATS, run=os.path.basename(run_dir.rstrip("/")), source=run_dir), open(os.path.join(d, "loader_stats.json"), "w"), indent=1)
    print(json.dumps({k: summ[k] for k in ("sessions", "requests", "api_view_bytes", "message_view_bytes", "api_over_msg", "ts_span_days")}), dict(STATS))
