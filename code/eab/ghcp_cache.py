"""Cached-prompt-token fraction in the GitHub Copilot coding-agent trace (Azure public dataset, CC-BY-4.0).
Only the downloaded day (2026-06-06) is available locally; the 7-day README figure is not recomputed.

fraction = sum(tokens.cached) / sum(tokens.prompt) over llm_calls, overall and split by
  within-turn  : calls after the first call of a turn (follow-up agent calls)
  across-turn  : the first call of a turn other than the session's first turn (cache can only come from
                 earlier turns or other sessions)
  session-first: first call of the first turn (cache can only come from other sessions / shared prefixes)
also by initiator_type. Output: results/eab/ghcp_cache.json. Reads gzipped JSONL as data only.
"""
import collections
import glob
import gzip
import json
import os

from .common import DS, RESULTS


def main():
    files = sorted(glob.glob(f"{DS}/GHCP_coding_agent_2026/extracted/date=*/shard-*.jsonl.gz"))
    acc = collections.defaultdict(lambda: [0, 0, 0])  # prompt, cached, calls
    sessions = turns = 0
    for f in files:
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for line in fh:
                s = json.loads(line)
                sessions += 1
                for ti, t in enumerate(s.get("turns") or []):
                    turns += 1
                    calls = sorted(t.get("llm_calls") or [], key=lambda c: c.get("timestamp") or "")
                    for ci, c in enumerate(calls):
                        tok = c.get("tokens") or {}
                        p, k = int(tok.get("prompt") or 0), int(tok.get("cached") or 0)
                        pos = "within_turn" if ci > 0 else ("session_first" if ti == 0 else "across_turn")
                        for key in ("all", pos, "initiator=" + str(c.get("initiator_type"))):
                            a = acc[key]
                            a[0] += p
                            a[1] += k
                            a[2] += 1
    out = {"files": [os.path.relpath(f, DS) for f in files], "sessions": sessions, "turns": turns,
           "note": "one day (2026-06-06) of the 7-day release; call order within a turn by timestamp",
           "groups": {k: {"prompt_tokens": v[0], "cached_tokens": v[1], "calls": v[2],
                          "cached_fraction": round(v[1] / v[0], 4) if v[0] else None} for k, v in acc.items()}}
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "ghcp_cache.json"), "w") as fh:
        json.dump(out, fh, indent=1)
    print(json.dumps(out["groups"], indent=1), sessions, turns)


if __name__ == "__main__":
    main()
