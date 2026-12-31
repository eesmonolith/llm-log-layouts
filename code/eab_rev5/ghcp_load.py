"""Load GHCP coding-agent trace shards (metadata only, public, CC-BY) into a flat per-LLM-call npz.
usage: python -I code/eab_rev5/ghcp_load.py <dir with shard-*.jsonl.gz> <out.npz>
Per call: session index, epoch seconds (UTC, as in the dump; 1 s resolution for llm_calls), prompt/completion/cached tokens,
duration_ms, turn index, initiator (0 user, 1 agent), model id, seg_lcp = tokens of the longest common prefix of the
message_metadata segment signature list (type, role, token_len) with the previous call of the same session (in time order).
No text is present in the dump. Calls with status other than Success are kept (they were sent) but counted in 'ok'.
"""
import glob, gzip, json, os, sys, datetime
import numpy as np

def nz(x):
    return -1 if x is None else x

def parse_ts(s):
    # '2026-06-06T13:15:00.000000000Z'
    d = datetime.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
    frac = float("0." + s[20:-1]) if len(s) > 21 else 0.0
    return d.timestamp() + frac

def main(src, out):
    cols = {k: [] for k in "sess t prompt compl cached dur turn init model ok seglcp nseg".split()}
    models = {}
    sid = 0
    for fn in sorted(glob.glob(os.path.join(src, "shard-*.jsonl.gz"))):
        with gzip.open(fn, "rt", encoding="utf-8") as f:
            for line in f:
                s = json.loads(line)
                calls = []
                for ti, t in enumerate(s["turns"]):
                    for c in t["llm_calls"]:
                        calls.append((parse_ts(c["timestamp"]), ti, c))
                calls.sort(key=lambda x: x[0])
                prev = None
                for ts, ti, c in calls:
                    tk = c["tokens"]
                    sig = [(m["type"], m["role"], m["token_len"] if m["token_len"] is not None else -1) for m in sorted(c["message_metadata"] or [], key=lambda m: m["sequenceId"])]
                    lcp = 0
                    if prev is not None:
                        for a, b in zip(prev, sig):
                            if a != b:
                                break
                            lcp += max(a[2], 0)
                    if c["message_metadata"] is not None:
                        prev = sig
                    cols["sess"].append(sid); cols["t"].append(ts); cols["prompt"].append(nz(tk.get("prompt")))
                    cols["compl"].append(nz(tk.get("completion"))); cols["cached"].append(nz(tk.get("cached")))
                    cols["dur"].append(c["duration_ms"] or 0.0); cols["turn"].append(ti)
                    cols["init"].append(1 if c["initiator_type"] == "agent" else 0)
                    cols["model"].append(models.setdefault(c["model"], len(models)))
                    cols["ok"].append(1 if c["result"] == "Success" else 0)
                    cols["seglcp"].append(lcp); cols["nseg"].append(len(sig) if c["message_metadata"] is not None else -1)
                sid += 1
    dt = dict(sess=np.int32, t=np.float64, prompt=np.int64, compl=np.int64, cached=np.int64, dur=np.float32, turn=np.int16,
              init=np.int8, model=np.int16, ok=np.int8, seglcp=np.int64, nseg=np.int32)
    np.savez_compressed(out, **{k: np.asarray(v, dtype=dt[k]) for k, v in cols.items()})
    print("sessions", sid, "calls", len(cols["t"]))

if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
