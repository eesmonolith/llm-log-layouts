"""Stage a contiguous TIME SLICE of WildChat-1M (non-toxic release) as processed/eab/wildchat/<tag>: every conversation whose
last-turn timestamp (column `timestamp`, UTC, 1 s resolution) lies in [start, end). Unlike the hash-sampled 3 GB subset, a time slice keeps
the real concurrency of the service (sessions overlap with the sessions that were really active at the same time).
usage: stage_wildchat_slice.py <tag> <start ISO UTC> <end ISO UTC>
Loader = eab.loaders.load_wildchat restricted to the window (same message construction; dropped columns unchanged)."""
import datetime as dt, glob, os, sys
CODE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, CODE)
import pyarrow.compute as pc, pyarrow.parquet as pq
from eab import loaders as L, stage as ST

tag, t0, t1 = sys.argv[1], sys.argv[2], sys.argv[3]
T0 = dt.datetime.fromisoformat(t0).replace(tzinfo=dt.timezone.utc)
T1 = dt.datetime.fromisoformat(t1).replace(tzinfo=dt.timezone.utc)
DS = L.DS


def load_slice():
    umap = {}
    cols = ["conversation_hash", "model", "timestamp", "conversation", "hashed_ip"]
    for f in sorted(glob.glob(f"{DS}/WildChat-1M/data/train-*.parquet")):
        ts = pq.read_table(f, columns=["timestamp"]).column(0)
        if pc.max(ts).as_py() < T0 or pc.min(ts).as_py() >= T1:
            continue
        pf = pq.ParquetFile(f)
        for b in pf.iter_batches(batch_size=512, columns=cols):
            for r in b.to_pylist():
                if not (T0 <= r["timestamp"] < T1):
                    continue
                hip = r.get("hashed_ip") or ""
                u = umap.get(hip)
                if u is None:
                    u = umap[hip] = "w%07d" % len(umap)
                conv = r["conversation"]
                t_conv = L._epoch(r.get("timestamp"))
                ts_ = [L._epoch(m.get("timestamp")) for m in conv]
                nxt = t_conv
                for i in range(len(conv) - 1, -1, -1):
                    if ts_[i] is None:
                        ts_[i] = nxt if nxt is not None else t_conv
                    nxt = ts_[i]
                msgs = []
                for m, t in zip(conv, ts_):
                    c = m.get("content")
                    extra = {"language": m.get("language"), "redacted": m.get("redacted"),
                             "toxic": m.get("toxic"), "turn_identifier": m.get("turn_identifier")}
                    msgs.append(L.make_msg(m["role"], c, L.est_tokens(c), t if t is not None else 0.0, u, None, extra))
                s = L._session(r["conversation_hash"], r.get("model"), msgs)
                if s:
                    yield s


L.load = lambda name, **kw: load_slice()
summ, params = ST.stage("wildchat", tag, sids=None)
ST.materialize_api(ST.wdir("wildchat", tag))
print(tag, {k: summ[k] for k in ("sessions", "requests", "messages", "api_view_bytes", "message_view_bytes")})
