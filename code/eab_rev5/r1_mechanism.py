"""Why is r1 = stored request view / stored message view below 1 on WildChat slices? Decompose the zstd-3 stored bytes of the two views into components.
usage: python -I code/eab_rev5/r1_mechanism.py <workload> <tag> -> results/eab/rev5/r1_mechanism_<workload>_<tag>.csv
Request view = JSON lines {"sid","t","messages":<body>}. Message view (layouts.zstd_norm) = message stream {"sid","ord","m":<message json>} + request-index stream
{"sid","t","ts","tok","ords"}. Bulk order, one stream per file, zstd level 3 default window, FLUSH_BLOCK per 16 MiB partition (as layouts)."""
import csv, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pyarrow as pa, zstandard as zstd
from eab_arrival import core as C, layouts as LY
w, tag = sys.argv[1], sys.argv[2]
ws = C.WS(w, tag); perm = np.arange(ws.api.num_rows)
msg_order, newc = ws.message_order(perm); parts = ws.partitions(perm, 16 << 20)
za, raw_a = LY.zstd_api(ws, perm, parts, ["z3_default"]); zn, raw_n = LY.zstd_norm(ws, perm, parts, msg_order, newc, ["z3_default"])
mj, _, _ = ws.mj(); msid = ws.msg.column("sid").to_pylist()
cz = lambda b: len(zstd.ZstdCompressor(level=3).compress(b))
rows = []
def add(name, raw, comp, note=""): rows.append(dict(component=name, raw_bytes=raw, stored_bytes=comp, ratio=(round(raw / comp, 2) if raw else ""), note=note))
add("request view (stream, all requests)", raw_a, za["z3_default"], "layouts.zstd_api")
add("message view: messages stream + request index", raw_n, sum(zn["z3_default"]), "layouts.zstd_norm")
add("  message stream", None, zn["z3_default"][0]); add("  request-index stream", None, zn["z3_default"][1])
# decomposition by re-encoding the new messages in order of first occurrence
order = msg_order.tolist()
full = "".join('{"sid":%s,"ord":%d,"m":%s}\n' % (json.dumps(msid[m], ensure_ascii=False), int(ws.msg_ord[m]), mj[m]) for m in order).encode()
only_m = "".join(mj[m] + "\n" for m in order).encode()
content = "".join((json.dumps(x, ensure_ascii=False) if x is not None else "") + "\n" for x in [ws._content[m] for m in order]).encode()
add("messages with sid/ord wrapper (one stream)", len(full), cz(full)); add("message JSON only (no sid/ord wrapper)", len(only_m), cz(only_m))
add("message content text only", len(content), cz(content), "role, tool, tokens, ts, user fields removed")
nmsg = len(order); nreq = len(perm)
rows.append(dict(component="counts", note=f"messages stored {nmsg}, requests {nreq}, sessions {len(ws.sids)}, request MB {raw_a/1e6:.1f}, message-stream MB {len(full)/1e6:.1f}, F_raw {raw_a/raw_n:.2f}, mean message JSON bytes {np.mean([len(mj[m]) for m in order]):.0f}"))
out = os.path.join(C.ROOT, "results", "eab", "rev5", f"r1_mechanism_{w}_{tag}.csv")
keys = []
for r in rows:
    for k in r:
        if k not in keys: keys.append(k)
with open(out, "w", newline="") as fh:
    wr = csv.DictWriter(fh, keys); wr.writeheader(); wr.writerows(rows)
for r in rows: print(r)
