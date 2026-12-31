"""W10 typed request table: request rows whose messages are stored as typed columns instead of a JSON string.
  typ : arr_typ(sid, turn, tenant, ts, tokens, msgs Array(Tuple(role String, content Nullable(String), tool_name Nullable(String), tokens Int64, ts Float64, usr String)))
        ORDER BY (sid, turn), same codec/block/merge settings as the request table. Typed values are parsed once at load from the canonical request body (the same bytes the request table stores).
Patches H.make_tables / H.insert_batch so H.run_cell (stopped merges during load -> release -> settle -> OPTIMIZE FINAL) builds it exactly like the other layouts."""
import json
import common_fx as F
H = F.H
TUPLE = "Tuple(role String, content Nullable(String), tool_name Nullable(String), tokens Int64, ts Float64, usr String)"
_mk, _ins = H.make_tables, H.insert_batch

def rows_from_body(body):
    out = []
    for m in json.loads(body):
        keys = list(m.keys())
        assert keys == ["role", "content", "tokens", "ts", "user"] or keys == ["role", "content", "tool_name", "tokens", "ts", "user"], keys
        assert m["content"] is None or isinstance(m["content"], str)
        out.append((m["role"], m["content"], m.get("tool_name"), int(m["tokens"]), float(m["ts"]), m["user"]))
    return out

def make_tables(c, view, key, cfg, DBN=H.DB, names_extra=""):
    if view != "typ": return _mk(c, view, key, cfg, DBN, names_extra)
    assert key == "sess"
    codec = cfg.get("codec") or "ZSTD(3)"; Z = f"CODEC({codec})"; S = H.CH_SET
    if cfg.get("block_MiB"): B = int(cfg["block_MiB"] * H.MIB); S += f", min_compress_block_size = {B}, max_compress_block_size = {B}"
    for t in ("arr_api", "arr_msg", "arr_req", "arr_typ"): c.command(f"drop table if exists {DBN}.{t} sync")
    c.command(f"create table {DBN}.arr_typ (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, msgs Array({TUPLE}) {Z}) "
              f"engine = MergeTree order by (sid, turn) SETTINGS {S}")
    return ["arr_typ"]

def insert_batch(c, W, order, a, b, view, key, DBN=H.DB, cnew=None, mseq=None):
    if view != "typ": return _ins(c, W, order, a, b, view, key, DBN, cnew, mseq)
    import pyarrow as pa
    ws = W.ws; perm = W.orders[order][0]; t = ws.api.take(pa.array(perm[a:b])).to_pydict()
    data = [[t["sid"][i], t["turn"][i], t["tenant"][i], t["ts"][i], t["tokens"][i], rows_from_body(t["body"][i])] for i in range(len(t["sid"]))]
    c.insert(f"{DBN}.arr_typ", data, column_names=["sid", "turn", "tenant", "ts", "tokens", "msgs"])

H.make_tables = make_tables; H.insert_batch = insert_batch

# ------------------------------------------------------------------ W8 prefix-delta layout
# arr_dlt(sid, turn, tenant, ts, tokens, parent Int32, suffix Array(Tuple(...)))  ORDER BY (sid, turn)
# parent = latest earlier request of the session whose ordinal array is a prefix of this request's (-1 = stored whole); suffix = messages after that prefix.
_mk2, _ins2 = H.make_tables, H.insert_batch
_DELTA = {}
def _delta(tag):
    if tag not in _DELTA:
        import pyarrow.parquet as pq
        t = pq.read_table(os.path.join(F.WORK, f"delta_{tag}.parquet")).to_pydict()
        _DELTA[tag] = {(s, tn): (p, pl) for s, tn, p, pl in zip(t["sid"], t["turn"], t["parent"], t["parent_len"])}
    return _DELTA[tag]
import os
def make_tables2(c, view, key, cfg, DBN=H.DB, names_extra=""):
    if view != "dlt": return _mk2(c, view, key, cfg, DBN, names_extra)
    codec = cfg.get("codec") or "ZSTD(3)"; Z = f"CODEC({codec})"; S = H.CH_SET
    if cfg.get("block_MiB"): B = int(cfg["block_MiB"] * H.MIB); S += f", min_compress_block_size = {B}, max_compress_block_size = {B}"
    for t in ("arr_api", "arr_msg", "arr_req", "arr_typ", "arr_dlt"): c.command(f"drop table if exists {DBN}.{t} sync")
    c.command(f"create table {DBN}.arr_dlt (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, parent Int32 {Z}, suffix Array({TUPLE}) {Z}) "
              f"engine = MergeTree order by (sid, turn) SETTINGS {S}")
    return ["arr_dlt"]
def insert_batch2(c, W, order, a, b, view, key, DBN=H.DB, cnew=None, mseq=None):
    if view != "dlt": return _ins2(c, W, order, a, b, view, key, DBN, cnew, mseq)
    import pyarrow as pa
    ws = W.ws; perm = W.orders[order][0]; t = ws.api.take(pa.array(perm[a:b])).to_pydict(); D = _delta(W.tag); data = []
    for i in range(len(t["sid"])):
        par, pl = D[(t["sid"][i], t["turn"][i])]; rows = rows_from_body(t["body"][i])
        data.append([t["sid"][i], t["turn"][i], t["tenant"][i], t["ts"][i], t["tokens"][i], par, rows[pl:]])
    c.insert(f"{DBN}.arr_dlt", data, column_names=["sid", "turn", "tenant", "ts", "tokens", "parent", "suffix"])
H.make_tables = make_tables2; H.insert_batch = insert_batch2
