"""W7 Q1 follow-up. All inputs are the two pinned public staged logs.
Never write response bodies, SIDs or credentials to the results.
"""
import argparse
import contextlib
import csv
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import platform
import random
import resource
import secrets
import shutil
import sys
import tempfile
import threading
import time
from time import perf_counter_ns as clock

if os.environ.get("DUCKDB_SITE"):
    sys.path.append(os.environ["DUCKDB_SITE"])
import duckdb
import pyarrow
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code"))
from pvldb_final_exp import w7_duckdb as w7
from eab.systems.base import body_of

TAGS = {"ohs21": "OH", "v2r0421": "Apr21"}
# All pairs in W7. Extra route controls cover both native settings and
# the Parquet level-3 variant with small groups, for each log.
EXTRA = ("native", "native_zstd", "pq_z3_rg1k", "native_ram")
ALL = ("native_zstd", "pq_z3_rg1k", "pq_z3", "pq_z1", "pq_z19", "native", "native_ram")
OUTBASE = ROOT / "results" / "pvldb_duck_cause"
SCRATCH = ROOT / "processed" / "pvldb_duck_cause"
RUNS = 3
N = 50
SEED = 271227
GIB = 1 << 30


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as src:
        for chunk in iter(lambda: src.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def append(path, rows):
    if not rows:
        return
    create = not path.exists()
    with path.open("a", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        if create:
            wr.writeheader()
        wr.writerows(rows)


def oracle(stage):
    """Stream canonical records independently of the measured DuckDB queries."""
    probes = [tuple(k) for k in json.loads((stage/"params.json").read_text())["q1_probes"][:N]]
    assert len(set(probes)) == len(probes) == N
    targets = set(probes)
    truth = {}
    for batch in pq.ParquetFile(stage / "api.parquet").iter_batches(
            batch_size=128, columns=["sid", "turn", "body"], use_threads=False):
        for i, p in enumerate(zip(batch.column(0).to_pylist(), batch.column(1).to_pylist())):
            if p in targets:
                assert p not in truth
                truth[p] = batch.column(2)[i].as_py().encode()
    assert set(truth) == targets
    return probes, truth


def build(tag, cfg, path, out):
    """Run the original W7 materialization directly with redirected aggregate output."""
    w7.RAW = str(out)
    w7.WORK = str(path)
    con = duckdb.connect()
    con.execute("set threads=2; set memory_limit='10GB'; set preserve_insertion_order=false")
    con.execute(f"set temp_directory='{path}/tmp_duck'; set max_temp_directory_size='150MiB'")
    if cfg=="native_ram":
        # No persistence in this secondary diagnostic. DDL, order and Q1 match W7.
        d=ROOT/"processed/eab"/w7.STAGE[tag]/tag
        statements=[
            ("req",f"SELECT sid, turn, tenant, ts, tokens, body FROM read_parquet('{d}/api.parquet') ORDER BY sid, turn"),
            ("msg",f"""SELECT sid, ord, parent, role, content, tool_name, tokens, ts, "user" AS usr, extra FROM read_parquet('{d}/messages.parquet') ORDER BY sid, ord"""),
            ("idx",f"SELECT sid, turn, ts, tokens, ords FROM read_parquet('{d}/requests.parquet') ORDER BY sid, turn")]
        for name,sql in statements:
            con.execute(f"CREATE TABLE {name}_t AS {sql}")
        con.execute("set memory_limit='8GB'; set threads=6; set preserve_insertion_order=true")
        return con
    w7.build(con, tag, cfg, str(path))
    con.close()


def open_cfg(tag,cfg,path,ram):
    if ram is not None:
        return ram.cursor(), {t:t+"_t" for t in ("req","msg","idx")}
    return w7.open_cfg(tag,cfg,str(path))


def metadata(cfg, path, tag,ram=None):
    """Read actual row group and native segment metadata, never cell contents."""
    con, src = open_cfg(tag,cfg,path,ram)
    rows = []
    for table, column in [("req","body"),("msg","content"),("idx","ords")]:
        row = dict(log=TAGS[tag], config=cfg, table=table, column=column)
        if cfg.startswith("pq"):
            md = pq.ParquetFile(path/f"{cfg}_{table}.parquet").metadata
            counts = [md.row_group(j).num_rows for j in range(md.num_row_groups)]
            cc = [md.row_group(j).column(i) for j in range(md.num_row_groups)
                  for i in range(md.row_group(j).num_columns)
                  if md.row_group(j).column(i).path_in_schema.split('.')[0] == column]
            assert cc
            row.update(groups=len(counts), min_rows=min(counts), max_rows=max(counts),
                       codec="|".join(sorted({c.compression for c in cc})),
                       compressed_B=sum(c.total_compressed_size for c in cc),
                       uncompressed_B=sum(c.total_uncompressed_size for c in cc))
        else:
            counts = con.execute(f"""SELECT row_group_id, sum(count)
                FROM pragma_storage_info('{src[table]}')
                WHERE column_name='sid' AND segment_type!='VALIDITY'
                GROUP BY row_group_id""").fetchall()
            codec = con.execute(f"""SELECT DISTINCT compression
                FROM pragma_storage_info('{src[table]}')
                WHERE column_name=? AND segment_type!='VALIDITY'""", [column]).fetchall()
            row.update(groups=len(counts), min_rows=min(x[1] for x in counts),
                       max_rows=max(x[1] for x in counts), codec="|".join(sorted(x[0] for x in codec)),
                       compressed_B="", uncompressed_B="")
        rows.append(row)
    con.close()
    return rows


def pack(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",",":"), allow_nan=False).encode()


class Endpoints:
    def __init__(self, con, src, probes):
        self.con, self.probes = con, probes
        self.sql = {
            "req": f"SELECT body FROM {src['req']} WHERE sid = ? AND turn = ?",
            "key": f"SELECT turn FROM {src['req']} WHERE sid = ? AND turn = ?",
            "idx": f"SELECT ords FROM {src['idx']} WHERE sid = ? AND turn = ?",
            "msg": f"SELECT ord, role, content, tool_name, tokens, ts, usr, extra FROM {src['msg']} WHERE sid = ? AND list_contains(?, ord)"
        }

    def query(self, op, index, ids=None):
        p = self.probes[index]
        args = [p[0], ids] if op == "msg" else [p[0], p[1]]
        sql = self.sql[op]
        t = clock()
        cur = self.con.execute(sql, args)
        tf = clock()
        rows = cur.fetchall()
        tr = clock()
        if op == "msg":
            result = rows
        else:
            assert len(rows) == 1
            result = rows[0][0]
        return result, (tf-t, tr-tf)

    def wire(self, raw):
        t = clock()
        op, idx, ids = json.loads(raw)
        assert op in ("req", "idx", "msg") and 0 <= idx < len(self.probes)
        tq = clock()
        result, times = self.query(op, idx, ids)
        tr = clock()
        body = result.encode() if op == "req" else pack(result)
        return body, (*times, tq-t + clock()-tr)


@contextlib.contextmanager
def loopback(endpoint):
    """Synchronous single-client HTTP/1.1 on a private ephemeral localhost port."""
    token = secrets.token_hex(32)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True

        def log_message(self, *_):
            pass

        def do_POST(self):
            size = int(self.headers.get("Content-Length", "0"))
            if self.headers.get("X-Session") != token or size < 1 or size > (1 << 20):
                self.close_connection = True
                self.send_error(403)
                return
            body, times = endpoint.wire(self.rfile.read(size))
            self.send_response(200)
            self.send_header("X-Timing", ",".join(map(str, times)))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    class QuietServer(HTTPServer):
        def handle_error(self, *_):
            self.failed = True
    with QuietServer(("127.0.0.1", 0), Handler) as server:
        server.failed = False
        thread = threading.Thread(target=server.serve_forever, args=(.01,), daemon=True)
        thread.start()
        client = HTTPConnection(*server.server_address, timeout=30)

        def send(raw):
            client.request("POST", "/", body=raw, headers={"X-Session":token})
            result = client.getresponse()
            assert result.status == 200
            return result.read(), tuple(map(int, result.getheader("X-Timing").split(",")))

        try:
            yield send
        finally:
            client.close()
            server.shutdown()
            thread.join()
            assert not server.failed


def invoke(endpoint, send, mode, op, idx, ids=None):
    if mode == "direct":
        result, (execute, fetch) = endpoint.query(op, idx, ids)
        return result, (execute, fetch, 0, 0)
    t = clock()
    raw = pack((op, idx, ids))
    ts = clock()
    blob, (execute, fetch, srv) = send(raw)
    tr = clock()
    result = blob if op == "req" else json.loads(blob)
    return result, (execute, fetch, srv + ts-t + clock()-tr, len(blob))


def call(endpoint, send, mode, layout, i, truth):
    t0 = clock()
    if layout == "msg":
        ids, first = invoke(endpoint, send, mode, "idx", i)
        assert ids
        rows, metrics = invoke(endpoint, send, mode, "msg", i, sorted(set(ids)))
        t1 = clock()
        by = {r[0]:r[1:] for r in rows}
        body = body_of(by[k] for k in ids)
    else:
        first = (0,0,0,0)
        data, metrics = invoke(endpoint, send, mode, layout, i)
        t1 = clock()
        body = data.encode() if mode=="direct" and layout=="req" else data
    t2 = clock()
    p = endpoint.probes[i]
    if layout == "key":
        assert body == p[1]
    else:
        assert body == truth[p]
    exe, fetch, codec, sent = (x+y for x,y in zip(first, metrics))
    rest = t1-t0-exe-fetch-codec
    assert rest >= 0
    return dict(probe=i, execute_ns=exe, fetch_ns=fetch, index_execute_ns=first[0],
                index_fetch_ns=first[1], codec_ns=codec, assemble_ns=t2-t1,
                residual_ns=rest, total_ns=t2-t0, response_B=sent, oracle_ok=1)


def measure(tag, cfg, path, probes, truth, run, out,ram=None):
    con, src = open_cfg(tag,cfg,path,ram)
    ep = Endpoints(con, src, probes)
    seed = SEED + run * 100 + ALL.index(cfg) + 10 * list(TAGS).index(tag)
    rng = random.Random(seed)
    blocks = [("direct", name) for name in ("req","msg","key")]
    if cfg in EXTRA:
        blocks += [(mode,name) for mode in ("codec","http") for name in ("req","msg")]
    rng.shuffle(blocks)
    runrows = []
    with loopback(ep) if cfg in EXTRA else contextlib.nullcontext() as http:
        for block, (mode, name) in enumerate(blocks):
            send = http if mode == "http" else ep.wire
            for i in range(N):
                call(ep, send, mode, name, i, truth)
            for i in range(N):
                obs = call(ep, send, mode, name, i, truth)
                runrows.append(dict(log=TAGS[tag], config=cfg, run=run, block=block,
                                    mode=mode, layout=name, seed=seed, **obs))
    con.close()
    append(out/"obs.csv", runrows)
    print(TAGS[tag], cfg, run, len(runrows), "verified", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--configs", default=",".join(ALL[:-1]))
    parser.add_argument("--tags", default="v2r0421,ohs21")
    args = parser.parse_args()
    assert not sys.flags.optimize and duckdb.__version__ == "1.4.5"
    assert args.name.isidentifier() and args.name.isascii()
    configs = args.configs.split(",")
    tags = args.tags.split(",")
    assert set(configs)<=set(ALL) and set(tags)<=set(TAGS)
    out = OUTBASE/args.name
    out.mkdir(parents=True,exist_ok=False)
    SCRATCH.mkdir(parents=True,exist_ok=True)
    meta = dict(runs=RUNS, targets=N, seed=SEED, warm_rounds=1, timed_rounds=1,
                query_threads=6, query_memory="8GB", build_threads=2, build_memory="10GB",
                configs=configs, tags=tags, extra_routes=list(EXTRA), started=time.time(),
                python=sys.version, duckdb=duckdb.__version__, pyarrow=pyarrow.__version__,
                os=platform.platform(), cpus=os.cpu_count(), input_sha256={},
                code_sha256={str(p.relative_to(ROOT)):digest(p) for p in (
                    Path(__file__).resolve(),Path(w7.__file__),ROOT / "code/eab/systems/base.py",
                    ROOT/"code/eab/common.py", ROOT/"code/k1/model.py")})
    for tag in tags:
        stage = ROOT/"processed/eab"/w7.STAGE[tag]/tag
        for f in ("params.json","api.parquet","requests.parquet","messages.parquet"):
            meta["input_sha256"][str((stage/f).relative_to(ROOT))] = digest(stage/f)
    (out/"environment.json").write_text(json.dumps(meta, indent=2)+"\n")
    for tag in tags:
        stage = ROOT/"processed/eab"/w7.STAGE[tag]/tag
        probes, truth = oracle(stage)
        for cfg in configs:
            free = shutil.disk_usage(SCRATCH).free
            minimum = (3.2 if tag=="ohs21" else 1.78) if cfg=="native" else 1.2
            assert free > minimum * GIB, "Insufficient free scratch space"
            cellstart = time.time()
            # Only this run's fresh directory is removed, even on failure.
            with tempfile.TemporaryDirectory(dir=SCRATCH) as folder:
                path = Path(folder)
                ram=build(tag,cfg,path,out)
                scratch_B = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
                assert scratch_B < 2.4 * GIB
                append(out/"physical.csv", metadata(cfg,path,tag,ram))
                print(TAGS[tag], cfg, "built", scratch_B, flush=True)
                for run in range(1,RUNS+1):
                    measure(tag,cfg,path,probes,truth,run,out,ram)
                if ram is not None:
                    ram.close()
            append(out/"cells.csv",[dict(log=TAGS[tag], config=cfg, duration_s=time.time()-cellstart,
                   maxrss_B=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                   free_before=free, materialized_B=scratch_B, free_after=shutil.disk_usage(SCRATCH).free,
                   load1=os.getloadavg()[0])])
    (out/"complete.json").write_text(json.dumps({"finished":time.time(),"cells":len(tags)*len(configs)})+"\n")


if __name__=="__main__":
    main()
