"""Rev14 isolated storage/oracle matrix over frozen staged Parquet.

No acquisition, source adaptation, paper update, cloud operation or timing-query
sweep occurs here. The caller owns the cohort/replay/eligibility decision.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import signal
import socket
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

CODE = Path(__file__).resolve().parent.parent
for directory in (CODE, CODE / "eab_rev10", CODE / "eab_rev11", CODE / "eab_rev12"):
    sys.path.insert(0, str(directory))

CONFIGS = {
    "default": dict(codec="ZSTD(3)"),
    "B16_W16": dict(codec="ZSTD(3, 24)", block_MiB=16),
    "B128_W2": dict(codec="ZSTD(3)", block_MiB=128),
    "B128_W128": dict(codec="ZSTD(3, 27)", block_MiB=128),
}
MERGE_BUDGET = dict(
    background_pool_size=1,
    background_merges_mutations_concurrency_ratio=1,
    number_of_free_entries_in_pool_to_execute_mutation=0,
    number_of_free_entries_in_pool_to_lower_max_size_of_merge=0,
    number_of_free_entries_in_pool_to_execute_optimize_entire_partition=0,
)
API = ["sid", "turn", "tenant", "ts", "tokens", "body", "layout_ts"]
MSG_STAGE = ["sid", "ord", "parent", "role", "content", "tool_name", "tokens", "ts", "user", "extra", "layout_ts"]
MSG_DB = ["usr" if name == "user" else name for name in MSG_STAGE]
REQ = ["sid", "turn", "ts", "tokens", "ords", "layout_ts"]


def expected_schemas():
    import pyarrow as pa
    kinds = {"sid": pa.string(), "turn": pa.int32(), "tenant": pa.string(),
             "ts": pa.float64(), "tokens": pa.int64(), "body": pa.string(),
             "layout_ts": pa.float64(), "ord": pa.int32(), "parent": pa.int32(),
             "role": pa.string(), "content": pa.string(), "tool_name": pa.string(),
             "user": pa.string(), "extra": pa.string(), "ords": pa.list_(pa.int32())}
    return {name: pa.schema([(column,kinds[column]) for column in columns]) for name,columns in
            (("api",API),("messages",MSG_STAGE),("requests",REQ))}


class MatrixFailure(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise MatrixFailure(message)


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(4 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def row_fingerprint(rows):
    """Length-framed canonical JSON rows; no corpus-sized concatenation."""
    digest = hashlib.sha256()
    count = size = 0
    for row in rows:
        value = json.dumps(list(row), ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
        digest.update(struct.pack("<Q", len(value)))
        digest.update(value)
        count += 1
        size += len(value)
    return dict(rows=count, serialized_row_bytes=size, sha256=digest.hexdigest())


def arrow_rows(table, columns):
    for batch in table.select(columns).to_batches(max_chunksize=64):
        for record in batch.to_pylist():
            yield [record[name] for name in columns]


class Staged:
    def __init__(self, folder):
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        from eab.systems.base import body_of

        self.folder = Path(folder)
        self.fingerprints = {}
        tables = {}
        schemas = expected_schemas()
        for name, columns in (("api", API), ("messages", MSG_STAGE), ("requests", REQ)):
            path = self.folder / (name + ".parquet")
            require(path.is_file(), "missing staged " + name + " parquet")
            value = pq.read_table(path)
            require(set(value.column_names) == set(columns), "unexpected staged " + name + " schema")
            require(all(value.schema.field(column).type == schemas[name].field(column).type for column in columns),
                    "unexpected staged " + name + " column types")
            order = [("sid", "ascending"), ("ord" if name == "messages" else "turn", "ascending")]
            tables[name] = value.take(pc.sort_indices(value, sort_keys=order)).select(columns)
            self.fingerprints[path.name] = dict(bytes=path.stat().st_size, sha256=sha(path))
        for name in ("calls.parquet", "sessions.parquet"):
            path = self.folder / name
            if path.is_file():
                self.fingerprints[name] = dict(bytes=path.stat().st_size, sha256=sha(path))
        self.api, self.msg, self.req = tables["api"], tables["messages"], tables["requests"]
        require(self.api.num_rows > 0 and self.api.num_rows == self.req.num_rows, "empty or mismatched request population")
        self.message_rows = self.msg.to_pylist()
        self.request_rows = self.req.to_pylist()
        messages = {}
        for index, row in enumerate(self.message_rows):
            pair = (row["sid"], int(row["ord"]))
            require(pair not in messages and pair[1] >= 0, "duplicate or negative message ordinal")
            require(isinstance(row["role"], str) and isinstance(row["user"], str), "invalid staged message identity fields")
            require(math.isfinite(float(row["ts"])) and math.isfinite(float(row["layout_ts"])), "nonfinite message timestamp")
            messages[pair] = index
        self.message_index = messages
        first = {}
        self.logical_request_bytes = 0
        seen = set()
        source_api = iter(arrow_rows(self.api, API))
        for row in self.request_rows:
            pair = (row["sid"], int(row["turn"]))
            require(pair not in seen and pair[1] >= 0, "duplicate or negative request turn")
            seen.add(pair)
            require(math.isfinite(float(row["ts"])) and math.isfinite(float(row["layout_ts"])), "nonfinite request timestamp")
            api_row = next(source_api)
            require(api_row[0] == pair[0] and api_row[1] == pair[1], "request/API row identity mismatch")
            require(api_row[3] == row["ts"] and api_row[4] == row["tokens"] and api_row[6] == row["layout_ts"], "request/API header mismatch")
            fields = []
            for ordinal in row["ords"]:
                message_pair = (pair[0], int(ordinal))
                require(message_pair in messages, "request ordinal membership mismatch")
                message = self.message_rows[messages[message_pair]]
                fields.append(tuple(message[name] for name in MSG_STAGE[3:10]))
                first[message_pair] = min(first.get(message_pair, math.inf), float(row["layout_ts"]))
            body = body_of(fields)
            require(body == api_row[5].encode("utf-8"), "staged canonical body/order/multiplicity mismatch")
            require(sum(int(self.message_rows[messages[(pair[0], int(o))]]["tokens"]) for o in row["ords"]) == row["tokens"], "staged token proxy sum mismatch")
            self.logical_request_bytes += len(body)
        require(set(first) == set(messages), "unreferenced staged catalogue message")
        for pair, index in messages.items():
            require(first[pair] == float(self.message_rows[index]["layout_ts"]), "message layout timestamp is not first request use")
        by_session = {}
        for row in self.request_rows:
            previous = by_session.get(row["sid"], -math.inf)
            require(float(row["layout_ts"]) >= previous, "replay reverses session turns")
            by_session[row["sid"]] = float(row["layout_ts"])
        self.sessions = len(by_session)
        self.source_oracles = {
            "arr_api": row_fingerprint(arrow_rows(self.api, API)),
            "arr_msg": row_fingerprint(arrow_rows(self.msg, MSG_STAGE)),
            "arr_req": row_fingerprint(arrow_rows(self.req, REQ)),
        }
        permutation = sorted(range(len(self.request_rows)), key=lambda i: (
            self.request_rows[i]["layout_ts"], self.request_rows[i]["sid"], self.request_rows[i]["turn"]))
        self.permutation = permutation
        message_order, new_counts, used = [], [], set()
        for index in permutation:
            row = self.request_rows[index]
            before = len(message_order)
            for ordinal in row["ords"]:
                mid = messages[(row["sid"], int(ordinal))]
                if mid not in used:
                    message_order.append(mid)
                    used.add(mid)
            new_counts.append(len(message_order) - before)
        require(len(used) == self.msg.num_rows, "replay omits a staged message")
        # Use identical request-based batches for both views, bounded by logical
        # request bytes except an indivisible oversized request.
        body_lengths = pc.binary_length(self.api.column("body")).to_pylist()
        batches, start, amount = [], 0, 0
        for position, index in enumerate(permutation):
            length = int(body_lengths[index])
            if position > start and (position - start >= 1000 or amount + length > (4 << 20)):
                batches.append((start, position)); start, amount = position, 0
            amount += length
        batches.append((start, len(permutation)))
        import numpy as np
        self.orders = {"replay": (np.asarray(permutation, dtype=np.int64),
                                  np.asarray(message_order, dtype=np.int64),
                                  np.asarray(new_counts, dtype=np.int64), batches)}
        self.tag = ""
        self.ws = SimpleNamespace(api=self.api, msg=self.msg, req=self.req)

    def verify_unchanged(self):
        for name, record in self.fingerprints.items():
            require(sha(self.folder / name) == record["sha256"], "staged input changed: " + name)


def make_tables(H, client, view, key, config, database):
    codec = config["codec"]
    settings = H.CH_SET
    if config.get("block_MiB"):
        size = int(config["block_MiB"]) << 20
        settings += f", min_compress_block_size={size}, max_compress_block_size={size}"
    def column(name, kind):
        return f"{name} {kind} CODEC({codec})"
    for table in ("arr_api", "arr_msg", "arr_req"):
        client.command(f"DROP TABLE IF EXISTS {database}.{table} SYNC")
    if view == "req":
        definitions = [("sid", "String"), ("turn", "Int32"), ("tenant", "Nullable(String)"),
                       ("ts", "Float64"), ("tokens", "Int64"), ("body", "String"), ("layout_ts", "Float64")]
        order = "(sid,turn)" if key == "sess" else "(layout_ts,sid,turn)"
        client.command(f"CREATE TABLE {database}.arr_api ({','.join(column(*x) for x in definitions)}) ENGINE=MergeTree ORDER BY {order} SETTINGS {settings}")
        return ["arr_api"]
    definitions = [("sid", "String"), ("ord", "Int32"), ("parent", "Int32"), ("role", "LowCardinality(String)"),
                   ("content", "Nullable(String)"), ("tool_name", "Nullable(String)"), ("tokens", "Int64"),
                   ("ts", "Float64"), ("usr", "String"), ("extra", "Nullable(String)"), ("layout_ts", "Float64")]
    order = "(sid,ord)" if key == "sess" else "(layout_ts,sid,ord)"
    client.command(f"CREATE TABLE {database}.arr_msg ({','.join(column(*x) for x in definitions)}) ENGINE=MergeTree ORDER BY {order} SETTINGS {settings}")
    definitions = [("sid", "String"), ("turn", "Int32"), ("ts", "Float64"), ("tokens", "Int64"), ("ords", "Array(Int32)"), ("layout_ts", "Float64")]
    order = "(sid,turn)" if key == "sess" else "(layout_ts,sid,turn)"
    client.command(f"CREATE TABLE {database}.arr_req ({','.join(column(*x) for x in definitions)}) ENGINE=MergeTree ORDER BY {order} SETTINGS {settings}")
    return ["arr_msg", "arr_req"]


def insert_batch(client, window, order, start, stop, view, key, DBN=None, cnew=None, mseq=None):
    import pyarrow as pa
    permutation, message_order, _, _ = window.orders[order]
    index = pa.array(permutation[start:stop])
    if view == "req":
        client.insert_arrow(f"{DBN}.arr_api", window.api.take(index).select(API))
        return
    lo, hi = int(cnew[start]), int(cnew[stop])
    messages = window.msg.take(pa.array(message_order[lo:hi])).select(MSG_STAGE)
    messages = messages.rename_columns(MSG_DB)
    if messages.num_rows:
        client.insert_arrow(f"{DBN}.arr_msg", messages)
    client.insert_arrow(f"{DBN}.arr_req", window.req.take(index).select(REQ))


def verify_tables(client, database, view, stage):
    records = []
    for table, columns, order in (("arr_api", API, "sid,turn"),) if view == "req" else (
        ("arr_msg", MSG_DB, "sid,ord"), ("arr_req", REQ, "sid,turn")):
        with client.query_rows_stream(f"SELECT {','.join(columns)} FROM {database}.{table} ORDER BY {order}",
                                     settings={"max_block_size": 32, "preferred_block_size_bytes": 1048576, "max_threads": 1}) as rows:
            actual = row_fingerprint(rows)
        require(actual == stage.source_oracles[table], "stored full-row oracle mismatch: " + table)
        records.append(dict(table=table, verified=True, **actual))
    return records


def actual_settings(H, client):
    names = ["max_server_memory_usage", "background_pool_size", "background_merges_mutations_concurrency_ratio"]
    server = dict(client.query("SELECT name,value FROM system.server_settings WHERE name IN {names:Array(String)}",
                               parameters={"names": names}).result_rows)
    thresholds = [n for n in MERGE_BUDGET if n.startswith("number_of_free_entries")]
    server.update(dict(client.query("SELECT name,value FROM system.merge_tree_settings WHERE name IN {names:Array(String)}",
                                    parameters={"names": thresholds}).result_rows))
    require(set(server) == set(MERGE_BUDGET) | {"max_server_memory_usage"}, "incomplete actual server settings")
    require(all(float(server[name]) == value for name, value in MERGE_BUDGET.items()), "coupled merge budget mismatch")
    return {k: int(float(v)) for k, v in server.items()}


def metadata_state(H, original, client, database, names, spread_table):
    state = original(client, database, names, spread_table)
    available = {row[0] for row in client.query(
        "SELECT name FROM system.columns WHERE database='system' AND table='parts'").result_rows}
    wanted = [name for name in ("data_compressed_bytes", "marks_bytes", "primary_key_size",
        "primary_key_bytes_in_memory", "primary_key_bytes_in_memory_allocated",
        "secondary_indices_compressed_bytes", "secondary_indices_uncompressed_bytes",
        "secondary_indices_marks_bytes") if name in available]
    if wanted:
        result = client.query("SELECT " + ",".join("sum("+name+")" for name in wanted) +
            " FROM system.parts WHERE active AND database={db:String} AND table IN {tables:Array(String)}",
            parameters={"db": database, "tables": names}).result_rows[0]
        state.update({"parts_"+name: int(value or 0) for name,value in zip(wanted,result)})
    return state


def sampler_class(H):
    """Sampling only: do not mix persistent kernel VmHWM into phase RSS fields."""
    import psutil
    active = []
    class SampledRSS(threading.Thread):
        def __init__(self, dt=.1):
            super().__init__(daemon=True)
            self.p = psutil.Process(H.server_pid()); self.dt = dt
            self.stopped = threading.Event(); self.rss = self.trk = 0
            self.rss_samples = self.rss_failures = self.tracker_samples = self.tracker_failures = 0
            self.phase_samples = []
            self.client = H.chc(); self.lock = threading.Lock(); active.append(self)
        def cur(self):
            try:
                return sum(p.memory_info().rss for p in [self.p] + self.p.children(recursive=True))
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                return 0
        def reset_hwm(self):
            return None
        def run(self):
            try:
                while not self.stopped.is_set():
                    rss = self.cur()
                    try:
                        tracker = int(self.client.command("SELECT value FROM system.metrics WHERE metric='MemoryTracking'"))
                        tracker_ok = True
                    except Exception:
                        tracker, tracker_ok = 0, False
                    with self.lock:
                        self.rss, self.trk = max(self.rss, rss), max(self.trk, tracker)
                        self.rss_samples += int(rss > 0)
                        self.rss_failures += int(rss <= 0)
                        self.tracker_samples += int(tracker_ok)
                        self.tracker_failures += int(not tracker_ok)
                    self.stopped.wait(self.dt)
            finally:
                self.client.close()
        def mark(self):
            current = self.cur()
            with self.lock:
                rss_peak = max(self.rss,current)
                rss_valid = rss_peak > 0
                tracker_valid = self.tracker_samples > 0
                value = (rss_peak if rss_valid else None, self.trk if tracker_valid else None)
                self.phase_samples.append(dict(sample_interval_s=self.dt,
                    rss_peak_B=rss_peak if rss_valid else "N/A", rss_valid=int(rss_valid),
                    rss_samples=self.rss_samples+int(current>0), rss_failures=self.rss_failures+int(current<=0),
                    tracker_peak_B=self.trk if tracker_valid else "N/A", tracker_valid=int(tracker_valid),
                    tracker_samples=self.tracker_samples, tracker_failures=self.tracker_failures))
                self.rss, self.trk = current, 0
                self.rss_samples = self.rss_failures = self.tracker_samples = self.tracker_failures = 0
                return value
        def close(self):
            self.stopped.set()
            if self.ident is not None:
                self.join(timeout=10)
    return SampledRSS, active


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--stage-dir", type=Path)
    p.add_argument("--manifest", type=Path, help="frozen acquisition/staging manifest")
    p.add_argument("--out", type=Path)
    p.add_argument("--run-id")
    p.add_argument("--cohort")
    p.add_argument("--http-port", type=int, default=62923)
    p.add_argument("--tcp-port", type=int, default=63823)
    p.add_argument("--server-dir", type=Path)
    p.add_argument("--configs", choices=("core", "all"), default="all")
    p.add_argument("--cells", help="comma-separated view:key:scope IDs; explicitly partial matrix")
    p.add_argument("--memory-gib", type=float, default=60)
    p.add_argument("--max-seconds", type=int, default=7200)
    p.add_argument("--settle-timeout", type=int, default=300)
    p.add_argument("--keep-last", action="store_true", help="keep final tables on disk; server is still stopped")
    p.add_argument("--validate-only", action="store_true")
    p.add_argument("--selftest", action="store_true")
    p.add_argument("--query-hook", type=Path, help="reviewed hook module with run(**kwargs), frozen before server start")
    return p


def main():
    args = parser().parse_args()
    if args.selftest:
        selftest(); return
    require(args.stage_dir and args.manifest, "--stage-dir and --manifest are required")
    args.stage_dir, args.manifest = args.stage_dir.resolve(), args.manifest.resolve()
    require(args.manifest.is_file(), "missing frozen input manifest")
    input_manifest = json.loads(args.manifest.read_text())
    require(isinstance(input_manifest, dict), "stage manifest must be a JSON object")
    stage = Staged(args.stage_dir)
    stage.input_manifest, stage.manifest_path = input_manifest, args.manifest
    input_manifest_sha = sha(args.manifest)
    frozen_files = input_manifest.get("files", {})
    for name,record in frozen_files.items():
        require(Path(name).name == name and isinstance(record,dict) and record.get("sha256"), "invalid frozen stage file entry")
        require((args.stage_dir/name).is_file() and sha(args.stage_dir/name) == record["sha256"], "frozen stage file mismatch: "+name)
    if args.validate_only:
        print(json.dumps(dict(status="validated", requests=stage.api.num_rows, messages=stage.msg.num_rows,
                              sessions=stage.sessions, logical_request_bytes=stage.logical_request_bytes,
                              source_oracles=stage.source_oracles)))
        return
    require(args.out and args.run_id and args.cohort, "--out, --run-id and --cohort are required")
    require(bool(re.fullmatch(r"[A-Za-z0-9_\-]{1,64}", args.run_id)), "invalid run ID")
    require(bool(re.fullmatch(r"[A-Za-z0-9_\-]{1,64}", args.cohort)), "invalid cohort")
    require(1024 < args.http_port < 65536 and 1024 < args.tcp_port < 65536 and args.http_port != args.tcp_port, "invalid private ports")
    args.out = args.out.resolve()
    server_dir = (args.server_dir or args.out.parent / (args.out.name + "_server")).resolve()
    for first, second in ((args.out, args.stage_dir), (server_dir, args.stage_dir), (server_dir, args.out)):
        require(first != second and first not in second.parents and second not in first.parents, "stage/output/server directories must be separate")
    require(not args.out.exists() and not server_dir.exists(), "use fresh output and server paths")
    for port in (args.http_port, args.tcp_port):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port))
    scopes = ["B128_W2", "B128_W128"] if args.configs == "core" else list(CONFIGS)
    full = [(view, key, scope) for view in ("req", "msg") for key in ("sess", "layout_time") for scope in scopes]
    selected = set(args.cells.split(",")) if args.cells else None
    cells = [cell for cell in full if selected is None or ":".join(cell) in selected]
    require(bool(cells) and (selected is None or len(cells) == len(selected)), "invalid selected cells")
    args.out.mkdir(parents=True)
    import common10 as H
    import codec_timestamp_support as support
    from practical import cpu_quiet_sample
    import psutil
    require(sys.platform == "linux" and hasattr(os,"sched_getaffinity"), "run measurements inside the controlled Linux VM")
    require(len(os.sched_getaffinity(0)) == 6 and (15 << 30) <= psutil.virtual_memory().total <= (17 << 30),
            "frozen portable profile requires 6 available CPUs and 16 GiB physical RAM")
    H.RES, H.R10 = str(args.out), str(server_dir)
    H.CH_DATA, H.TMP = str(server_dir / "ch_data"), str(server_dir / "tmp")
    H.HTTP, H.TCP = args.http_port, args.tcp_port
    H.DB = "eab14_" + hashlib.sha256(args.run_id.encode()).hexdigest()[:16]
    H.MEMGB, H.POOL, H.POOL_ZERO = args.memory_gib, 1, True
    stage.tag = args.cohort
    original = (H.make_tables, H.insert_batch, H.RssSampler, H.parts_state)
    H.make_tables = lambda c, v, k, cfg, DBN=H.DB, names_extra="": make_tables(H, c, v, k, cfg, DBN)
    H.insert_batch = insert_batch
    H.RssSampler, samplers = sampler_class(H)
    H.parts_state = lambda c, db, names, spread: metadata_state(H, original[3], c, db, names, spread)
    import practical
    import eab.common
    import eab.systems.base
    source_paths = [Path(x).resolve() for x in
        (__file__, H.__file__, support.__file__, practical.__file__, eab.common.__file__, eab.systems.base.__file__)]
    source = {str(path.relative_to(CODE)): sha(path) for path in source_paths}
    hook = None
    if args.query_hook:
        args.query_hook = args.query_hook.resolve()
        require(args.query_hook.is_file(), "missing query hook")
        source["query_hook:"+args.query_hook.name] = sha(args.query_hook)
        spec = importlib.util.spec_from_file_location("rev14_query_hook", args.query_hook)
        require(spec is not None and spec.loader is not None, "invalid query hook")
        hook = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(hook)
        require(callable(getattr(hook,"run",None)), "query hook has no run function")
    manifest = dict(run_id=args.run_id, cohort=args.cohort, configs=CONFIGS, selected_cells=cells,
                    declared_matrix_cells=len(full), expected_executed_cells=len(cells), partial_matrix=bool(selected),
                    stage_manifest_sha256=input_manifest_sha, staged_files=stage.fingerprints,
                    source_sha256=source, query_hook=str(args.query_hook) if hook else None,
                    query_sweep=bool(hook), storage_build_performance_claims_allowed=False,
                    query_claims_require_hook_evidence=True,
                    time_key="immutable replay layout_ts; canonical source ts preserved",
                    message_time="first replay request containing catalogue ordinal",
                    ddl_addition="layout_ts Float64 in every table; metadata bytes counted",
                    replay_schedule_sha256=input_manifest.get("replay_schedule_sha256"),
                    replay_metadata=input_manifest.get("replay"),
                    merge_budget=MERGE_BUDGET, requested_server_memory_GiB=args.memory_gib,
                    host_RAM_B=psutil.virtual_memory().total, ncpu=os.cpu_count(),
                    RSS_semantics="phase sampled process-tree RSS, not kernel VmHWM",
                    build_time_semantics="single-pass informational load/FINAL wall time; no throughput claim",
                    max_seconds=args.max_seconds, http_port=H.HTTP, tcp_port=H.TCP,
                    database=H.DB, server_dir=str(server_dir), stage_dir=str(args.stage_dir),
                    table_compression_settings=H.CH_SET,
                    source_oracles=stage.source_oracles, started_UTC=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    began = time.monotonic(); completed = []
    def write(name, row):
        support.write_csv(args.out / name, row)
    def checkpoint(state, **extra):
        (args.out / "status.json").write_text(json.dumps(dict(state=state, elapsed_s=round(time.monotonic()-began, 3), completed_cells=len(completed), **extra), indent=2) + "\n")
    def interrupt(signum, frame):
        raise MatrixFailure("matrix interrupted or wall-clock budget exceeded")
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGALRM):
        signal.signal(sig, interrupt)
    signal.setitimer(signal.ITIMER_REAL, args.max_seconds)
    try:
        checkpoint("starting")
        H.start()
        H.env_json(str(args.out / "environment.json"))
        client = H.chc()
        disk = client.query("SELECT path FROM system.disks WHERE name='default'").result_rows
        require(len(disk) == 1 and Path(disk[0][0]).resolve() == Path(H.CH_DATA).resolve(),
                "HTTP server data directory does not belong to this run")
        pid = H.server_pid()
        command = psutil.Process(pid).cmdline() if pid else []
        require(f"--path={H.CH_DATA}/" in command and f"--http_port={H.HTTP}" in command,
                "server PID does not belong to this run")
        settings = actual_settings(H, client)
        client.close()
        write("actual_server_settings.csv", dict(phase="startup", **settings))
        for view, key, scope in cells:
            checkpoint("running", cell=":".join((view,key,scope)))
            require(time.monotonic()-began < args.max_seconds, "matrix wall-clock budget exceeded")
            client = H.chc(); settings = actual_settings(H, client); client.close()
            write("actual_server_settings.csv", dict(phase=":".join((view,key,scope)), **settings))
            # A quiet gate records eligibility; build time remains single-pass.
            quiet_end = time.monotonic() + 300; consecutive = 0
            while consecutive < 3:
                require(time.monotonic() < quiet_end, "matrix quiet gate timed out")
                percentages = psutil.cpu_percent(interval=1, percpu=True)
                affinity = sorted(os.sched_getaffinity(0))
                good = cpu_quiet_sample(percentages, affinity, 5, 20)
                consecutive = consecutive + 1 if good else 0
                write("quiet.csv", dict(view=view, key=key, scope=scope, consecutive=consecutive,
                                       mean_cpu=sum(percentages[i] for i in affinity)/len(affinity), max_cpu=max(percentages[i] for i in affinity)))
            config = dict(CONFIGS[scope], name=scope)
            rows = H.run_cell(None, stage, "replay", view, key, config,
                              str(args.out / "cells.csv"), dict(cohort=args.cohort),
                              DBN=H.DB, settle_timeout=args.settle_timeout, keep=True)
            for phase,sampling in zip(("load","settle","final"),samplers[-1].phase_samples):
                write("memory_sampling.csv",dict(view=view,key=key,scope=scope,phase=phase,**sampling))
            final = rows[-1]
            require(final["state"] == "final" and int(final["failed_all"]) == 0, "failed merge in matrix cell")
            require(not any(int(row.get("settle_timeout", 0)) for row in rows), "settle timeout in matrix cell")
            client = H.chc()
            names = ["arr_api"] if view == "req" else ["arr_msg", "arr_req"]
            for table in names:
                ddl = client.command(f"SHOW CREATE TABLE {H.DB}.{table}")
                write("actual_table_ddl.csv", dict(view=view, key=key, scope=scope, table=table, create_table_query=ddl))
            oracles = verify_tables(client, H.DB, view, stage)
            for oracle in oracles:
                write("oracles.csv", dict(view=view, key=key, scope=scope, **oracle))
            if hook:
                require(sha(args.query_hook) == source["query_hook:"+args.query_hook.name], "query hook changed during run")
                hook.run(client=client, H=H, stage=stage, view=view, key=key, scope=scope, out=args.out)
            record = dict(cohort=args.cohort, view=view, key=key, scope=scope, verified=True,
                          bytes=final["bytes"], parts=final["parts"], failed_merges=0)
            write("completed.csv", record); completed.append(record)
            if not (args.keep_last and (view,key,scope) == cells[-1]):
                for table in names:
                    client.command(f"DROP TABLE {H.DB}.{table} SYNC")
            client.close()
        stage.verify_unchanged()
        require(sha(args.manifest) == input_manifest_sha, "frozen stage manifest changed during run")
        for name,record in frozen_files.items():
            require(sha(args.stage_dir/name) == record["sha256"], "frozen auxiliary stage file changed: "+name)
        for path in source_paths:
            require(sha(path) == source[str(path.relative_to(CODE))], "imported runtime source changed during run")
        require(len(completed) == len(cells), "incomplete requested matrix")
        query_completion_path = args.out/"query_completed.csv"
        query_completions = list(csv.DictReader(query_completion_path.open())) if query_completion_path.exists() else []
        proof = dict(status="passed", run_id=args.run_id, cohort=args.cohort,
                     completed_cells=len(completed), declared_matrix_cells=len(full),
                     full_requested_matrix=selected is None, configs=args.configs,
                     canonical_stage_oracles=stage.source_oracles,
                     query_hook_supplied=bool(hook), queries_run=bool(query_completions),
                     query_cells_completed=len(query_completions),
                     source_manifest_sha256=sha(args.out / "manifest.json"),
                     input_stage_manifest_sha256=input_manifest_sha,
                     GCP_actions=False, original_GCP_timing_reproduction=False,
                     full_manuscript_reproduction=False, public_release=False)
        checkpoint("verified_pending_cleanup")
    except BaseException as error:
        checkpoint("failed", error_type=type(error).__name__, reason=str(error) if isinstance(error, MatrixFailure) else "external exception; inspect private logs")
        for index,sampler in enumerate(samplers):
            with sampler.lock:
                phase_samples = list(sampler.phase_samples)
            for phase,sampling in enumerate(phase_samples):
                write("failure_memory_sampling.csv",dict(sampler_index=index,phase_index=phase,**sampling))
        # run_cell may abort before writing its final summaries. Preserve all
        # available part events for the current UUIDs rather than lose failed
        # merges to a later rebuild. No source text or exception SQL is saved.
        failure_client = None
        try:
            failure_client = H.chc()
            names = [row[0] for row in failure_client.query(
                "SELECT name FROM system.tables WHERE database={db:String} AND startsWith(name,'arr_')",
                parameters={"db":H.DB}).result_rows]
            if names:
                uuids = H.table_uuids(failure_client,H.DB,names)
                for event in H.partlog_rows(failure_client,uuids):
                    write("failure_part_events.csv",dict(table=event[2],event_type=event[0],
                        event_time=str(event[1]),part=event[3],size_in_bytes=event[4],
                        read_bytes=event[6],read_rows=event[7],peak_memory_usage=event[9],
                        duration_ms=event[10],error=event[12],algorithm=event[13]))
        except BaseException:
            write("failure_capture.csv",dict(status="part_event_capture_unavailable"))
        finally:
            if failure_client:
                failure_client.close()
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        for sampler in samplers:
            sampler.close()
        try:
            support.owned_stop(H, args.out)
        except BaseException:
            checkpoint("failed", reason="owned server cleanup did not verify")
            raise
        finally:
            H.make_tables, H.insert_batch, H.RssSampler, H.parts_state = original
    proof["owned_server_cleanup_verified"] = True
    (args.out / "SUCCESS.json").write_text(json.dumps(proof, indent=2) + "\n")
    checkpoint("complete")
    print(json.dumps({k:v for k,v in proof.items() if k != "canonical_stage_oracles"}))


def selftest():
    import pyarrow as pa
    import pyarrow.parquet as pq
    from eab.systems.base import body_of
    from eab.common import make_msg, split_msg
    with tempfile.TemporaryDirectory(prefix="llm-log-layouts-rev14-matrix-selftest-") as temporary:
        folder = Path(temporary)
        messages = [make_msg("user", "A\nquote \\\" Ω", 4, 0., "u"),
                    make_msg("assistant", "B", 1, 0., "u")]
        rows = []
        for ordinal, message in enumerate(messages):
            fields = split_msg(message)
            rows.append(dict(zip(MSG_STAGE, ["s", ordinal, -1, *fields, 1.])))
        req = [dict(sid="s",turn=0,ts=0.,tokens=4,ords=[0],layout_ts=1.),
               dict(sid="s",turn=1,ts=0.,tokens=9,ords=[1,0,0],layout_ts=2.)]
        rows[1]["layout_ts"] = 2.
        api = [dict(sid="s",turn=r["turn"],tenant=None,ts=0.,tokens=r["tokens"],
                    body=body_of([split_msg(messages[o]) for o in r["ords"]]).decode(),layout_ts=r["layout_ts"]) for r in req]
        schemas = expected_schemas()
        pq.write_table(pa.Table.from_pylist(rows,schema=schemas["messages"]), folder/"messages.parquet")
        pq.write_table(pa.Table.from_pylist(req,schema=schemas["requests"]), folder/"requests.parquet")
        pq.write_table(pa.Table.from_pylist(api,schema=schemas["api"]), folder/"api.parquet")
        stage = Staged(folder)
        require(stage.source_oracles["arr_req"]["rows"] == 2, "fixture row count")
        require(stage.orders["replay"][2].tolist() == [1,1], "first-use catalogue insertion")
        class Stream:
            def __init__(self, rows): self.rows = rows
            def __enter__(self): return iter(self.rows)
            def __exit__(self, *args): return False
        class OracleClient:
            def __init__(self, corrupt=False): self.corrupt = corrupt
            def query_rows_stream(self, query, **kwargs):
                name = next(n for n in ("arr_api","arr_msg","arr_req") if "."+n+" " in query)
                table,columns = {"arr_api":(stage.api,API), "arr_msg":(stage.msg,MSG_STAGE),
                                 "arr_req":(stage.req,REQ)}[name]
                result = list(arrow_rows(table,columns))
                if self.corrupt and name == "arr_api": result[0][5] += " "
                return Stream(result)
        require(len(verify_tables(OracleClient(),"fixture","req",stage)) == 1, "request oracle fixture")
        require(len(verify_tables(OracleClient(),"fixture","msg",stage)) == 2, "normalized oracle fixture")
        try:
            verify_tables(OracleClient(corrupt=True),"fixture","req",stage)
        except MatrixFailure:
            pass
        else:
            raise MatrixFailure("stored body oracle failed to reject corruption")
        req[1]["ords"] = [0,1,0]
        pq.write_table(pa.Table.from_pylist(req,schema=schemas["requests"]), folder/"requests.parquet")
        try:
            Staged(folder)
        except MatrixFailure:
            pass
        else:
            raise MatrixFailure("oracle failed to reject ordinal-order corruption")
        FakeSampler, unused = sampler_class(SimpleNamespace(server_pid=os.getpid,
            chc=lambda:SimpleNamespace(close=lambda:None)))
        sampler = FakeSampler(); sampler.cur = lambda:100
        require(sampler.mark() == (100,None), "unsampled tracker must remain N/A")
        require(sampler.phase_samples[-1]["tracker_peak_B"] == "N/A", "unsampled tracker label")
        sampler.trk, sampler.tracker_samples = 123,1
        require(sampler.mark() == (100,123), "sampled tracker value")
        sampler.close()
        print(json.dumps(dict(status="passed", selftest=True, nonprefix_and_repeated_ordinals=True,
                              unicode_and_escaping=True, wrong_order_rejected=True,
                              full_row_storage_oracles=True, corrupt_stored_body_rejected=True,
                              unsampled_tracker_is_NA=True, benchmarks_run=False)))


if __name__ == "__main__":
    try:
        main()
    except BaseException as failure:
        if isinstance(failure, SystemExit):
            raise
        # Do not render driver exceptions, SQL parameters or source bodies.
        import traceback
        print("REV14 MATRIX FAILED: " + (str(failure) if isinstance(failure, MatrixFailure) else type(failure).__name__), file=sys.stderr)
        for frame in traceback.extract_tb(failure.__traceback__):
            print(f"FRAME {Path(frame.filename).name}:{frame.lineno} {frame.name}", file=sys.stderr)
        sys.exit(1)
