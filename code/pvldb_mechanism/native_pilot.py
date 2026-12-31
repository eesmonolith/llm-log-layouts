#!/usr/bin/env python3
"""Direct local materialization of complete-request and normalized tables."""
import argparse
import collections
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import tempfile
import time
import urllib.request

SCRATCH = Path(tempfile.gettempdir())
MIB = 1 << 20
TCP = 19547
HTTP = 18547

# Physical schemas from code/pvldb_che/che_lib.py and the rev10 pilot.
SCHEMAS = {
    "api": ("api.parquet", "turn", [
        ("sid", "String"), ("turn", "Int32"), ("tenant", "Nullable(String)"),
        ("ts", "Float64"), ("tokens", "Int64"), ("body", "String"),
    ]),
    "msg_local": ("messages.parquet", "ord", [
        ("sid", "String"), ("ord", "Int32"), ("parent", "Int32"),
        ("role", "LowCardinality(String)"), ("content", "Nullable(String)"),
        ("tool_name", "Nullable(String)"), ("tokens", "Int64"),
        ("ts", "Float64"), ("usr", "String"), ("extra", "Nullable(String)"),
    ]),
    "req_idx": ("requests.parquet", "turn", [
        ("sid", "String"), ("turn", "Int32"), ("ts", "Float64"),
        ("tokens", "Int64"), ("ords", "Array(Int32)"),
    ]),
}


def assert_free():
    if shutil.disk_usage(SCRATCH).free < 3 * 1024 * MIB:
        raise RuntimeError("Minimum free-disk budget exceeded")


def scratch_usage(path):
    return sum(p.stat().st_blocks * 512 for p in path.rglob("*") if p.is_file())


def inspect_blocks(path):
    # ClickHouse's compressed block: 16-byte checksum, 1-byte codec method,
    # 4-byte compressed length (including the 9-byte header), 4-byte raw length.
    # Verify every byte from the independent built-in --stat listing.
    counts, raw_bytes, stored_bytes = collections.Counter(), 0, 0
    raw_sizes, compressed_sizes = [], []
    with path.open("rb") as source:
        while header := source.read(25):
            if len(header) != 25:
                raise ValueError("Truncated native envelope")
            method, compressed, raw = struct.unpack_from("<BII", header, 16)
            if compressed < 9 or raw == 0:
                raise ValueError("Invalid native envelope")
            counts[f"{method:02x}"] += 1
            raw_bytes += raw
            stored_bytes += 16 + compressed
            raw_sizes.append(raw)
            compressed_sizes.append(compressed)
            source.seek(compressed - 9, 1)
        if stored_bytes != path.stat().st_size:
            raise ValueError("Native frame size failed full file coverage")
    check = subprocess.run(
        ["clickhouse", "compressor", "--stat", str(path)], check=True,
        text=True, capture_output=True,
    ).stdout.splitlines()
    if len(check) != len(raw_sizes):
        raise ValueError("ClickHouse --stat disagrees on block count")
    for line, raw, compressed in zip(check, raw_sizes, compressed_sizes):
        _, raw_read, compressed_read = line.split("\t")
        if int(raw_read) != raw or int(compressed_read) != compressed:
            raise ValueError("ClickHouse --stat disagrees on block sizes")
    return dict(file=path.name, stored_bytes=stored_bytes, raw_bytes=raw_bytes,
                codecs=dict(counts), blocks=raw_sizes, compressed=compressed_sizes)


class Server:
    config = """<clickhouse>
  <timezone>UTC</timezone>
  <max_server_memory_usage>8589934592</max_server_memory_usage>
  <background_pool_size>4</background_pool_size>
  <background_merges_mutations_concurrency_ratio>1</background_merges_mutations_concurrency_ratio>
  <merge_tree>
    <number_of_free_entries_in_pool_to_execute_mutation>0</number_of_free_entries_in_pool_to_execute_mutation>
    <number_of_free_entries_in_pool_to_execute_optimize_entire_partition>0</number_of_free_entries_in_pool_to_execute_optimize_entire_partition>
    <number_of_free_entries_in_pool_to_lower_max_size_of_merge>0</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
  </merge_tree>
  <user_files_path>{source_path}/</user_files_path>
  <send_crash_reports><enabled>false</enabled></send_crash_reports>
  <profiles><default>
    <log_queries>0</log_queries>
  </default></profiles>
  <quotas><default/></quotas>
  <users><default><profile>default</profile><quota>default</quota><password></password>
    <networks><ip>127.0.0.1</ip></networks>
  </default></users>
</clickhouse>
"""

    def __init__(self, output, source_path, threads, read_block_rows):
        self.output = output
        self.threads = threads
        self.read_block_rows = read_block_rows
        self.source_path = source_path
        self.process = None

    def __enter__(self):
        for port in [TCP, HTTP, 19548]:
            with socket.socket() as check:
                check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                check.bind(("127.0.0.1", port))
        (self.output / "db").mkdir(exist_ok=True)
        config = self.output / "config.xml"
        config.write_text(self.config.format(source_path=self.source_path))
        with (self.output / "startup.log").open("w") as log:
            self.process = subprocess.Popen(
                ["clickhouse", "server", f"--config-file={config}", "--",
                 f"--path={self.output}/db/", f"--http_port={HTTP}", f"--tcp_port={TCP}",
                 "--mysql_port=", "--postgresql_port=", "--interserver_http_port=19548",
                 "--listen_host=127.0.0.1", f"--logger.log={self.output}/server.log",
                 f"--logger.errorlog={self.output}/server.err.log", "--logger.level=warning",
                 "--logger.console=0"], cwd=self.output, stdout=log, stderr=subprocess.STDOUT,
                env={**os.environ, "CLICKHOUSE_WATCHDOG_ENABLE": "0"},
            )
        try:
            for _ in range(150):
                if self.process.poll() is not None:
                    raise RuntimeError("Dedicated ClickHouse server exited during startup")
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/ping", timeout=1) as response:
                        if response.read().strip() == b"Ok.":
                            return self
                except OSError:
                    pass
                time.sleep(.2)
            raise RuntimeError("Dedicated ClickHouse readiness timed out")
        except Exception:
            self.stop()
            raise

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(timeout=30)

    def __exit__(self, *_):
        self.stop()

    def query(self, sql, timeout=300):
        assert_free()
        args = ["clickhouse", "client", "--host=127.0.0.1", f"--port={TCP}",
                f"--max_threads={self.threads}", "--max_insert_threads=1", "--max_memory_usage=5500000000",
                "--max_bytes_before_external_sort=0", "--format=JSONEachRow", "--query", sql]
        if self.read_block_rows:
            args.insert(-2, f"--max_block_size={self.read_block_rows}")
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as errors:
            worker = subprocess.Popen(args, stdout=out, stderr=errors)
            end = time.monotonic() + timeout
            while worker.poll() is None:
                guards = (time.monotonic() < end
                          and scratch_usage(self.output) <= 512*MIB
                          and shutil.disk_usage(SCRATCH).free >= 3*1024*MIB)
                if not guards:
                    # Terminate just this own client and own server.
                    worker.terminate()
                    worker.wait(timeout=10)
                    self.stop()
                    raise RuntimeError("Dedicated benchmark timeout or disk guard fired")
                time.sleep(.1)
            if worker.returncode != 0:
                # Preserve return code without relaying SQL engine messages containing input.
                errors.seek(0)
                error = errors.read().decode(errors="replace")
                code = ""
                if "Code: " in error:
                    code = error.split("Code: ",1)[1].split(".",1)[0]
                    code = code if code.isdigit() else ""
                raise RuntimeError(f"Dedicated query failure: exit={worker.returncode}, ClickHouse code={code}")
            out.seek(0)
            return [json.loads(line) for line in out if line.strip()]

    def build(self, tag, name, block_mib):
        filename, id_key, schema = SCHEMAS[name]
        root = self.source_path / tag
        if not (root / filename).is_file():
            raise FileNotFoundError(f"Missing staged {tag}/{filename}")
        ddl = ", ".join(f"{column} {dtype} CODEC(ZSTD(3,27))" for column, dtype in schema)
        self.query(f"CREATE TABLE {name} ({ddl}) ENGINE=MergeTree ORDER BY (sid,{id_key}) "
                   f"SETTINGS min_compress_block_size={block_mib*MIB}, max_compress_block_size={block_mib*MIB}, "
                   "old_parts_lifetime=1, cleanup_delay_period=1, cleanup_delay_period_random_add=0, "
                   "max_cleanup_delay_period=1")
        prefix = ", ".join(f"CAST({'user' if column == 'usr' else column} AS {dtype}) AS {column}"
                           for column, dtype in schema)
        self.query(f"INSERT INTO {name} SELECT {prefix} FROM "
                   f"file('{root / filename}', Parquet) ORDER BY sid, {id_key}")

    def finalize(self, name):
        filter_expr = f"database=currentDatabase() AND table='{name}' AND active"
        initial_parts = self.query(f"SELECT count() AS n FROM system.parts WHERE {filter_expr}")[0]["n"]
        if int(initial_parts) > 1:
            self.query(f"OPTIMIZE TABLE {name} FINAL")
        return self.inspect(name, initial_parts)

    def inspect(self, name, initial_parts):
        filter_expr = f"database=currentDatabase() AND table='{name}' AND active"
        parts = self.query(f"SELECT path, part_type, bytes_on_disk, rows, data_compressed_bytes, "
                           f"data_uncompressed_bytes FROM system.parts WHERE {filter_expr}")
        columns = self.query(f"SELECT column, sum(column_data_compressed_bytes) AS compressed, "
                             f"sum(column_data_uncompressed_bytes) AS uncompressed "
                             f"FROM system.parts_columns WHERE {filter_expr} GROUP BY column")
        assert len(parts) == 1, name
        part = parts[0]
        part_path = Path(part.pop("path")).resolve()
        if not part_path.is_relative_to(self.output.resolve()):
            raise ValueError("Part path escaped scratch")
        files = [inspect_blocks(p) for p in sorted(part_path.glob("*.bin"))]
        if sum(f["stored_bytes"] for f in files) != int(part["data_compressed_bytes"]):
            raise ValueError("Native data streams do not account for compressed bytes")
        if sum(f["raw_bytes"] for f in files) != int(part["data_uncompressed_bytes"]):
            raise ValueError("Native data streams do not account for serialized bytes")
        return dict(part=part, part_path=str(part_path), columns=columns, files=files,
                    initial_parts=initial_parts)


def main():
    global SCRATCH
    parser = argparse.ArgumentParser()
    parser.add_argument("sample", choices=("v2r0125", "v2r0412", "v2r0421"))
    parser.add_argument("--block-mib", type=int, default=128, choices=(128, 512))
    parser.add_argument("--table", choices=SCHEMAS)
    parser.add_argument("--threads", type=int, choices=(1, 2), default=2)
    parser.add_argument("--read-block-rows", type=int, choices=(0, 1024), default=0)
    parser.add_argument("--project", type=Path, default=Path.cwd())
    parser.add_argument("--scratch", type=Path, default=SCRATCH)
    args = parser.parse_args()
    SCRATCH = args.scratch.resolve()
    SCRATCH.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=f"{args.sample}-", dir=SCRATCH))
    rows = {}
    for table in ([args.table] if args.table else SCHEMAS):
        table_out = out / table
        table_out.mkdir()
        source = args.project.resolve() / "processed/eab/exgentic"
        with Server(table_out, source, args.threads, args.read_block_rows) as db:
            version = db.query("SELECT version() AS version")[0]["version"]
            db.build(args.sample, table, args.block_mib)
        # The insert already finished. A fresh process avoids a false metadata
        # query failure from allocator retention at the same server cap.
        with Server(table_out, source, args.threads, args.read_block_rows) as db:
            rows[table] = db.finalize(table)
        result = rows[table]
        print(args.sample, table, result["part"], len(result["files"]), flush=True)
        (out / "partial_aggregates.json").write_text(json.dumps(dict(
            clickhouse=version, tag=args.sample, block_mib=args.block_mib, layout=rows,
        ), indent=2)+"\n")
    (out / "aggregates.json").write_text(json.dumps(dict(
        clickhouse=version, tag=args.sample, block_mib=args.block_mib, layout=rows,
        scratch_bytes=scratch_usage(out),
    ), indent=2)+"\n")
    print(out / "aggregates.json")


if __name__ == "__main__":
    main()
