"""A: immutable timestamp/session keys x practical scopes, request-view queries.

No data, identifiers, SQL parameters or bodies are written to the result directory.
Q4b timing consumes an unordered full-body stream; a separate untimed sorted
RowBinary(sid,turn,body) SHA verifies identity and payload, not merely length.
"""
from __future__ import annotations
import argparse
import concurrent.futures
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import random
import signal
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time
import traceback
from types import SimpleNamespace
import uuid

CODE = Path(__file__).resolve().parent.parent
for directory in (CODE, CODE / "eab_rev10", CODE / "eab_rev11", CODE / "eab_rev12"):
    sys.path.insert(0, str(directory))
import codec_timestamp_support as S
from practical import cpu_quiet_sample, percentile, q1_body

CONFIGS = {
    "default": dict(codec="ZSTD(3)"),
    "B16_W24": dict(codec="ZSTD(3, 24)", block_MiB=16),
    "B128_W27": dict(codec="ZSTD(3, 27)", block_MiB=128),
}
KEYS = {"sess": "(sid, turn)", "true_ts": "(ts, sid, turn)"}


def encoded_row(sid, turn, body):
    sid = sid.encode("utf-8")
    body = body.encode("utf-8") if isinstance(body, str) else body
    return S.varint(len(sid)) + sid + struct.pack("<i", int(turn)) + S.varint(len(body)) + body


def oracle_digest(rows):
    """rows: canonical-order (sid, turn, body); never concatenate the corpus."""
    digest = hashlib.sha256()
    size = count = 0
    for sid, turn, body in rows:
        value = encoded_row(sid, turn, body)
        digest.update(value)
        size += len(value)
        count += 1
    return digest.hexdigest(), size, count


def hash_stream(client, query, params, settings):
    digest = hashlib.sha256()
    size = 0
    with client.raw_stream(query, parameters=params, fmt="RowBinary", settings=settings) as stream:
        chunks = iter(lambda: stream.read(4 << 20), b"") if hasattr(stream, "read") else iter(stream)
        for chunk in chunks:
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def consume_stream(client, query, params, settings):
    size = 0
    with client.raw_stream(query, parameters=params, fmt="RowBinary", settings=settings) as stream:
        chunks = iter(lambda: stream.read(4 << 20), b"") if hasattr(stream, "read") else iter(stream)
        for chunk in chunks:
            size += len(chunk)
    return size


def make_ranges(timestamps, fractions=(0.001, 0.01, 0.1)):
    """Timestamp predicates shared by all cells; ties can enlarge selected share."""
    values = sorted(float(t) for t in timestamps)
    S.require(bool(values) and all(math.isfinite(t) for t in values), "invalid timestamp population")
    n = len(values)
    ranges = []
    for fraction in fractions:
        for anchor in (0.25, 0.5, 0.75):
            lo_index = min(n-1, int(anchor*n))
            hi_index = min(n-1, lo_index+max(1, int(fraction*n))-1)
            lo, hi = values[lo_index], math.nextafter(values[hi_index], math.inf)
            S.require(math.isfinite(hi) and lo < hi, "timestamp range cannot be represented")
            ranges.append(dict(name=f"sel{fraction*100:g}pct", anchor=anchor, lo=lo, hi=hi))
    return ranges


def query_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def atomic_csv(path, rows):
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", newline="") as stream:
        if rows:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--http-port", type=int, default=62623)
    p.add_argument("--tcp-port", type=int, default=63523)
    p.add_argument("--memory-gib", type=int, default=60)
    p.add_argument("--max-seconds", type=int, default=9720)
    p.add_argument("--quiet-timeout", type=int, default=600)
    p.add_argument("--validate-only", action="store_true")
    p.add_argument("--synthetic-preflight", action="store_true",
                   help="small public synthetic input; 6 cells, reduced probes/repetitions, never paper eligible")
    return p


def synthetic_window():
    """Public generated fixture, 512 rows with timestamp ties and unique identities."""
    import numpy as np
    import pyarrow as pa
    n = 512
    rows = []
    for i in range(n):
        sid, turn = f"public_session_{i % 8:02d}", i // 8
        rows.append(dict(sid=sid, turn=turn, tenant=None, ts=float(i // 3), tokens=i % 19,
                         body=json.dumps(dict(public_fixture=True, turn=turn, content="abc" * 200), separators=(",", ":"))))
    schema = pa.schema([("sid", pa.string()), ("turn", pa.int32()), ("tenant", pa.string()),
                        ("ts", pa.float64()), ("tokens", pa.int64()), ("body", pa.string())])
    api = pa.Table.from_pylist(rows, schema=schema)
    ws = SimpleNamespace(api=api, req_turn=np.asarray([r["turn"] for r in rows], dtype=np.int32),
                         body_len=np.asarray([len(r["body"].encode()) for r in rows]), n_req=n)
    perm = np.arange(n, dtype=np.int64)
    order = (perm, np.array([], dtype=np.int64), np.zeros(n, dtype=np.int64), [(i, min(i+64,n)) for i in range(0,n,64)])
    return SimpleNamespace(tag="synthetic_public", ws=ws, orders={"real":order})


def main():
    a = parser().parse_args()
    S.valid_run_id(a.run_id)
    S.require(0 < a.http_port < 65536 and 0 < a.tcp_port < 65536 and a.http_port != a.tcp_port, "invalid ports")
    S.require(a.memory_gib > 0 and a.max_seconds > 0 and a.quiet_timeout > 0, "invalid resource limit")
    S.require(not os.environ.get("LAT_NODROP"), "cold-cache bypass is forbidden")
    import common10 as H
    root = Path(H.ROOT).resolve()
    out = a.out.resolve()
    scratch = root / "processed/eab" / ("rev13_keyscope_" + a.run_id)
    tags = ["synthetic_public"] if a.synthetic_preflight else ["ohs21", "v2r0421"]
    stages = {}
    if not a.synthetic_preflight:
        for tag in tags:
            folder = root / "processed/eab" / H.WINDOWS[tag] / tag
            for name in ("api.parquet", "sessions.parquet", "messages.parquet", "requests.parquet", "calls.parquet", "params.json"):
                S.require((folder/name).is_file(), "missing input " + tag + "/" + name)
            stages[tag] = folder
    S.require(not out.exists() and not scratch.exists(), "output or scratch exists; use a fresh run-id")
    if a.validate_only:
        print(json.dumps(dict(validated=True, expected_cells=len(tags)*6, paper_eligible=not a.synthetic_preflight)))
        return
    S.require(sys.platform.startswith("linux"), "measurement requires Linux cache and process controls")
    for port in (a.http_port, a.tcp_port):
        with socket.socket() as check:
            try:
                check.bind(("127.0.0.1", port))
            except OSError:
                raise S.ControlFailure("selected port is already in use") from None
    H.RES, H.R10 = str(out), str(scratch)
    H.CH_DATA, H.TMP = str(scratch/"ch_data"), str(scratch/"tmp")
    H.HTTP, H.TCP, H.DB = a.http_port, a.tcp_port, "eab13keyscope"
    H.MEMGB, H.POOL, H.POOL_ZERO = a.memory_gib, 16, False
    from eab_arrival import layouts as LY
    LY.SCRATCH, LY.ch_client, LY.DB = H.TMP, H.chc, H.DB
    out.mkdir(parents=True)
    began = time.monotonic()
    completed = []
    state = dict(phase="startup", cell=None)
    reps, probe_count, cold_count, episodes, episode_seconds = (1, 3, 2, 1, 1) if a.synthetic_preflight else (5, 50, 20, 3, 15)
    affinity = sorted(os.sched_getaffinity(0))
    manifest = dict(run_id=a.run_id, expected_cells=len(tags)*6, tags=tags, view="req", keys=KEYS,
                    configs=CONFIGS, http=H.HTTP, tcp=H.TCP, memory_gib=a.memory_gib,
                    affinity=affinity, reps=reps, warm_probes=probe_count, cold_probes=cold_count,
                    concurrent_clients=32, episodes=episodes, episode_seconds=episode_seconds,
                    paper_eligible=not a.synthetic_preflight,
                    query_semantics="Q1 canonical bytes; Q4a sum/count; Q4b unordered complete body stream, untimed canonical identity+payload SHA",
                    tail_note="Q4 five-sample empirical p95 equals sample maximum",
                    quiet="affinity cores: mean<=5%, max<=20%, 3 consecutive one-second samples",
                    memory="per-query tracker separate from sampled process RSS and kernel HWM; throughput includes loopback Python clients",
                    source_sha256=S.sha256_file(__file__), common10_sha256=S.sha256_file(H.__file__))
    (out/"manifest.json").write_text(json.dumps(manifest, indent=2)+"\n")

    def write(name, row):
        S.write_csv(out/name, row)

    def budget():
        S.require(time.monotonic()-began < a.max_seconds, "A stage wall-clock cap reached")

    def interrupted(signum, frame):
        raise S.ControlFailure("A stage terminated or wall-clock cap reached")
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGALRM, interrupted)
    signal.setitimer(signal.ITIMER_REAL, a.max_seconds)

    def quiet(phase):
        import psutil
        state["phase"] = phase
        end = time.monotonic()+a.quiet_timeout
        consecutive = 0
        while consecutive < 3:
            budget()
            S.require(time.monotonic() < end, "CPU quiet timeout")
            values = psutil.cpu_percent(interval=1, percpu=True)
            good = cpu_quiet_sample(values, affinity, 5, 20)
            consecutive = consecutive+1 if good else 0
            write("quiet.csv", dict(phase=phase, elapsed_s=round(time.monotonic()-began,3),
                                    mean_cpu=round(statistics.mean(values[i] for i in affinity),3),
                                    max_cpu=round(max(values[i] for i in affinity),3),
                                    consecutive=consecutive, loadavg=os.getloadavg()[0]))

    def owned_stop():
        S.owned_stop(H, out)

    def restart():
        owned_stop()
        H.start()
        c = H.chc()
        try:
            disk = str(c.command("select path from system.disks limit 1"))
            S.require(str(scratch)+"/" in disk, "server is outside owned scratch")
            write("server_settings.csv", dict(phase=state["phase"],
                  max_server_memory_usage=c.command("select value from system.server_settings where name='max_server_memory_usage'"),
                  background_pool_size=c.command("select value from system.server_settings where name='background_pool_size'"),
                  disk_path=disk))
        finally:
            c.close()

    def reset_hwm(rs):
        for proc in [rs.p]+rs.p.children(recursive=True):
            Path(f"/proc/{proc.pid}/clear_refs").write_text("5")
        S.require(rs.hwm() > 0, "kernel HWM reset unavailable")
        rs.rss, rs.trk = rs.cur(), 0

    def cold(c, cell, trial):
        proc = subprocess.run(["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], capture_output=True, timeout=30)
        S.require(proc.returncode == 0, "OS cache drop failed")
        success, unsupported = [], []
        for name in ("MARK", "UNCOMPRESSED", "PRIMARY INDEX", "INDEX MARK", "INDEX UNCOMPRESSED", "PAGE", "QUERY CONDITION"):
            try:
                c.command(f"system drop {name} cache")
                success.append(name)
            except Exception:
                S.require(name not in {"MARK", "UNCOMPRESSED", "PRIMARY INDEX"}, "required ClickHouse cache drop failed")
                unsupported.append(name)
        write("cache_control.csv", dict(**cell, trial=trial, os_dropped=1, dropped="|".join(success), optional_unsupported="|".join(unsupported)))

    def metrics(c, prefix):
        c.command("system flush logs")
        rows = c.query("select memory_usage,read_bytes,read_rows,ProfileEvents['SelectedMarks'],ProfileEvents['SelectedParts'] "
                       "from system.query_log where type='QueryFinish' and startsWith(log_comment,{p:String})",
                       parameters={"p":prefix}).result_rows
        S.require(bool(rows), "missing timed query-log rows")
        return dict(sql_queries=len(rows), query_mem_max_B=max(r[0] for r in rows),
                    read_bytes_p50=int(statistics.median(r[1] for r in rows)), read_rows_p50=int(statistics.median(r[2] for r in rows)),
                    selected_marks_p50=int(statistics.median(r[3] for r in rows)), selected_parts_p50=int(statistics.median(r[4] for r in rows)))

    def sampler_start():
        rs = H.RssSampler()
        rs.start()
        reset_hwm(rs)
        return rs, rs.cur()

    def sampler_stop(rs):
        result = dict(sampled_peak_rss_B=rs.rss, kernel_hwm_B=rs.hwm())
        rs.close()
        rs.join(timeout=2)
        rs.c.close()
        return result

    try:
        restart()
        H.env_json(str(out/"env.json"))
        for tag in tags:
            state.update(phase="load_input", cell=dict(tag=tag))
            W = synthetic_window() if a.synthetic_preflight else H.Win(tag, orders=("real",))
            ws = W.ws
            sid = ws.api.column("sid").to_pylist()
            turns = ws.req_turn.tolist()
            ts = ws.api.column("ts").to_pylist()
            tokens = ws.api.column("tokens").to_pylist()
            bodies = ws.api.column("body")
            index = {(s,int(t)):i for i,(s,t) in enumerate(zip(sid,turns))}
            S.require(len(index) == len(sid), "duplicate request identities")
            if a.synthetic_preflight:
                probes = list(index)[:probe_count]
                input_files = {"synthetic_generator_sha256":manifest["source_sha256"]}
            else:
                probes = [tuple(p) for p in json.loads((stages[tag]/"params.json").read_text())["q1_probes"][:probe_count]]
                S.require(len(probes) == probe_count and all(p in index for p in probes), "insufficient or invalid Q1 probes")
                input_files = {name:S.sha256_file(stages[tag]/name) for name in ("api.parquet", "calls.parquet", "params.json")}
            truth = {p:bodies[index[p]].as_py().encode("utf-8") for p in probes}
            ranges = make_ranges(ts)
            canonical = sorted(range(len(ts)), key=lambda i:(ts[i],sid[i],int(turns[i])))
            for rg in ranges:
                ids = [i for i in canonical if rg["lo"] <= ts[i] < rg["hi"]]
                S.require(bool(ids), "empty Q4 range")
                rg["count"] = len(ids)
                rg["tokens"] = sum(int(tokens[i]) for i in ids)
                rg["digest"], rg["canonical_bytes"], _ = oracle_digest((sid[i],turns[i],bodies[i].as_py()) for i in ids)
                rg["body_bytes"] = sum(len(S.varint(len(v)))+len(v) for v in (bodies[i].as_py().encode("utf-8") for i in ids))
                rg["range_sha256"] = query_hash({k:rg[k] for k in ("name","anchor","lo","hi")})
            full_digest = oracle_digest((sid[i],turns[i],bodies[i].as_py()) for i in canonical)
            write("inputs.csv", dict(tag=tag, requests=len(ts), sessions=len(set(sid)),
                  input_sha256=query_hash(input_files), query_choices_sha256=query_hash(dict(probes=probes,ranges=[{k:r[k] for k in ("name","anchor","lo","hi")} for r in ranges])),
                  canonical_payload_sha256=full_digest[0], timestamp_ties=len(ts)-len(set(ts)),
                  order_sha256=query_hash(W.orders["real"][0].tolist())))
            for key, order_by in KEYS.items():
                for scope, config in CONFIGS.items():
                    budget()
                    cell = dict(tag=tag, view="req", key=key, scope=scope)
                    state["cell"] = cell
                    quiet("before_build")
                    state["phase"] = "build"
                    # Use the same schema under both keys; key=sess avoids a mutable seq column.
                    cfg = dict(name=scope, order_by=order_by, **config)
                    built = H.run_cell(LY, W, "real", "req", "sess", cfg, str(out/"build_cells.csv"),
                                       dict(treatment_key=key), DBN=H.DB, keep=True)[-1]
                    S.require(built["failed_all"] == 0 and built["parts"] == 1, "FINAL build incomplete or merge failure")
                    restart()
                    quiet("before_serial")
                    c = H.chc()
                    table = f"{H.DB}.arr_api"
                    try:
                        write("ddl.csv", dict(**cell, ddl=c.command(f"show create table {table}")))
                        prefix = uuid.uuid4().hex
                        settings = lambda label:dict(log_comment=label, use_query_condition_cache=0,max_execution_time=300)
                        got = hash_stream(c, f"select sid,turn,body from {table} order by ts,sid,turn", {}, settings(prefix+"full_verify"))
                        S.require(got == full_digest[:2], "full table identity/payload oracle failed")
                        agg = c.query(f"select count(),sum(tokens) from {table}").result_rows[0]
                        S.require((int(agg[0]),int(agg[1] or 0)) == (len(ts),sum(int(t) for t in tokens)), "full row/token oracle failed")
                        write("tables.csv", dict(**cell, bytes=built["bytes"], parts=built["parts"],
                              merge_tracker_peak_B=built["merge_peak_all_B"], requests=len(ts),
                              canonical_payload_sha256=got[0], verified=1))

                        def measure(name, mode, jobs, extra):
                            budget()
                            unique = prefix+"_"+name+"_"+mode+"_"+uuid.uuid4().hex+"_"
                            for fn, expected in jobs:
                                S.require(fn(unique+"verify") == expected, "serial query oracle failed")
                                if mode == "warm": fn(unique+"warmup")
                            rs, idle = sampler_start()
                            values = []
                            try:
                                for i,(fn,expected) in enumerate(jobs):
                                    for rep in range(reps):
                                        budget()
                                        if mode == "cold": cold(c,cell,f"{name}_{i}_{rep}")
                                        tick = time.perf_counter()
                                        answer = fn(unique+f"timed_{i}_{rep}")
                                        elapsed = (time.perf_counter()-tick)*1000
                                        S.require(answer == expected, "timed query oracle failed")
                                        values.append(elapsed)
                                        write("observations.csv", dict(**cell,query=name,mode=mode,probe_index=i,repetition=rep,wall_ms=round(elapsed,4),verified=1,**extra))
                                memory = sampler_stop(rs)
                            except BaseException:
                                sampler_stop(rs)
                                raise
                            write("queries.csv", dict(**cell,query=name,mode=mode,n=len(values),verified=1,
                                  p50_ms=percentile(values,50),p95_ms=percentile(values,95),idle_rss_B=idle,
                                  **memory,**metrics(c,unique+"timed_"),**extra))

                        q1 = lambda p,lc:q1_body(c,H.DB,"req",p,lc,None)
                        for mode, selected in (("warm",probes),("cold",probes[:cold_count])):
                            state["phase"] = "serial_q1_"+mode
                            measure("q1",mode,[(lambda lc,p=p:q1(p,lc),truth[p]) for p in selected],
                                    dict(range="",anchor="",range_sha256="",rows_in_range="",actual_selectivity=""))
                        for rg in ranges:
                            state["phase"] = "serial_q4"
                            params = dict(lo=rg["lo"], hi=rg["hi"])
                            predicate = "ts >= {lo:Float64} and ts < {hi:Float64}"
                            digest = hash_stream(c,f"select sid,turn,body from {table} where {predicate} order by ts,sid,turn",params,settings(prefix+"q4_identity"))
                            S.require(digest == (rg["digest"],rg["canonical_bytes"]), "Q4 canonical identity/payload oracle failed")
                            write("q4_oracles.csv",dict(**cell,range=rg["name"],anchor=rg["anchor"],range_sha256=rg["range_sha256"],
                                  expected_rows=rg["count"],canonical_sha256=digest[0],canonical_bytes=digest[1],verified=1))
                            extra = dict(range=rg["name"],anchor=rg["anchor"],range_sha256=rg["range_sha256"],
                                         rows_in_range=rg["count"],actual_selectivity=rg["count"]/len(ts))
                            def q4a(lc):
                                result = c.query(f"select sum(tokens),count() from {table} where {predicate}",parameters=params,settings=settings(lc)).result_rows[0]
                                return int(result[0] or 0),int(result[1])
                            def q4b(lc):
                                return consume_stream(c,f"select body from {table} where {predicate}",params,settings(lc))
                            measure("q4a","warm",[(q4a,(rg["tokens"],rg["count"]))],extra)
                            measure("q4b","warm",[(q4b,rg["body_bytes"])],extra)
                    finally:
                        c.close()
                    for episode in range(episodes):
                        budget()
                        state["phase"] = "concurrent"
                        restart()
                        quiet("before_concurrent")
                        c = H.chc()
                        prefix = uuid.uuid4().hex+"_concurrent_"
                        S.require(all(q1_body(c,H.DB,"req",p,prefix+"warmup",None)==truth[p] for p in probes),"concurrent warmup oracle failed")
                        rs, idle = sampler_start()
                        deadline, begin = [0.0],[0.0]
                        def release():
                            begin[0] = time.monotonic()
                            deadline[0] = begin[0]+episode_seconds
                        barrier = threading.Barrier(33,action=release)
                        def worker(k):
                            client = H.chc()
                            rng = random.Random(10000*episode+k)
                            values = []
                            try:
                                barrier.wait(timeout=60)
                                while time.monotonic() < deadline[0]:
                                    p = rng.choice(probes)
                                    tick = time.perf_counter()
                                    answer = q1_body(client,H.DB,"req",p,prefix+"timed",None)
                                    elapsed = (time.perf_counter()-tick)*1000
                                    S.require(answer==truth[p],"concurrent Q1 oracle failed")
                                    values.append(elapsed)
                                return values
                            finally:
                                client.close()
                        try:
                            with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
                                futures = [pool.submit(worker,k) for k in range(32)]
                                barrier.wait(timeout=60)
                                values = [v for f in futures for v in f.result()]
                                elapsed = time.monotonic()-begin[0]
                            S.require(bool(values),"empty concurrent episode")
                            memory = sampler_stop(rs)
                            write("concurrent.csv",dict(**cell,threads=32,episode=episode,ops=len(values),duration_s=round(elapsed,4),
                                  ops_per_s=round(len(values)/elapsed,4),p50_ms=percentile(values,50),p95_ms=percentile(values,95),
                                  verified=1,errors=0,idle_rss_B=idle,**memory,**metrics(c,prefix+"timed")))
                            for i,value in enumerate(values):
                                write("concurrent_observations.csv",dict(**cell,threads=32,episode=episode,observation=i,wall_ms=round(value,4)))
                        except BaseException:
                            sampler_stop(rs)
                            raise
                        finally:
                            c.close()
                    c = H.chc()
                    try:
                        c.command(f"drop table {H.DB}.arr_api sync")
                    finally:
                        c.close()
                    completed.append(dict(**cell,verified=1,query_rows=20,range_oracles=9,concurrent_episodes=episodes))
                    atomic_csv(out/"completed.csv",completed)
                    print(json.dumps(dict(completed=cell,completed_cells=len(completed))),flush=True)
        S.require(len(completed)==len(tags)*6,"incomplete A cell matrix")
        state["phase"] = "cleanup"
        owned_stop()
        proof=dict(status="passed",completed_cells=len(completed),expected_cells=len(tags)*6,
                   verified=True,paper_eligible=not a.synthetic_preflight,elapsed_s=round(time.monotonic()-began,3),
                   source_sha256=manifest["source_sha256"],immutable_timestamp_key=True,
                   q4_identity_payload_sha_verified=True,concurrent_episodes_per_cell=episodes)
        (out/"SUCCESS.json").write_text(json.dumps(proof,indent=2)+"\n")
    except BaseException as exc:
        (out/"FAILURE.json").write_text(json.dumps(dict(status="failed",error_type=type(exc).__name__,
            phase=state["phase"],cell=state["cell"],completed_cells=len(completed),elapsed_s=round(time.monotonic()-began,3)),indent=2)+"\n")
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL,0)
        owned_stop()


if __name__ == "__main__":
    S.safe_main(main)
