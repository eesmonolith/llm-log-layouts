"""P0 practical configurations. New isolated output directory and server; no rev10 edits.

Run: EAB_ROOT=... EAB11_OUT=... python -I practical.py --run-id <unique-id>
Server settings inherit EAB10_MEMGB/POOL; HTTP/TCP default 59623/60523.
No query text, probe IDs, patterns, or result bodies are written to outputs.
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
import re
import signal
import statistics
import sys
import threading
import time
import traceback
import uuid

CONFIGS = {
    "default": dict(codec="ZSTD(3)"),
    "B16_W24": dict(codec="ZSTD(3, 24)", block_MiB=16),
    "B16_W27": dict(codec="ZSTD(3, 27)", block_MiB=16),
    "percol128_W27": dict(codec="ZSTD(3)", big_codec="ZSTD(3, 27)", big_block_MiB=128),
    "tableB128_W27": dict(codec="ZSTD(3, 27)", block_MiB=128),
}
PORTABLE_Q2_PROFILE = "representative_portable_q2"
PORTABLE_MERGE_PROFILE = "representative_portable_q2_merge1"
PORTABLE_Q2_PROFILES = (PORTABLE_Q2_PROFILE, PORTABLE_MERGE_PROFILE)
PORTABLE_Q2_SETTINGS = dict(max_block_size=32, preferred_block_size_bytes=1048576,
                            max_threads=1, log_query_settings=1)
PORTABLE_MERGE_SETTINGS = dict(background_pool_size=1,background_merges_mutations_concurrency_ratio=1,
    number_of_free_entries_in_pool_to_execute_mutation=0,
    number_of_free_entries_in_pool_to_lower_max_size_of_merge=0,
    number_of_free_entries_in_pool_to_execute_optimize_entire_partition=0)


class CheckFailure(RuntimeError):
    pass


def require(ok, message):
    if not ok:
        raise CheckFailure(message)


def percentile(values, q):
    require(bool(values), "empty latency samples")
    xs = sorted(values)
    return round(xs[max(0, math.ceil(q / 100 * len(xs)) - 1)], 4)


def cpu_quiet_sample(percentages, affinity, mean_limit=5.0, core_limit=20.0):
    values=[percentages[i] for i in affinity]
    return statistics.mean(values)<=mean_limit and max(values)<=core_limit


def q1_body(client, db, view, probe, comment, body_of):
    """Identical end-to-end Q1 in serial and concurrent trials, including reassembly."""
    st = {"log_comment": comment, "use_query_condition_cache": 0, "max_execution_time": 300}
    params = {"s": probe[0], "t": probe[1]}
    table = "arr_api" if view == "req" else "arr_req"
    column = "body" if view == "req" else "ords"
    first = client.query(f"select {column} from {db}.{table} where sid = {{s:String}} and turn = {{t:Int32}}",
                         parameters=params, settings=st).result_rows
    require(len(first) == 1, "Q1 must return one request")
    if view == "req":
        return first[0][0].encode("utf-8")
    ords = list(first[0][0])
    if not ords:
        return b"[]"
    rows = client.query(f"select ord, role, content, tool_name, tokens, ts, usr, extra from {db}.arr_msg "
                        "where sid = {s:String} and ord in {o:Array(Int32)}",
                        parameters={"s": probe[0], "o": sorted(set(ords))}, settings=st).result_rows
    by_ord = {row[0]: row[1:] for row in rows}
    require(set(ords) <= set(by_ord), "Q1 message membership mismatch")
    return body_of(by_ord[o] for o in ords)


def prepare_patterns(stage, destination, existing):
    """Reuse old choices or deterministically select rev10 patterns; private VM file only."""
    import collections
    import shutil
    if destination.exists():
        return
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if existing.exists():
        shutil.copyfile(existing, destination)
        destination.chmod(0o600)
        return
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    mt=pq.read_table(stage/"messages.parquet",columns=["sid","content"])
    sids=mt.column("sid").to_pylist()
    contents=mt.column("content").to_pylist()
    total=len(set(sids))
    last={}
    counts=collections.Counter()
    words=re.compile(r"(?<![A-Za-z0-9+/=_])[A-Za-z]{6,14}(?![A-Za-z0-9+/=_])")
    for sid,content in zip(sids,contents):
        if not content:
            continue
        for word in set(words.findall(content)):
            if last.get(word)!=sid:
                last[word]=sid
                counts[word]+=1
    selected={}
    for klass,(low,high) in {"rare":(0.01,0.03),"medium":(0.2,0.4),"common":(0.7,0.95)}.items():
        pool=[(w,n) for w,n in counts.items() if low*total<=n<=high*total and n>=2]
        if not pool:
            pool=[(w,n) for w,n in counts.items() if n>=2 and n<=total*high]
        pool.sort(key=lambda x:(abs(x[1]-(low+high)/2*total),x[0]))
        require(bool(pool),"no candidate for Q2 class "+klass)
        word=pool[0][0]
        matches=pc.match_substring(mt.column("content"),word)
        sessions=set(pc.unique(pc.filter(mt.column("sid"),matches)).to_pylist())
        selected[klass]=dict(pattern=word,sessions=len(sessions),sessions_total=total,
                             session_frac=round(len(sessions)/total,4))
    with destination.open("x") as f:
        json.dump(selected,f,indent=1)
    destination.chmod(0o600)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--tags", default="ohs21,v2r0421")
    ap.add_argument("--views", default="req,msg")
    ap.add_argument("--configs", default=",".join(CONFIGS))
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--probes", type=int, default=50)
    ap.add_argument("--cold-probes", type=int, default=20)
    ap.add_argument("--threads", default="1,32")
    ap.add_argument("--episodes", type=int, default=3)
    ap.add_argument("--episode-seconds", type=float, default=15)
    ap.add_argument("--q2-profile", choices=["original", *PORTABLE_Q2_PROFILES], default="original",
                    help="Optional advisory Q2 block/parallelism controls; changes the timing configuration")
    ap.add_argument("--quiet-timeout", type=int, default=900)
    ap.add_argument("--quiet-mode", choices=["cpu","loadavg"], default="cpu")
    ap.add_argument("--quiet-load", type=float, default=1.0)
    ap.add_argument("--quiet-cpu-percent", type=float, default=5.0)
    ap.add_argument("--quiet-core-max-percent", type=float, default=20.0)
    ap.add_argument("--quiet-consecutive-seconds", type=int, default=3)
    ap.add_argument("--max-runtime-seconds", type=int, default=10800)
    ap.add_argument("--validate-only", action="store_true")
    ap.add_argument("--prepare-patterns", action="store_true",
                    help="Explicitly prepare missing private VM pattern files; reuse rev10 choices when present")
    args = ap.parse_args()
    require(bool(re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.run_id)), "invalid run-id")
    tags, views, scopes = args.tags.split(","), args.views.split(","), args.configs.split(",")
    threads = [int(x) for x in args.threads.split(",")]
    require(set(tags) <= {"ohs21", "v2r0421"}, "P0 window scope exceeded")
    require(set(views) <= {"req", "msg"} and set(scopes) <= set(CONFIGS), "unknown configuration")
    require(all(n > 0 for n in threads) and min(args.reps, args.probes, args.cold_probes, args.episodes) > 0,
            "repetitions and probes must be positive")
    require(not os.environ.get("LAT_NODROP"), "LAT_NODROP is forbidden")
    code = Path(__file__).resolve().parent.parent
    sys.path.insert(0, str(code / "eab_rev10"))
    sys.path.insert(0, str(code))
    import common10 as H
    root = Path(H.ROOT)
    out = Path(os.environ.get("EAB11_OUT", str(code.parent / "results/eab/rev11" / args.run_id / "practical"))).resolve()
    scratch = root / "processed/eab" / ("rev11_practical_" + args.run_id)
    pattern_dir = Path(os.environ.get("EAB11_PATTERN_DIR", str(root / "rev10/patterns")))
    for tag in tags:
        stage = root / "processed/eab" / H.WINDOWS[tag] / tag
        for filename in ("params.json", "sessions.parquet", "messages.parquet", "requests.parquet", "api.parquet", "calls.parquet"):
            require((stage / filename).is_file(), "missing staged input " + tag + "/" + filename)
        if args.prepare_patterns:
            prepare_patterns(stage,pattern_dir/f"patterns_{tag}.json",root/"rev10/patterns"/f"patterns_{tag}.json")
        require((pattern_dir / ("patterns_" + tag + ".json")).is_file(), "missing existing pattern file " + tag)
    if args.validate_only:
        print(json.dumps(dict(validated=True, tags=tags, views=views, configs=scopes,
                              cells=len(tags)*len(views)*len(scopes), output=str(out))))
        return
    require(not out.exists(), "output directory already exists; use a new run-id/output")
    require(not scratch.exists(), "server scratch already exists; use a new run-id")
    H.RES = str(out)
    H.R10 = str(scratch)
    H.CH_DATA, H.TMP = str(scratch / "ch_data"), str(scratch / "tmp")
    H.HTTP, H.TCP = int(os.environ.get("EAB11_HTTP", "59623")), int(os.environ.get("EAB11_TCP", "60523"))
    H.DB = "eab11practical"
    require(not H.ch_up(), "selected port already has a server")
    out.mkdir(parents=True)
    started = time.monotonic()
    import numpy as np
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from eab.systems.base import body_of
    from eab_arrival import layouts as LY
    LY.SCRATCH, LY.ch_client, LY.DB = H.TMP, H.chc, H.DB
    records = dict(arguments=vars(args), root=str(root), http=H.HTTP, tcp=H.TCP,
                   configs={s:CONFIGS[s] for s in scopes}, semantics="exact body bytes; includes message reassembly",
                   cold="OS page cache and required CH caches dropped each observation",
                   qlog_memory="maximum physical SQL-query tracker; not sum or resident memory",
                   concurrency="3 independent fresh-server episodes by default, exact check each response",
                   quiet_control="Dedicated VM; affinity-core mean CPU <=5%, max core <=20%, 3 consecutive 1-second samples by default; loadavg recorded diagnostically",
                   pattern_sha256={t:hashlib.sha256((pattern_dir/f"patterns_{t}.json").read_bytes()).hexdigest() for t in tags})
    records["q2_profile"] = args.q2_profile
    records["q2_query_settings"] = PORTABLE_Q2_SETTINGS if args.q2_profile in PORTABLE_Q2_PROFILES else {}
    records["merge_budget_profile"] = PORTABLE_MERGE_SETTINGS if args.q2_profile == PORTABLE_MERGE_PROFILE else {}
    (out / "manifest.json").write_text(json.dumps(records, indent=2))

    def write(name, row):
        H.append_fast(str(out / name), row)

    def server_settings(c):
        actual={name:c.command("select value from system.server_settings where name={n:String}",parameters={"n":name})
                for name in ("max_server_memory_usage","background_pool_size")}
        if args.q2_profile == PORTABLE_MERGE_PROFILE:
            actual['background_merges_mutations_concurrency_ratio']=c.command(
                "select value from system.server_settings where name='background_merges_mutations_concurrency_ratio'")
            for name in PORTABLE_MERGE_SETTINGS:
                if name.startswith('number_of_free_entries'):
                    actual[name]=c.command("select value from system.merge_tree_settings where name={n:String}",parameters={"n":name})
            require(all(float(actual[k])==v for k,v in PORTABLE_MERGE_SETTINGS.items()),
                    "fixed coupled merge controls not applied")
        return actual

    def budget():
        require(time.monotonic() - started < args.max_runtime_seconds, "runtime cap reached")

    quiet_sequence=[0]
    def quiet(phase):
        import psutil
        quiet_sequence[0]+=1
        affinity=sorted(os.sched_getaffinity(0))
        stop = time.monotonic() + args.quiet_timeout
        consecutive=0
        while True:
            budget()
            require(time.monotonic() < stop, "machine did not become quiet")
            percentages=psutil.cpu_percent(interval=1,percpu=True)
            mean=statistics.mean(percentages[i] for i in affinity)
            highest=max(percentages[i] for i in affinity)
            load=os.getloadavg()[0]
            good=(cpu_quiet_sample(percentages,affinity,args.quiet_cpu_percent,args.quiet_core_max_percent)
                  if args.quiet_mode=="cpu" else load<args.quiet_load)
            consecutive=consecutive+1 if good else 0
            write("quiet_checks.csv",dict(**cell,phase=phase,check=quiet_sequence[0],mode=args.quiet_mode,
                  affinity="|".join(map(str,affinity)),cpu_mean_percent=round(mean,3),cpu_max_percent=round(highest,3),
                  loadavg1=round(load,3),sample_quiet=int(good),consecutive_quiet_seconds=consecutive))
            if consecutive>=args.quiet_consecutive_seconds:
                return load

    def owned_stop():
        """Wait for the owned watchdog/server tree AND data lock, not just HTTP close."""
        import fcntl
        import psutil
        stop_started=time.monotonic()
        owned=[]
        wanted_path=f"--path={H.CH_DATA}/"
        wanted_port=f"--http_port={H.HTTP}"
        for proc in psutil.process_iter(["pid","cmdline"]):
            try:
                cmd=proc.info["cmdline"] or []
                if wanted_path in cmd and wanted_port in cmd:
                    owned.append(proc)
            except (psutil.NoSuchProcess,psutil.AccessDenied):
                pass
        # A watchdog might have forked a server with a shorter argv. Include its children.
        descendants={p.pid:p for p in owned}
        for proc in owned:
            try:
                descendants.update({p.pid:p for p in proc.children(recursive=True)})
            except psutil.NoSuchProcess:
                pass
        for proc in descendants.values():
            try:
                if proc.status()!=psutil.STATUS_ZOMBIE:
                    proc.terminate()
            except psutil.NoSuchProcess:
                pass
        deadline=time.monotonic()+120
        status_file=Path(H.CH_DATA)/"status"
        while True:
            active=[]
            for proc in descendants.values():
                try:
                    if proc.is_running() and proc.status()!=psutil.STATUS_ZOMBIE:
                        active.append(proc.pid)
                except psutil.NoSuchProcess:
                    pass
            lock_free=True
            if status_file.exists():
                try:
                    with status_file.open("r") as lock:
                        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                        fcntl.flock(lock,fcntl.LOCK_UN)
                except BlockingIOError:
                    lock_free=False
            if not active and lock_free and not H.ch_up():
                write("lifecycle.csv",dict(event="owned_stop",seconds=round(time.monotonic()-stop_started,4),
                      owned_processes=len(descendants)))
                return
            require(time.monotonic()<deadline,"owned server did not release its process/data lock")
            time.sleep(0.25)

    def restart():
        owned_stop()
        start_started=time.monotonic()
        H.start()
        write("lifecycle.csv",dict(event="owned_start",seconds=round(time.monotonic()-start_started,4),owned_processes=""))

    def reset_hwm(rs):
        # Unlike common10.reset_hwm(), a reset failure is fatal and is not swallowed.
        processes = [rs.p] + rs.p.children(recursive=True)
        for p in processes:
            Path(f"/proc/{p.pid}/clear_refs").write_text("5")
        require(rs.hwm() > 0, "kernel VmHWM unavailable")

    def cold(c, cell, trial):
        import subprocess
        r = subprocess.run(["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"],
                           capture_output=True)
        require(r.returncode == 0, "OS cache drop failed")
        required = ("MARK", "UNCOMPRESSED", "PRIMARY INDEX")
        optional = ("INDEX MARK", "INDEX UNCOMPRESSED", "PAGE", "QUERY CONDITION")
        successes, unsupported = [], []
        for name in required + optional:
            try:
                c.command(f"system drop {name} cache")
                successes.append(name)
            except Exception:
                if name in required:
                    raise CheckFailure("required ClickHouse cache drop failed: " + name) from None
                unsupported.append(name)
        write("cache_control.csv", dict(**cell, trial=trial, os_dropped=1,
                                        ch_dropped="|".join(successes), optional_unsupported="|".join(unsupported)))

    def qlog(c, prefix):
        c.command("system flush logs")
        rows = c.query("select memory_usage, read_bytes, read_rows from system.query_log "
                       "where type='QueryFinish' and startsWith(log_comment, {p:String})",
                       parameters={"p": prefix}).result_rows
        require(bool(rows), "timed SQL query log is empty")
        return dict(sql_queries=len(rows), query_mem_max_B=max(r[0] for r in rows),
                    read_bytes_p50=int(statistics.median(r[1] for r in rows)))

    def terminated(signum, frame):
        raise CheckFailure("terminated by runtime controller")
    signal.signal(signal.SIGTERM, terminated)
    try:
        H.start()
        H.env_json(str(out / "env.json"))
        for tag in tags:
            W = H.Win(tag, orders=("real",))
            ws = W.ws
            params = json.loads((Path(ws.d) / "params.json").read_text())
            probes = [tuple(x) for x in params["q1_probes"][:args.probes]]
            require(bool(probes), "empty Q1 probes")
            index = {(s,t):i for i,(s,t) in enumerate(zip(ws.api.column("sid").to_pylist(), ws.req_turn.tolist()))}
            truth = {p:ws.api.column("body")[index[p]].as_py().encode("utf-8") for p in probes}
            mt = pq.read_table(Path(ws.d) / "messages.parquet", columns=["sid", "content"])
            pats = json.loads((pattern_dir / f"patterns_{tag}.json").read_text())
            require(all(k in pats for k in ("rare","medium","common")), "missing Q2 pattern class")
            q2_truth = {k:set(pc.unique(pc.filter(mt.column("sid"), pc.match_substring(mt.column("content"), pats[k]["pattern"]))).to_pylist()) for k in ("rare","medium","common")}
            for view in views:
                for scope in scopes:
                    budget()
                    cell = dict(tag=tag, view=view, scope=scope)
                    quiet("before_build")
                    if args.q2_profile == PORTABLE_MERGE_PROFILE:
                        c=H.chc();write("actual_server_settings.csv",dict(**cell,phase="before_build",**server_settings(c)));c.close()
                    cfg = dict(name=scope, **CONFIGS[scope])
                    built = H.run_cell(LY, W, "real", view, "sess", cfg,
                                       str(out / "build_cells.csv"), {}, DBN=H.DB, keep=True)[-1]
                    require(built["failed_all"] == 0, "merge failure in practical table build")
                    write("tables.csv", dict(**cell, bytes=built["bytes"], parts=built["parts"],
                                             merge_tracker_peak_B=built["merge_peak_all_B"], verified_complete=0))
                    restart()
                    quiet("before_serial")
                    c = H.chc()
                    names = ["arr_api"] if view == "req" else ["arr_msg", "arr_req"]
                    for table in names:
                        ddl=c.command(f"show create table {H.DB}.{table}")
                        write("ddl.csv", dict(**cell,table=table,ddl=ddl))
                    actual_settings=server_settings(c)
                    write("actual_server_settings.csv",dict(**cell,phase="serial",**actual_settings))
                    unique = uuid.uuid4().hex
                    q1 = lambda p,lc: q1_body(c, H.DB, view, p, lc, body_of)
                    require(all(q1(p, unique+"verify") == truth[p] for p in probes), "Q1 oracle failed")

                    def measure(name, mode, jobs):
                        budget()
                        prefix = unique + "_" + name + "_" + mode + "_"
                        for fn, expected in jobs:
                            require(fn(prefix+"verify") == expected, "query oracle failed")
                            if mode == "warm":
                                fn(prefix+"warmup")
                        values = []
                        for i,(fn,expected) in enumerate(jobs):
                            for rep in range(args.reps):
                                budget()
                                trial=f"{name}_{mode}_{i}_{rep}"
                                if mode == "cold":
                                    cold(c, cell, trial)
                                tick=time.perf_counter()
                                got=fn(prefix+f"timed_{i}_{rep}")
                                elapsed=(time.perf_counter()-tick)*1000
                                require(got == expected, "timed query oracle failed")
                                values.append(elapsed)
                                write("observations.csv", dict(**cell,query=name,mode=mode,probe_index=i,
                                      repetition=rep,wall_ms=round(elapsed,4),verified=1))
                        metrics=qlog(c,prefix+"timed_")
                        if args.q2_profile in PORTABLE_Q2_PROFILES and name.startswith("q2_"):
                            proof=c.query("select count(), countIf(Settings['max_block_size']='32' AND "
                                "Settings['preferred_block_size_bytes']='1048576' AND Settings['max_threads']='1') "
                                "from system.query_log where type='QueryFinish' and startsWith(log_comment,{p:String})",
                                parameters={"p":prefix}).result_rows[0]
                            expected_calls=args.reps+(2 if mode=="warm" else 1)
                            require(tuple(map(int,proof))==(expected_calls,expected_calls),
                                    "portable Q2 query-log controls incomplete")
                            write("q2_settings_control.csv",dict(**cell,query=name,mode=mode,
                                q2_profile=args.q2_profile,expected_sql_calls=expected_calls,
                                actual_sql_calls=int(proof[0]),matching_settings_calls=int(proof[1]),
                                **PORTABLE_Q2_SETTINGS,verified=1))
                        write("queries.csv", dict(**cell,query=name,mode=mode,n=len(values),verified=1,
                              p50_ms=percentile(values,50),p95_ms=percentile(values,95),**metrics))

                    measure("q1","warm",[(lambda lc,p=p:q1(p,lc),truth[p]) for p in probes])
                    measure("q1","cold",[(lambda lc,p=p:q1(p,lc),truth[p]) for p in probes[:args.cold_probes]])
                    if args.q2_profile in PORTABLE_Q2_PROFILES:
                        actual=c.query("select getSetting('max_block_size'),getSetting('preferred_block_size_bytes'),getSetting('max_threads')",
                                       settings=PORTABLE_Q2_SETTINGS).result_rows[0]
                        require(tuple(map(int,actual))==(32,1048576,1),"portable Q2 settings not applied")
                        write("actual_q2_settings.csv",dict(**cell,q2_profile=args.q2_profile,
                              max_block_size=int(actual[0]),preferred_block_size_bytes=int(actual[1]),
                              max_threads=int(actual[2]),verified=1))
                    for klass in ("rare","medium","common"):
                        pattern=pats[klass]["pattern"]
                        def q2(lc,p=pattern):
                            if view == "req":
                                query=f"select distinct sid from {H.DB}.arr_api where position(body, {{p:String}})>0 and arrayExists(x -> position(JSONExtractString(x,'content'), {{p:String}})>0, JSONExtractArrayRaw(body))"
                            else:
                                query=f"select distinct sid from {H.DB}.arr_msg where position(content, {{p:String}})>0"
                            portable=PORTABLE_Q2_SETTINGS if args.q2_profile in PORTABLE_Q2_PROFILES else {}
                            return {r[0] for r in c.query(query,parameters={"p":p},settings={"log_comment":lc,"use_query_condition_cache":0,"max_execution_time":300,**portable}).result_rows}
                        for mode in ("warm","cold"):
                            measure("q2_"+klass,mode,[(q2,q2_truth[klass])])
                    c.close()
                    for nthreads in threads:
                        for episode in range(args.episodes):
                            budget()
                            restart()
                            quiet(f"before_concurrent_{nthreads}_{episode}")
                            c=H.chc()
                            write("actual_server_settings.csv",dict(**cell,phase=f"concurrent_{nthreads}_{episode}",
                                  **server_settings(c)))
                            prefix=uuid.uuid4().hex+"_concurrent_"
                            # All measured probes have the exact oracle checked after restart.
                            require(all(q1_body(c,H.DB,view,p,prefix+"warmup",body_of)==truth[p] for p in probes),"concurrent warm-up oracle failed")
                            rs=H.RssSampler()
                            rs.start()
                            time.sleep(0.5)
                            reset_hwm(rs)
                            rs.rss=rs.cur()
                            rs.trk=0
                            idle=rs.cur()
                            deadline=[0.0]
                            begin=[0.0]
                            def release():
                                begin[0]=time.monotonic()
                                deadline[0]=begin[0]+args.episode_seconds
                            barrier=threading.Barrier(nthreads+1,action=release)
                            def worker(k):
                                cl=H.chc()
                                rnd=random.Random(episode*100000+k)
                                vals=[]
                                try:
                                    barrier.wait(timeout=60)
                                    while time.monotonic()<deadline[0]:
                                        p=rnd.choice(probes)
                                        tick=time.perf_counter()
                                        got=q1_body(cl,H.DB,view,p,prefix+"timed",body_of)
                                        elapsed=(time.perf_counter()-tick)*1000
                                        require(got==truth[p],"concurrent Q1 oracle failed")
                                        vals.append(elapsed)
                                    return vals
                                finally:
                                    cl.close()
                            try:
                                with concurrent.futures.ThreadPoolExecutor(max_workers=nthreads) as pool:
                                    jobs=[pool.submit(worker,k) for k in range(nthreads)]
                                    barrier.wait(timeout=60)
                                    values=[v for future in jobs for v in future.result()]
                                    elapsed=time.monotonic()-begin[0]
                                sampled_peak=rs.rss
                                kernel_peak=rs.hwm()
                                metrics=qlog(c,prefix+"timed")
                                require(bool(values),"empty concurrent episode")
                                write("concurrent.csv",dict(**cell,threads=nthreads,episode=episode,
                                      duration_s=round(elapsed,4),ops=len(values),ops_per_s=round(len(values)/elapsed,4),
                                      p50_ms=percentile(values,50),p95_ms=percentile(values,95),verified=1,errors=0,
                                      idle_rss_B=idle,sampled_peak_rss_B=sampled_peak,kernel_hwm_B=kernel_peak,
                                      hwm_reset_verified=1,server_pid=rs.p.pid,**metrics))
                                raw_path=out/"concurrent_observations.csv"
                                new=not raw_path.exists()
                                with raw_path.open("a",newline="") as raw_f:
                                    fields=["tag","view","scope","threads","episode","observation","wall_ms"]
                                    writer=csv.DictWriter(raw_f,fieldnames=fields)
                                    if new:
                                        writer.writeheader()
                                    writer.writerows(dict(**cell,threads=nthreads,episode=episode,observation=i,wall_ms=round(v,4)) for i,v in enumerate(values))
                            finally:
                                rs.close()
                                rs.join(timeout=2)
                                rs.c.close()
                                c.close()
                    c=H.chc()
                    for name in (["arr_api"] if view=="req" else ["arr_msg","arr_req"]):
                        c.command(f"drop table {H.DB}.{name} sync")
                    c.close()
                    write("completed.csv",dict(**cell,verified=1,query_rows=8,concurrent_episodes=len(threads)*args.episodes))
                    print(json.dumps(dict(completed=cell)),flush=True)
        (out/"SUCCESS.json").write_text(json.dumps(dict(completed_cells=len(tags)*len(views)*len(scopes),
                                                   elapsed_s=round(time.monotonic()-started,1))))
    finally:
        owned_stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Driver exceptions can contain SQL parameters or bodies: never print them.
        safe=str(exc) if isinstance(exc,CheckFailure) else type(exc).__name__
        print("PRACTICAL FAILED: "+safe,file=sys.stderr,flush=True)
        # Locations only: traceback source lines and driver messages may reveal content.
        for frame in traceback.extract_tb(exc.__traceback__):
            print(f"PRACTICAL FRAME: {Path(frame.filename).name}:{frame.lineno} {frame.name}",file=sys.stderr,flush=True)
        sys.exit(1)
