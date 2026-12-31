"""Bounded, serial partition-memory interventions; aggregate outputs only.

Private canonical bodies are spooled once to disk, never retained as a 30 GB
Python/Arrow table. No previous harness or result is modified. SUCCESS means
all five treatments produced valid recorded outcomes, not five numeric passes.
"""
from __future__ import annotations
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

HERE=Path(__file__).resolve().parent
CODE=HERE.parent
ROOT=Path(os.environ.get('EAB_ROOT',str(CODE.parent))).resolve()
GIB=1<<30
MIB=1<<20
QUERY_MEMORY=24_000_000_000  # Match the rev10 server's 24 GB per-query limit.
DB='eab13b'
CELLS=(
    dict(cell='B0',partition=False,scope='all128',pool=16,cap=False),
    dict(cell='B1',partition=True,scope='all128',pool=16,cap=False),
    dict(cell='B2',partition=True,scope='all128',pool=1,cap=True),
    dict(cell='B3',partition=True,scope='body128',pool=16,cap=False),
    dict(cell='B4',partition=True,scope='all16',pool=16,cap=False),
)
COLS=['sid','turn','tenant','ts','tokens','body']


class Invalid(RuntimeError):pass
class CellDeadline(RuntimeError):pass


def require(ok,label):
    if not ok:raise Invalid(label)


def now():return datetime.now(timezone.utc).isoformat()


def save(path,value):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(path.suffix+'.tmp')
    tmp.write_text(json.dumps(value,indent=2,sort_keys=True)+'\n')
    os.replace(tmp,path)


def append(path,row):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    new=not path.exists()
    with path.open('a',newline='') as f:
        w=csv.DictWriter(f,list(row))
        if new:w.writeheader()
        w.writerow(row);f.flush()


def file_sha(path):
    h=hashlib.sha256()
    with open(path,'rb') as f:
        for b in iter(lambda:f.read(8*MIB),b''):h.update(b)
    return h.hexdigest()


def varint(n):
    out=bytearray()
    while n>=128:out.append((n&127)|128);n>>=7
    out.append(n)
    return bytes(out)


def canonical_record(sid,turn,ts,tokens,body_digest):
    s=sid.encode('utf-8')
    return varint(len(s))+s+struct.pack('<idq',int(turn),float(ts),int(tokens))+body_digest


def canonical_sha(rows):
    h=hashlib.sha256()
    for r in sorted(rows,key=lambda x:(x['sid'].encode('utf-8'),x['turn'])):
        h.update(canonical_record(r['sid'],r['turn'],r['ts'],r['tokens'],r['body_sha256']))
    return h.hexdigest()


def exception_code(exc):
    # Exception strings may contain SQL/data: inspect only, never persist them.
    value=getattr(exc,'code',None)
    if isinstance(value,int):return value
    m=re.search(r'\bCode:\s*(\d+)\b',str(exc))
    return int(m.group(1)) if m else None


def classify(exc):
    if isinstance(exc,CellDeadline):return 'timeout'
    if exception_code(exc)==241:return 'oom'
    if exception_code(exc)==159 or type(exc).__name__ in ('TimeoutError','ReadTimeout','ReadTimeoutError'):
        return 'timeout'
    return 'invalid'


def interval_peak(intervals):
    events=[]
    for start,end in intervals:
        if end>start:events.extend([(start,1),(end,-1)])
    n=peak=0
    for _,d in sorted(events,key=lambda x:(x[0],x[1])):
        n+=d;peak=max(peak,n)
    return peak


def validate_instrumentation(outcome,spec):
    """Keep configuration failures, but never certify incomplete measurements.

    In particular, an OOM exception is evidence of a failure, not permission to
    overlook sampling/log loss. Its code and phase remain in OUTCOME.json.
    """
    reasons=[]
    if outcome.get('samples',0)<=0:reasons.append('no_instrumentation_samples')
    if outcome.get('sample_errors',0):reasons.append('sampling_errors')
    if not outcome.get('aggregate_logs_collected',False):reasons.append('aggregate_logs_not_collected')
    if outcome.get('log_collection_error_type'):reasons.append('aggregate_log_collection_failed')
    if spec['cap'] and not outcome.get('cap_evidence_complete',False):reasons.append('one_merge_cap_evidence_incomplete')
    elif spec['cap'] and not outcome.get('cap_verified',False):reasons.append('one_merge_cap_exceeded')
    outcome['instrumentation_complete']=not reasons
    if reasons:
        outcome['valid']=False
        outcome['instrumentation_error_reasons']=reasons
        if outcome['outcome']=='passed':
            outcome.update(outcome='invalid',invalid_reason='required_instrumentation_incomplete')
    return outcome


def config_xml(spec):
    cap=''
    if spec['cap']:
        cap='''<background_merges_mutations_concurrency_ratio>1</background_merges_mutations_concurrency_ratio>
        <merge_tree><number_of_free_entries_in_pool_to_execute_mutation>0</number_of_free_entries_in_pool_to_execute_mutation>
        <number_of_free_entries_in_pool_to_lower_max_size_of_merge>0</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
        <number_of_free_entries_in_pool_to_execute_optimize_entire_partition>0</number_of_free_entries_in_pool_to_execute_optimize_entire_partition></merge_tree>'''
    return f'''<clickhouse><timezone>UTC</timezone>
    <max_server_memory_usage>{40*GIB}</max_server_memory_usage><background_pool_size>{spec['pool']}</background_pool_size>{cap}
    <part_log><database>system</database><table>part_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></part_log>
    <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></query_log>
    <send_crash_reports><enabled>false</enabled></send_crash_reports>
    <profiles><default/></profiles><quotas><default/></quotas><users><default><profile>default</profile><quota>default</quota>
    <password></password><networks><ip>127.0.0.1</ip></networks><access_management>1</access_management></default></users></clickhouse>'''


def ddl(spec):
    codec='ZSTD(3, 24)' if spec['scope']=='all16' else 'ZSTD(3, 27)'
    body=spec['scope']=='body128'
    fields=[]
    for name,typ in zip(COLS,['String','Int32','Nullable(String)','Float64','Int64','String']):
        z=codec if not body or name=='body' else 'ZSTD(3)'
        extra=' SETTINGS (min_compress_block_size=134217728,max_compress_block_size=134217728)' if body and name=='body' else ''
        fields.append(f'{name} {typ} CODEC({z}){extra}')
    settings='old_parts_lifetime=1,cleanup_delay_period=1,cleanup_delay_period_random_add=0,max_cleanup_delay_period=1,parts_to_delay_insert=1000000,parts_to_throw_insert=1000000'
    if not body:
        b=16*MIB if spec['scope']=='all16' else 128*MIB
        settings+=f',min_compress_block_size={b},max_compress_block_size={b}'
    part='PARTITION BY toDate(toDateTime(ts))' if spec['partition'] else ''
    return f'CREATE TABLE {DB}.arr_api ({",".join(fields)}) ENGINE=MergeTree {part} ORDER BY(sid,turn) SETTINGS {settings}'


def staged():
    folder=ROOT/'processed/eab/exgentic/v2all'
    for n in ('api','calls'):
        require((folder/(n+'.parquet')).is_file(),'missing_staged_v2all_'+n)
    return folder


def prepare_input(private):
    import pyarrow as pa
    import pyarrow.parquet as pq
    folder=staged()
    private.mkdir(parents=True,exist_ok=False)
    calls=pq.read_table(folder/'calls.parquet',columns=['ts']).column('ts').to_pylist()
    rows=[];offset=0;source_hash=hashlib.sha256()
    with (private/'bodies.bin').open('wb') as f:
        for batch in pq.ParquetFile(folder/'api.parquet').iter_batches(batch_size=64,columns=COLS):
            for row in batch.to_pylist():
                raw=row.pop('body').encode('utf-8')
                i=len(rows)
                require(i<len(calls) and math.isfinite(calls[i]),'invalid_call_time')
                require(math.isfinite(row['ts']),'invalid_api_time')
                row.update(rid=i,arrival_ts=float(calls[i]),body_offset=offset,body_len=len(raw),body_sha256=hashlib.sha256(raw).digest())
                f.write(raw);source_hash.update(raw);offset+=len(raw);rows.append(row)
    require(len(rows)==len(calls),'api_calls_row_mismatch')
    require(len({(r['sid'],r['turn']) for r in rows})==len(rows),'duplicate_request_identity')
    order=sorted(range(len(rows)),key=lambda i:(rows[i]['arrival_ts'],i))
    last={}
    for i in order:
        r=rows[i];require(r['turn']>last.get(r['sid'],-1),'arrival_turn_order_mismatch');last[r['sid']]=r['turn']
    pq.write_table(pa.Table.from_pylist(rows),private/'catalog.parquet')
    fp=dict(status='prepared',requests=len(rows),sessions=len(last),logical_body_bytes=offset,
            tokens=sum(r['tokens'] for r in rows),canonical_payload_sha256=canonical_sha(rows),
            canonical_rule='SHA256 of RowBinary(sid String,turn Int32,ts Float64,tokens Int64,SHA256(body) FixedString32), sorted by sid,turn',
            source_bodies_sha256=source_hash.hexdigest(),arrival_permutation_sha256=hashlib.sha256(b''.join(struct.pack('<Q',i) for i in order)).hexdigest(),
            api_calls_timestamp_equal=sum(r['ts']==r['arrival_ts'] for r in rows),
            utc_days=len({math.floor(r['ts']/86400) for r in rows}),
            real_order_batch_count=sum(1 for _ in batches([rows[i] for i in order])),
            api_file_sha256=file_sha(folder/'api.parquet'),calls_file_sha256=file_sha(folder/'calls.parquet'),
            preparation='stream API parquet to private disk spool; bounded body batches; metadata-only catalog',created_utc=now())
    require(fp['requests']==206915 and fp['sessions']==9078,'unexpected_v2all_counts')
    require(fp['logical_body_bytes']==29996366328 and fp['real_order_batch_count']==7422,'unexpected_v2all_bytes_or_batches')
    save(private/'INPUT.json',fp)
    return fp


def load_catalog(private):
    import pyarrow.parquet as pq
    rows=pq.read_table(private/'catalog.parquet').to_pylist()
    rows.sort(key=lambda r:(r['arrival_ts'],r['rid']))
    return rows


def prepare_synthetic(private):
    """Tiny explicitly synthetic fixture; no production rows are read."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    private.mkdir(parents=True,exist_ok=False)
    rows=[];offset=0
    with (private/'bodies.bin').open('wb') as f:
        for i in range(32):
            raw=(f'synthetic-request-{i}:'+'x'*1024).encode()
            ts=1735689600.0+(i%2)*86400+i
            row=dict(sid=f'synthetic-{i:03d}',turn=0,tenant=None,ts=ts,tokens=i+1,rid=i,arrival_ts=ts,body_offset=offset,body_len=len(raw),body_sha256=hashlib.sha256(raw).digest())
            f.write(raw);offset+=len(raw);rows.append(row)
    pq.write_table(pa.Table.from_pylist(rows),private/'catalog.parquet')
    fp=dict(status='synthetic_fixture',requests=len(rows),sessions=len(rows),logical_body_bytes=offset,tokens=sum(r['tokens'] for r in rows),canonical_payload_sha256=canonical_sha(rows),synthetic=True)
    save(private/'INPUT.json',fp)
    return fp


def batches(rows):
    a=0;size=0
    for i,r in enumerate(rows):
        if i>a and (i-a>=1000 or size+r['body_len']>4*MIB):
            yield rows[a:i];a=i;size=0
        size+=r['body_len']
    if a<len(rows):yield rows[a:]


def port_free(port):
    with socket.socket() as s:
        # Mirror the server's reusable bind: recently closed HTTP connections
        # can leave TIME_WAIT sockets even after every listener has exited.
        # REUSEADDR does not permit stealing an active TCP listener (we never
        # enable REUSEPORT).
        s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        try:s.bind(('127.0.0.1',port));return True
        except OSError:return False


def stop_owned(data,http,timeout=110):
    import fcntl
    import psutil
    owned={}
    for p in psutil.process_iter(['pid','cmdline']):
        try:
            cmd=p.info['cmdline'] or []
            if f'--path={data}/' in cmd and f'--http_port={http}' in cmd:
                owned[p.pid]=p
        except (psutil.NoSuchProcess,psutil.AccessDenied):pass
    for p in list(owned.values()):
        try:owned.update({q.pid:q for q in p.children(recursive=True)})
        except psutil.NoSuchProcess:pass
    for p in owned.values():
        try:p.terminate()
        except psutil.NoSuchProcess:pass
    _,alive=psutil.wait_procs(list(owned.values()),timeout=timeout)
    for p in alive:
        try:p.kill()
        except psutil.NoSuchProcess:pass
    if alive:psutil.wait_procs(alive,timeout=10)
    for p in owned.values():
        try:require(not p.is_running() or p.status()==psutil.STATUS_ZOMBIE,'owned_server_process_still_running')
        except psutil.NoSuchProcess:pass
    status=Path(data)/'status'
    if status.exists():
        with status.open('r') as f:
            try:
                fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
                fcntl.flock(f,fcntl.LOCK_UN)
            except BlockingIOError:raise Invalid('owned_server_data_lock_held') from None
    require(port_free(http),'owned_server_port_not_released')


def client(http,timeout=600):
    import clickhouse_connect
    return clickhouse_connect.get_client(host='127.0.0.1',port=http,username='default',
        send_receive_timeout=timeout,connect_timeout=10,compress=False,
        settings={'max_memory_usage':QUERY_MEMORY,'max_execution_time':timeout,'log_queries':1})


def process_memory(pid):
    import psutil
    try:
        p=psutil.Process(pid);processes=[p]+p.children(recursive=True)
    except psutil.NoSuchProcess:return 0,0
    rss=hwm=0
    for q in processes:
        try:
            rss+=q.memory_info().rss
            for line in Path(f'/proc/{q.pid}/status').read_text().splitlines():
                if line.startswith('VmHWM:'):hwm+=int(line.split()[1])*1024
        except (psutil.NoSuchProcess,FileNotFoundError,PermissionError):pass
    return rss,hwm


def state(c):
    r=c.query(f"SELECT sum(bytes_on_disk),count(),uniqExact(partition),sum(rows) FROM system.parts WHERE active AND database='{DB}' AND table='arr_api'").result_rows[0]
    return dict(active_bytes=int(r[0] or 0),active_parts=int(r[1]),partitions=int(r[2]),rows=int(r[3] or 0))


def hash_query(c):
    h=hashlib.sha256();n=0
    q=f'SELECT sid,turn,ts,tokens,SHA256(body) FROM {DB}.arr_api ORDER BY sid,turn'
    with c.raw_stream(q,fmt='RowBinary',settings={'max_execution_time':600,'max_memory_usage':QUERY_MEMORY,'max_bytes_before_external_sort':GIB}) as stream:
        chunks=iter(lambda:stream.read(4*MIB),b'') if hasattr(stream,'read') else iter(stream)
        for b in chunks:h.update(b);n+=len(b)
    return h.hexdigest(),n


def log_summaries(c,out,opt_epoch=None):
    c.command('SYSTEM FLUSH LOGS')
    q=f"SELECT toUnixTimestamp64Micro(event_time_microseconds)/1000000.0,duration_ms,error,peak_memory_usage,size_in_bytes,bytes_uncompressed,read_bytes,rows FROM system.part_log WHERE database='{DB}' AND table='arr_api' AND event_type='MergeParts' ORDER BY event_time_microseconds"
    result=c.query(q).result_rows
    intervals=[];written=0;failed=0;peak=0
    for end,duration,error,memory,size,uncompressed,read,rows in result:
        begin=float(end)-float(duration)/1000
        intervals.append((begin,float(end)))
        live=opt_epoch is None or float(end)<opt_epoch
        append(out/'merges.csv',dict(start_epoch_s=begin,end_epoch_s=float(end),duration_ms=int(duration),error=int(error),peak_memory_usage_B=int(memory),written_B=int(size),uncompressed_B=int(uncompressed),read_B=int(read),rows=int(rows),live=int(live)))
        if error:failed+=1
        elif live:written+=int(size)
        peak=max(peak,int(memory))
    inserts=c.query("SELECT toString(type),exception_code,memory_usage,written_rows,written_bytes,query_duration_ms FROM system.query_log WHERE query_kind='Insert' AND type IN ('QueryFinish','ExceptionWhileProcessing','ExceptionBeforeStart') ORDER BY event_time_microseconds").result_rows
    for typ,code,mem,r,b,duration in inserts:
        append(out/'insert_queries.csv',dict(type=typ,exception_code=int(code),memory_usage_B=int(mem),written_rows=int(r),written_bytes=int(b),duration_ms=int(duration)))
    return dict(merge_events=len(result),failed_merges=failed,peak_merge_tracker_B=peak,live_merge_written_B=written,
                partlog_peak_overlap=interval_peak(intervals),insert_query_events=len(inserts),
                insert_query_peak_memory_B=max([int(r[2]) for r in inserts],default=0),
                insert_query_oom_events=sum(int(r[1])==241 for r in inserts),rewrite_excludes_failed_attempts=True)


def run_worker(a,spec):
    import pyarrow as pa
    folder=a.out/spec['cell'];folder.mkdir(parents=True,exist_ok=False)
    private=a.private/spec['cell'];private.mkdir(parents=True,exist_ok=False)
    data=private/'ch_data';data.mkdir()
    cfg=private/'config.xml';cfg.write_text(config_xml(spec))
    outcome=dict(cell=spec['cell'],treatment=spec,outcome='invalid',valid=False,started_utc=now(),oracle_verified=False)
    stop=threading.Event();shared=dict(phase='startup',inserted_B=0,samples=0,sample_errors=0,peak_running_merges=0,peak_rss_B=0,peak_hwm_B=0)
    lock=threading.Lock();th=None;c=None;pr=None;started=time.monotonic();opt_epoch=None
    save(folder/'CHECKPOINT.json',outcome)
    def deadline(*_):raise CellDeadline('cell_deadline')
    signal.signal(signal.SIGTERM,deadline);signal.signal(signal.SIGALRM,deadline)
    signal.setitimer(signal.ITIMER_REAL,a.cell_seconds)
    try:
        require(port_free(a.http_port) and port_free(a.tcp_port),'port_in_use')
        with (private/'server_stdout.log').open('wb') as f:
            pr=subprocess.Popen(['clickhouse','server',f'--config-file={cfg}','--',f'--path={data}/',f'--http_port={a.http_port}',f'--tcp_port={a.tcp_port}',
                '--mysql_port=','--postgresql_port=','--listen_host=127.0.0.1',f'--logger.log={private}/ch.log',f'--logger.errorlog={private}/ch.err.log','--logger.level=warning','--logger.console=0'],stdout=f,stderr=f,start_new_session=True)
        for _ in range(240):
            try:c=client(a.http_port,30);c.command('SELECT 1');break
            except Exception:time.sleep(.5)
        require(c is not None,'server_start_failed')
        actual={n:str(c.command(f"SELECT value FROM system.server_settings WHERE name='{n}'")) for n in ('max_server_memory_usage','background_pool_size','background_merges_mutations_concurrency_ratio')}
        require(int(actual['max_server_memory_usage'])==40*GIB,'server_memory_mismatch')
        require(int(actual['background_pool_size'])==spec['pool'],'pool_mismatch')
        thresholds={}
        for n in ('number_of_free_entries_in_pool_to_execute_mutation','number_of_free_entries_in_pool_to_lower_max_size_of_merge','number_of_free_entries_in_pool_to_execute_optimize_entire_partition'):
            thresholds[n]=str(c.command(f"SELECT value FROM system.merge_tree_settings WHERE name='{n}'"))
        if spec['cap']:
            require(float(actual['background_merges_mutations_concurrency_ratio'])==1,'cap_ratio_mismatch')
            require(all(int(v)==0 for v in thresholds.values()),'cap_threshold_mismatch')
        actual.update(free_entry_thresholds=thresholds,version=str(c.command('SELECT version()')),max_query_memory_B=QUERY_MEMORY,
            affinity_cpus=sorted(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None)
        save(folder/'ACTUAL_SETTINGS.json',actual)
        c.close();c=client(a.http_port,600)
        c.command(f'CREATE DATABASE {DB}');c.command(ddl(spec))
        disk=c.command('SELECT path FROM system.disks LIMIT 1')
        require(str(data) in str(disk),'server_ownership_mismatch')
        save(folder/'TREATMENT.json',dict(**spec,ddl=ddl(spec),mibps=20,query_memory_limit_B=QUERY_MEMORY,utc_partition=True))
        def sample():
            cc=None
            try:
                cc=client(a.http_port,10)
                while not stop.is_set():
                    row=dict(t_s=round(time.monotonic()-started,3),epoch_s=time.time(),phase=shared['phase'],inserted_B=shared['inserted_B'])
                    try:
                        row.update(state(cc))
                        merges=cc.query(f"SELECT count(),sum(memory_usage) FROM system.merges WHERE database='{DB}'").result_rows[0]
                        inserts=cc.query("SELECT count(),sum(memory_usage),max(memory_usage) FROM system.processes WHERE query_kind='Insert'").result_rows[0]
                        rss,hwm=process_memory(pr.pid)
                        row.update(running_merges=int(merges[0]),running_merge_memory_B=int(merges[1] or 0),insert_queries=int(inserts[0]),insert_memory_B=int(inserts[1] or 0),insert_max_memory_B=int(inserts[2] or 0),rss_B=rss,hwm_B=hwm,
                            server_tracking_B=int(cc.command("SELECT value FROM system.metrics WHERE metric='MemoryTracking'")))
                        elapsed=max(.001,time.monotonic()-shared.get('ingest_start',started))
                        due=elapsed*20*MIB
                        row.update(pace_due_B=int(due),replay_backlog_B=max(0,int(due)-shared['inserted_B']) if shared['phase']=='ingest' else 0)
                        with lock:
                            shared['samples']+=1;shared['peak_running_merges']=max(shared['peak_running_merges'],row['running_merges'])
                            shared['peak_rss_B']=max(shared['peak_rss_B'],rss);shared['peak_hwm_B']=max(shared['peak_hwm_B'],hwm)
                        append(folder/'series.csv',row)
                    except Exception as exc:
                        with lock:shared['sample_errors']+=1
                        append(folder/'sample_errors.csv',dict(t_s=round(time.monotonic()-started,3),phase=shared['phase'],exception_type=type(exc).__name__,exception_code=exception_code(exc)))
                    stop.wait(1)
            except Exception:
                with lock:shared['sample_errors']+=1
            finally:
                if cc:cc.close()
        th=threading.Thread(target=sample,daemon=True);th.start()
        rows=load_catalog(a.private)
        fp=json.loads((a.private/'INPUT.json').read_text())
        shared.update(phase='ingest',ingest_start=time.monotonic())
        fd=os.open(a.private/'bodies.bin',os.O_RDONLY);nb=0
        try:
            parts=([r] for r in rows) if a.synthetic_preflight else batches(rows)
            for part in parts:
                records=[]
                for r in part:
                    raw=os.pread(fd,r['body_len'],r['body_offset'])
                    require(len(raw)==r['body_len'],'spool_short_read')
                    records.append({k:(raw.decode('utf-8') if k=='body' else r[k]) for k in COLS})
                table=pa.Table.from_pylist(records,schema=pa.schema([('sid',pa.string()),('turn',pa.int32()),('tenant',pa.string()),('ts',pa.float64()),('tokens',pa.int64()),('body',pa.string())]))
                c.insert_arrow(f'{DB}.arr_api',table,settings={'max_memory_usage':QUERY_MEMORY})
                shared['inserted_B']+=sum(r['body_len'] for r in part);nb+=1
                due=shared['ingest_start']+shared['inserted_B']/(20*MIB)
                if due>time.monotonic():time.sleep(due-time.monotonic())
        finally:os.close(fd)
        outcome.update(ingest_s=time.monotonic()-shared['ingest_start'],inserted_B=shared['inserted_B'],insert_batches=nb)
        shared['phase']='settle';last=None;stable=0;settle_start=time.monotonic()
        while time.monotonic()-settle_start<600:
            s=state(c);nm=int(c.command(f"SELECT count() FROM system.merges WHERE database='{DB}'"))
            key=(s['active_bytes'],s['active_parts'])
            stable=stable+1 if nm==0 and key==last else 0;last=key
            if stable>=3:break
            time.sleep(2)
        outcome.update(settle_s=time.monotonic()-settle_start,settle_timeout=stable<3,settled=state(c))
        shared['phase']='final';opt_epoch=time.time();t=time.monotonic()
        c.command(f'OPTIMIZE TABLE {DB}.arr_api FINAL',settings={'alter_sync':2,'optimize_throw_if_noop':0,'max_execution_time':600})
        outcome.update(optimize_s=time.monotonic()-t,final=state(c))
        shared['phase']='oracle';count,tokens=c.query(f'SELECT count(),sum(tokens) FROM {DB}.arr_api').result_rows[0]
        digest,encoded=hash_query(c)
        require(int(count)==fp['requests'] and int(tokens)==fp['tokens'],'oracle_count_or_tokens_mismatch')
        require(digest==fp['canonical_payload_sha256'],'oracle_canonical_payload_mismatch')
        outcome.update(outcome='passed',valid=True,oracle_verified=True,requests=int(count),tokens=int(tokens),canonical_payload_sha256=digest,oracle_encoded_bytes=encoded)
    except BaseException as exc:
        outcome.update(outcome=classify(exc),exception_type=type(exc).__name__,exception_code=exception_code(exc),failure_phase=shared['phase'],valid=False)
        # A timed-out/failed configuration is a measured outcome only after setup
        # and instrumentation succeeded. A different exception remains invalid.
        outcome['valid']=outcome['outcome'] in ('oom','timeout') and (folder/'ACTUAL_SETTINGS.json').exists() and shared['samples']>0
        if isinstance(exc,Invalid):outcome['invalid_reason']=str(exc)
    finally:
        signal.setitimer(signal.ITIMER_REAL,0)
        shared['phase']='collect';stop.set()
        if th:th.join(timeout=15)
        if c:
            try:
                outcome.update(log_summaries(c,folder,opt_epoch))
                outcome['aggregate_logs_collected']=True
            except Exception as exc:
                outcome.update(aggregate_logs_collected=False,log_collection_error_type=type(exc).__name__,log_collection_error_code=exception_code(exc))
                # Query-log/part-log availability is mandatory for a numeric pass.
                if outcome['outcome']=='passed':outcome.update(outcome='invalid',valid=False,invalid_reason='aggregate_log_collection_failed')
            try:c.close()
            except Exception:pass
        outcome.update({k:shared[k] for k in ('samples','sample_errors','peak_running_merges','peak_rss_B','peak_hwm_B')})
        if spec['cap']:
            evidence='partlog_peak_overlap' in outcome and outcome.get('merge_events',0)>0
            outcome['cap_verified']=bool(evidence and max(shared['peak_running_merges'],outcome['partlog_peak_overlap'])<=1)
            outcome['cap_evidence_complete']=evidence
        validate_instrumentation(outcome,spec)
        if outcome.get('final',{}).get('active_bytes'):
            outcome['live_compressed_rewrite']=outcome.get('live_merge_written_B',0)/outcome['final']['active_bytes']
        try:stop_owned(data,a.http_port);outcome['owned_server_stopped']=True
        except Exception as exc:outcome.update(owned_server_stopped=False,cleanup_error_type=type(exc).__name__,valid=False)
        outcome.update(ended_utc=now(),elapsed_s=time.monotonic()-started)
        save(folder/'OUTCOME.json',outcome)
    return outcome


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--out',required=True,type=Path);p.add_argument('--run-id',required=True)
    p.add_argument('--http-port',type=int,default=62723);p.add_argument('--tcp-port',type=int,default=63623)
    p.add_argument('--max-seconds',type=int,default=14400);p.add_argument('--cell-seconds',type=int,default=2700)
    p.add_argument('--synthetic-preflight',action='store_true',help='Only stock/cap-one startup, synthetic insert and canonical oracle; no research data')
    p.add_argument('--validate-only',action='store_true');p.add_argument('--worker-cell',choices=[s['cell'] for s in CELLS]);p.add_argument('--private',type=Path)
    a=p.parse_args();a.out=a.out.resolve()
    require(re.fullmatch('[A-Za-z0-9_-]{1,72}',a.run_id),'invalid_run_id')
    require(a.http_port!=a.tcp_port and min(a.http_port,a.tcp_port)>1024,'invalid_ports')
    require(0<a.cell_seconds<=2700 and 0<a.max_seconds<=14400,'invalid_runtime_caps')
    if not a.synthetic_preflight:staged()
    if a.validate_only:
        print(json.dumps(dict(status='validated_inputs',cells=5,stage_seconds=a.max_seconds,cell_seconds=a.cell_seconds,missing=[])))
        return
    if a.worker_cell:
        require(a.private is not None,'missing_private_input')
        result=run_worker(a,next(s for s in CELLS if s['cell']==a.worker_cell))
        print(json.dumps(dict(cell=a.worker_cell,outcome=result['outcome'],valid=result['valid'])),flush=True)
        return
    require(not a.out.exists(),'output_exists')
    a.out.mkdir(parents=True)
    a.private=ROOT/'processed/eab'/('rev13_partition_'+a.run_id)
    require(not a.private.exists(),'private_input_exists')
    start=time.monotonic();save(a.out/'MANIFEST.json',dict(run_id=a.run_id,cells=CELLS,max_seconds=a.max_seconds,cell_seconds=a.cell_seconds,server_memory_B=40*GIB,query_memory_B=QUERY_MEMORY,pace_MiBps=20,started_utc=now(),source_sha256=file_sha(__file__),aggregate_only=True))
    fp=prepare_synthetic(a.private) if a.synthetic_preflight else prepare_input(a.private)
    save(a.out/'INPUT.json',fp)
    outcomes=[]
    specs=(CELLS[0],CELLS[2]) if a.synthetic_preflight else CELLS
    for spec in specs:
        remaining=a.max_seconds-(time.monotonic()-start)-150
        if remaining<30:
            outcomes.append(dict(cell=spec['cell'],outcome='not_run_budget',valid=False));continue
        limit=min(a.cell_seconds,int(remaining))
        cmd=[sys.executable,'-B','-I',str(Path(__file__).resolve()),'--out',str(a.out),'--run-id',a.run_id,'--http-port',str(a.http_port),'--tcp-port',str(a.tcp_port),'--cell-seconds',str(limit),'--private',str(a.private),'--worker-cell',spec['cell']]
        if a.synthetic_preflight:cmd.append('--synthetic-preflight')
        proc=subprocess.Popen(cmd,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True,start_new_session=True)
        try:proc.communicate(timeout=limit+135)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:proc.communicate(timeout=15)
            except subprocess.TimeoutExpired:proc.kill();proc.communicate()
            stop_owned(a.private/spec['cell']/'ch_data',a.http_port)
        path=a.out/spec['cell']/'OUTCOME.json'
        result=json.loads(path.read_text()) if path.exists() else dict(cell=spec['cell'],outcome='invalid',valid=False,invalid_reason='worker_no_outcome')
        outcomes.append(result)
        save(a.out/'PROGRESS.json',dict(completed=len(outcomes),outcomes=[dict(cell=o['cell'],outcome=o['outcome'],valid=o['valid']) for o in outcomes]))
        print(json.dumps(dict(cell=spec['cell'],outcome=result['outcome'],valid=result['valid'])),flush=True)
    complete=len(outcomes)==len(specs) and all(o.get('valid') for o in outcomes)
    result=dict(status='complete_outcomes' if complete else 'incomplete_or_invalid',expected_cells=len(specs),recorded_cells=len(outcomes),all_five_treatments_attempted=len(specs)==5 and all(o['outcome']!='not_run_budget' for o in outcomes),numeric_passed=sum(o['outcome']=='passed' for o in outcomes),expected_oom=sum(o['outcome']=='oom' for o in outcomes),timed_out=sum(o['outcome']=='timeout' for o in outcomes),outcomes=outcomes,all_cells_numeric_passed=all(o['outcome']=='passed' for o in outcomes),elapsed_s=time.monotonic()-start,ended_utc=now())
    save(a.out/'STAGE_RESULT.json',result)
    if a.synthetic_preflight:
        save(a.out/'PREFLIGHT.json',dict(status='passed' if complete and all(o['outcome']=='passed' for o in outcomes) else 'failed',scope='Synthetic stock/cap-one startup, effective settings, inserts and canonical oracle only; not a research run or a workload concurrency-cap certificate.',outcomes=outcomes))
        return
    if complete:save(a.out/'SUCCESS.json',dict(status='complete_valid_recorded_outcomes',all_cells_numeric_passed=result['all_cells_numeric_passed'],numeric_passed=result['numeric_passed'],expected_oom=result['expected_oom'],timed_out=result['timed_out'],meaning='All five interventions have valid recorded outcomes; OOM/timeouts remain failures of the configuration, not numeric passes.'))


if __name__=='__main__':
    try:main()
    except BaseException as exc:
        result=dict(status='driver_failed',exception_type=type(exc).__name__,exception_code=exception_code(exc))
        if isinstance(exc,Invalid):result['invalid_reason']=str(exc)
        print(json.dumps(result),file=sys.stderr,flush=True)
        sys.exit(1)
