"""Post-validate preserved B tables, without loading/rebuilding body rows.

Read one physical partition at a time, with one read thread and small blocks.
Only identity/metadata/body digests cross the client boundary. Original outcomes
are never rewritten; proofs explicitly retain their oracle-failure provenance.
"""
from __future__ import annotations
import argparse
import hashlib
import importlib.util
import json
import logging
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import uuid

_path=Path(__file__).with_name('partition_memory.py')
_spec=importlib.util.spec_from_file_location('partition_memory',_path)
P=importlib.util.module_from_spec(_spec);_spec.loader.exec_module(P)
QUERY_SETTINGS=dict(max_threads=1,max_streams_to_max_threads_ratio=1,
    max_block_size=64,preferred_block_size_bytes=1<<20,max_memory_usage=24_000_000_000,
    max_execution_time=600,use_uncompressed_cache=0,use_query_condition_cache=0)


def read_json(p):return json.loads(Path(p).read_text())


def digest_records(rows):
    records=[];seen=set();total=0
    for sid,turn,ts,tokens,hex_digest in rows:
        identity=(sid,int(turn));P.require(identity not in seen,'duplicate_identity_in_stream')
        seen.add(identity)
        body_digest=bytes.fromhex(hex_digest)
        P.require(len(body_digest)==32,'invalid_body_digest_width')
        records.append(dict(sid=sid,turn=int(turn),ts=float(ts),tokens=int(tokens),body_sha256=body_digest))
        total+=int(tokens)
    return dict(requests=len(records),sessions=len({r['sid'] for r in records}),tokens=total,
        canonical_payload_sha256=P.canonical_sha(records))


def read_partition(c,partition,comment):
    # Never sort or return body values on the server. Hashing reads content;
    # the transferred column is a 64-character SHA hex digest, not raw content.
    query=f'SELECT sid,turn,ts,tokens,hex(SHA256(body)) FROM {P.DB}.arr_api WHERE _partition_id={{partition:String}}'
    settings=dict(QUERY_SETTINGS,log_comment=comment)
    with c.query_row_block_stream(query,parameters={'partition':partition},settings=settings) as stream:
        for block in stream:
            yield from block


def parts_signature(c):
    rows=c.query(f"SELECT name,partition_id,rows,bytes_on_disk,data_uncompressed_bytes FROM system.parts WHERE active AND database='{P.DB}' AND table='arr_api' ORDER BY name").result_rows
    sig=hashlib.sha256(json.dumps(rows,separators=(',',':')).encode()).hexdigest()
    return dict(active_bytes=sum(int(r[3]) for r in rows),active_parts=len(rows),
        partitions=len({r[1] for r in rows}),rows=sum(int(r[2]) for r in rows),part_metadata_sha256=sig)


def source_check(original,private):
    import pyarrow.parquet as pq
    source=read_json(original/'INPUT.json');fp=read_json(private/'INPUT.json')
    P.require(source==fp,'original_private_input_manifest_mismatch')
    catalog=private/'catalog.parquet'
    cols=['sid','turn','ts','tokens','body_sha256']
    rows=pq.read_table(catalog,columns=cols).to_pylist()
    P.require(len(rows)==source['requests'],'catalog_count_mismatch')
    P.require(len({(r['sid'],r['turn']) for r in rows})==len(rows),'catalog_duplicate_identity')
    P.require(sum(int(r['tokens']) for r in rows)==source['tokens'],'catalog_tokens_mismatch')
    P.require(P.canonical_sha(rows)==source['canonical_payload_sha256'],'catalog_canonical_digest_mismatch')
    return source,dict(original_input_sha256=P.file_sha(original/'INPUT.json'),private_input_sha256=P.file_sha(private/'INPUT.json'),
        private_catalog_file_sha256=P.file_sha(catalog),catalog_canonical_verified=True,
        requests=source['requests'],sessions=source['sessions'],tokens=source['tokens'],canonical_payload_sha256=source['canonical_payload_sha256'])


def recover_cell(a,cell,source):
    private=a.private_root/cell;data=private/'ch_data';config=private/'config.xml'
    old_out=a.original_out/cell/'OUTCOME.json';old=read_json(old_out)
    folder=a.out/cell;folder.mkdir()
    runtime=a.runtime/cell;runtime.mkdir()
    P.require(data.is_dir() and config.is_file(),'preserved_cell_data_missing')
    # Configuration is copied, never rewritten in its original location.
    copied=runtime/'config.xml';copied.write_bytes(config.read_bytes())
    result=dict(cell=cell,status='failed',original_outcome_sha256=P.file_sha(old_out),
        original_outcome=old['outcome'],original_failure_phase=old.get('failure_phase'),
        original_oracle_verified=old.get('oracle_verified',False),original_config_sha256=P.file_sha(config),
        content_revalidated=False,original_results_modified=False,started_utc=P.now())
    c=None;proc=None;event=threading.Event();sampler=None
    memory=dict(samples=0,peak_sampled_rss_B=0,peak_kernel_hwm_B=0)
    try:
        P.require(P.port_free(a.http_port) and P.port_free(a.tcp_port),'recovery_port_in_use')
        with (runtime/'server_stdout.log').open('wb') as f:
            proc=subprocess.Popen(['clickhouse','server',f'--config-file={copied}','--',f'--path={data}/',
                f'--http_port={a.http_port}',f'--tcp_port={a.tcp_port}','--mysql_port=','--postgresql_port=',
                '--listen_host=127.0.0.1',f'--logger.log={runtime}/ch.log',f'--logger.errorlog={runtime}/ch.err.log',
                '--logger.level=warning','--logger.console=0'],stdout=f,stderr=f,start_new_session=True)
        ready=False
        for _ in range(180):
            try:
                c=P.client(a.http_port,30);c.command('SELECT 1');ready=True;break
            except Exception:time.sleep(.5)
        P.require(ready,'recovery_server_start_failed')
        path=str(c.command('SELECT path FROM system.disks LIMIT 1'))
        P.require(str(data) in path,'recovery_server_ownership_mismatch')
        old_settings=read_json(a.original_out/cell/'ACTUAL_SETTINGS.json')
        settings={name:str(c.command(f"SELECT value FROM system.server_settings WHERE name='{name}'")) for name in
            ('max_server_memory_usage','background_pool_size','background_merges_mutations_concurrency_ratio')}
        for k in settings:P.require(settings[k]==str(old_settings[k]),'recovery_original_server_setting_mismatch')
        P.require(int(settings['max_server_memory_usage'])==40*P.GIB,'recovery_memory_limit_mismatch')
        settings['version']=str(c.command('SELECT version()'))
        P.require(settings['version']==old_settings['version'],'recovery_version_mismatch')
        thresholds={name:str(c.command(f"SELECT value FROM system.merge_tree_settings WHERE name='{name}'")) for name in old_settings['free_entry_thresholds']}
        P.require(thresholds==old_settings['free_entry_thresholds'],'recovery_thresholds_mismatch')
        P.save(folder/'SETTINGS.json',dict(server=settings,free_entry_thresholds=thresholds,verification_query=QUERY_SETTINGS))
        c.command(f'SYSTEM STOP MERGES {P.DB}.arr_api')
        P.require(int(c.command(f"SELECT count() FROM system.merges WHERE database='{P.DB}'"))==0,'unexpected_running_merge_on_recovery')
        before=parts_signature(c);result['before']=before
        for k in ('active_bytes','active_parts','partitions','rows'):
            P.require(before[k]==old['final'][k],'preserved_table_metadata_differs_from_original')
        partitions=[r[0] for r in c.query(f"SELECT partition_id FROM system.parts WHERE active AND database='{P.DB}' AND table='arr_api' GROUP BY partition_id ORDER BY partition_id").result_rows]
        prefix='B_revalidate_'+uuid.uuid4().hex+'_'
        def sample():
            while not event.is_set():
                rss,hwm=P.process_memory(proc.pid)
                memory['samples']+=1;memory['peak_sampled_rss_B']=max(memory['peak_sampled_rss_B'],rss);memory['peak_kernel_hwm_B']=max(memory['peak_kernel_hwm_B'],hwm)
                event.wait(.25)
        sampler=threading.Thread(target=sample,daemon=True);sampler.start()
        records=[];count=token_sum=0
        for index,partition in enumerate(partitions):
            # COUNT/tokens are persisted before the body-digest query so a later
            # validation failure cannot erase the completed scalar checks.
            counts=c.query(f'SELECT count(),sum(tokens) FROM {P.DB}.arr_api WHERE _partition_id={{partition:String}}',
                parameters={'partition':partition},settings=dict(QUERY_SETTINGS,log_comment=prefix+f'count_{index}')).result_rows[0]
            count+=int(counts[0]);token_sum+=int(counts[1] or 0)
            P.append(folder/'partition_progress.csv',dict(partition_index=index,expected_rows=int(counts[0]),expected_tokens=int(counts[1] or 0),phase='scalar_verified'))
            part_rows=list(read_partition(c,partition,prefix+f'hash_{index}'))
            P.require(len(part_rows)==int(counts[0]),'partition_stream_count_mismatch')
            P.require(sum(int(r[3]) for r in part_rows)==int(counts[1] or 0),'partition_stream_tokens_mismatch')
            records.extend(part_rows)
            P.append(folder/'partition_progress.csv',dict(partition_index=index,expected_rows=len(part_rows),expected_tokens=int(counts[1] or 0),phase='digest_metadata_received'))
            P.save(folder/'CHECKPOINT.json',dict(partitions_completed=index+1,partition_count=len(partitions),rows=count,tokens=token_sum))
        actual=digest_records(records)
        P.require(actual['requests']==count==source['requests'],'recovery_count_mismatch')
        P.require(actual['sessions']==source['sessions'],'recovery_sessions_mismatch')
        P.require(actual['tokens']==token_sum==source['tokens'],'recovery_tokens_mismatch')
        P.require(actual['canonical_payload_sha256']==source['canonical_payload_sha256'],'recovery_canonical_payload_mismatch')
        after=parts_signature(c);result['after']=after
        P.require(after==before,'preserved_table_mutated_during_verification')
        c.command('SYSTEM FLUSH LOGS')
        qlog=c.query("SELECT toString(type),exception_code,memory_usage,read_rows,read_bytes,query_duration_ms FROM system.query_log WHERE startsWith(log_comment,{prefix:String}) AND type IN ('QueryFinish','ExceptionWhileProcessing','ExceptionBeforeStart') ORDER BY event_time_microseconds",parameters={'prefix':prefix}).result_rows
        P.require(len(qlog)==2*len(partitions) and all(r[0]=='QueryFinish' and int(r[1])==0 for r in qlog),'recovery_query_log_incomplete_or_failed')
        for row in qlog:P.append(folder/'verification_queries.csv',dict(type=row[0],exception_code=int(row[1]),memory_usage_B=int(row[2]),read_rows=int(row[3]),read_bytes=int(row[4]),duration_ms=int(row[5])))
        result.update(status='passed',content_revalidated=True,**actual,partitions_verified=len(partitions),
            pre_post_parts_unchanged=True,query_peak_memory_B=max(int(r[2]) for r in qlog),verified_query_count=len(qlog))
    except BaseException as exc:
        result.update(exception_type=type(exc).__name__,exception_code=P.exception_code(exc))
        if isinstance(exc,P.Invalid):result['invalid_reason']=str(exc)
    finally:
        event.set()
        if sampler:sampler.join(timeout=2)
        result.update(memory)
        if c:
            try:c.close()
            except Exception:pass
        try:P.stop_owned(data,a.http_port);result['owned_server_stopped']=True
        except Exception as exc:result.update(status='failed',owned_server_stopped=False,cleanup_error_type=type(exc).__name__)
        result['ended_utc']=P.now();P.save(folder/'VALIDATION.json',result)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--original-out',required=True,type=Path);p.add_argument('--private-root',required=True,type=Path)
    p.add_argument('--out',required=True,type=Path);p.add_argument('--http-port',type=int,default=62725);p.add_argument('--tcp-port',type=int,default=63625)
    p.add_argument('--max-seconds',type=int,default=3600)
    a=p.parse_args()
    for name in ('out','original_out','private_root'):setattr(a,name,getattr(a,name).resolve())
    P.require(not a.out.exists(),'recovery_output_exists')
    P.require(a.http_port!=a.tcp_port and a.max_seconds>0,'invalid_recovery_args')
    a.out.mkdir(parents=True)
    a.runtime=a.private_root/('revalidation_'+a.out.name)
    P.require(not a.runtime.exists(),'recovery_runtime_exists');a.runtime.mkdir()
    source,source_proof=source_check(a.original_out,a.private_root)
    P.save(a.out/'SOURCE_VALIDATION.json',source_proof)
    P.save(a.out/'MANIFEST.json',dict(started_utc=P.now(),source_sha256=P.file_sha(__file__),original_harness_sha256=P.file_sha(_path),
        original_stage_result_sha256=P.file_sha(a.original_out/'STAGE_RESULT.json'),query_settings=QUERY_SETTINGS,
        transfer='Identity/metadata/hex body SHA only; no body transfer or server-side body sort',max_seconds=a.max_seconds,
        original_results_modified=False,ingest_or_recompression_performed=False))
    def interrupt(*_):raise P.CellDeadline('recovery_wallclock_limit')
    signal.signal(signal.SIGTERM,interrupt);signal.signal(signal.SIGALRM,interrupt);signal.setitimer(signal.ITIMER_REAL,a.max_seconds)
    deadline=time.monotonic()+a.max_seconds
    outcomes=[]
    try:
        for cell in ('B0','B1','B2','B3','B4'):
            if time.monotonic()>=deadline:break
            result=recover_cell(a,cell,source);outcomes.append(result)
            print(json.dumps(dict(cell=cell,status=result['status'],content_revalidated=result['content_revalidated'])),flush=True)
            if result.get('exception_type')=='CellDeadline':break
    finally:
        signal.setitimer(signal.ITIMER_REAL,0)
        P.save(a.out/'STAGE_RESULT.json',dict(status='passed' if len(outcomes)==5 and all(r['status']=='passed' for r in outcomes) else 'incomplete_or_failed',
            revalidated_cells=sum(r['status']=='passed' for r in outcomes),outcomes=outcomes,
            original_results_modified=False,meaning='Post-run content validation only; original oracle failures remain recorded and are not write-path OOMs.',ended_utc=P.now()))
    if len(outcomes)==5 and all(r['status']=='passed' for r in outcomes):
        P.save(a.out/'SUCCESS.json',dict(status='posthoc_content_validation_passed',revalidated_cells=5,original_results_modified=False,
            canonical_payload_sha256=source['canonical_payload_sha256'],original_input_sha256=source_proof['original_input_sha256'],
            does_not_remeasure_operating_metrics=True,original_oracle_failures_preserved=True))


if __name__=='__main__':
    logging.disable(logging.CRITICAL)
    try:main()
    except BaseException as exc:
        result=dict(status='revalidation_driver_failed',exception_type=type(exc).__name__,exception_code=P.exception_code(exc))
        if isinstance(exc,P.Invalid):result['invalid_reason']=str(exc)
        print(json.dumps(result),file=sys.stderr,flush=True);sys.exit(1)
