"""Isolated advisory-block Q2 diagnostic on a copy of a preserved public run.

No input records or words are printed. This is not the original C profile or a
paper timing experiment. The preserved source database is never opened writable.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading
import time
import urllib.request
import uuid

SETTINGS=dict(max_block_size=32,preferred_block_size_bytes=1048576,max_threads=1,
              use_query_condition_cache=0,max_execution_time=300,log_query_settings=1)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source-work',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--http-port',type=int,default=62833)
    p.add_argument('--tcp-port',type=int,default=63733)
    a=p.parse_args();source=a.source_work.resolve();out=a.out.resolve()
    if out.exists():raise ValueError('Use a fresh diagnostic directory')
    import clickhouse_connect
    import psutil
    import pyarrow.parquet as pq
    import pyarrow.compute as pc
    scratch=list((source/'processed/eab').glob('rev11_practical_*'))
    if len(scratch)!=1:raise ValueError('Exactly one preserved scratch tree required')
    out.mkdir(parents=True,mode=0o700)
    data=out/'database_copy';shutil.copytree(scratch[0]/'ch_data',data,symlinks=True)
    config=out/'config.xml';shutil.copy2(scratch[0]/'config.xml',config)
    proc=None;client=None;rows=[];started=time.monotonic()
    try:
        with (out/'server_console.log').open('w') as log:
            proc=subprocess.Popen(['clickhouse','server',f'--config-file={config}','--',
                f'--path={data}/',f'--http_port={a.http_port}',f'--tcp_port={a.tcp_port}',
                '--mysql_port=','--postgresql_port=','--listen_host=127.0.0.1',
                f'--logger.log={data}/diagnostic.log',f'--logger.errorlog={data}/diagnostic.err.log',
                '--logger.level=warning','--logger.console=0'],stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        ready=False
        for _ in range(120):
            try:
                ready=urllib.request.urlopen(f'http://127.0.0.1:{a.http_port}/ping',timeout=1).read().strip()==b'Ok.'
                if ready:break
            except OSError:pass
            time.sleep(.5)
        if not ready:raise RuntimeError('Owned diagnostic server did not start')
        client=clickhouse_connect.get_client(host='127.0.0.1',port=a.http_port,compress=False,
                    settings={'max_memory_usage':24_000_000_000})
        actual=client.query("SELECT getSetting('max_block_size'),getSetting('preferred_block_size_bytes'),getSetting('max_threads')",
                            settings=SETTINGS).result_rows[0]
        if list(map(int,actual))!=[32,1048576,1]:raise ValueError('Advisory settings not applied')
        words=json.loads((source/'private_patterns/patterns_ohs21.json').read_text())
        messages=pq.read_table(source/'processed/eab/openhands/ohs21/messages.parquet',columns=['sid','content'])
        parent=psutil.Process(proc.pid)
        query="select distinct sid from eab11practical.arr_api where position(body, {p:String})>0 and arrayExists(x -> position(JSONExtractString(x,'content'), {p:String})>0, JSONExtractArrayRaw(body))"
        for klass in ('rare','medium','common'):
            word=words[klass]['pattern']
            expected=set(pc.unique(pc.filter(messages.column('sid'),pc.match_substring(messages.column('content'),word))).to_pylist())
            for mode in ('warm','cold'):
                if mode=='cold':
                    subprocess.run(['sudo','-n','sh','-c','sync; echo 3 > /proc/sys/vm/drop_caches'],check=True,capture_output=True)
                    for name in ('MARK','UNCOMPRESSED','PRIMARY INDEX'):client.command(f'SYSTEM DROP {name} CACHE')
                processes=[parent]+parent.children(recursive=True)
                for process in processes:Path(f'/proc/{process.pid}/clear_refs').write_text('5')
                stop=threading.Event();samples=[]
                def sample():
                    while not stop.is_set():
                        samples.append(sum(process.memory_info().rss for process in processes if process.is_running()))
                        stop.wait(.05)
                sampler=threading.Thread(target=sample);sampler.start()
                identifier='portable_diagnostic_'+uuid.uuid4().hex
                try:
                    result=client.query(query,parameters={'p':word},settings={**SETTINGS,'log_comment':identifier}).result_rows
                    actual_set={r[0] for r in result}
                    if actual_set!=expected:raise ValueError('Exact Q2 session-set oracle mismatch')
                finally:stop.set();sampler.join()
                client.command('SYSTEM FLUSH LOGS')
                metrics=client.query("SELECT memory_usage,read_rows,read_bytes,Settings['max_block_size'],Settings['preferred_block_size_bytes'],Settings['max_threads'] FROM system.query_log WHERE type='QueryFinish' AND log_comment={i:String}",parameters={'i':identifier}).result_rows
                if len(metrics)!=1:raise ValueError('Missing diagnostic query settings receipt')
                metric=metrics[0]
                if list(map(int,metric[3:]))!=[32,1048576,1]:raise ValueError('Query-log settings differ')
                rows.append(dict(pattern_class=klass,mode=mode,exact_oracle=True,
                    expected_sessions=len(expected),returned_sessions=len(actual_set),
                    sampled_server_tree_peak_RSS_B=max(samples),query_tracker_peak_B=metric[0],
                    read_rows=metric[1],read_bytes=metric[2],query_log_settings=dict(zip(
                        ['max_block_size','preferred_block_size_bytes','max_threads'],map(int,metric[3:])))))
                (out/'observations.json').write_text(json.dumps(rows,indent=2)+'\n')
        proof=dict(status='passed',diagnostic_only=True,profile='representative_portable_q2',
                   oracle_cases=len(rows),fixed_Q2_settings=SETTINGS,observations=rows,
                   elapsed_s=round(time.monotonic()-started,2),source_database_copy=True,
                   original_frozen_C_completed=False,performance_claims_allowed=False,
                   full_manuscript_reproduction=False,public_release=False)
        (out/'VALIDATED.json').write_text(json.dumps(proof,indent=2)+'\n')
        print(json.dumps({k:v for k,v in proof.items() if k!='observations'}))
    finally:
        if client:client.close()
        if proc:
            owned=psutil.Process(proc.pid);descendants=owned.children(recursive=True)
            stop_at=time.monotonic()
            for process in [owned]+descendants:
                try:process.terminate()
                except psutil.NoSuchProcess:pass
            gone,alive=psutil.wait_procs([owned]+descendants,timeout=120)
            if any(p.status()!=psutil.STATUS_ZOMBIE for p in alive):raise RuntimeError('Owned diagnostic server did not stop')
            (out/'STOP.json').write_text(json.dumps(dict(owned_processes=len(descendants)+1,
                shutdown_s=round(time.monotonic()-stop_at,2),all_stopped=True),indent=2)+'\n')


if __name__=='__main__':main()
