"""One fixed coupled-cap diagnostic for the public OH message/B128 build.

Uses a new server/database and links only the preserved public staged input.
It is not a full representative run or evidence about the old failure's cause.
"""
from __future__ import annotations
import argparse
import csv
import datetime
import hashlib
import json
import os
from pathlib import Path
import sys
import threading
import time


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--package',type=Path,required=True)
    p.add_argument('--source-work',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--http-port',type=int,default=62863)
    p.add_argument('--tcp-port',type=int,default=63763)
    a=p.parse_args();a.out=a.out.resolve();a.source_work=a.source_work.resolve();a.package=a.package.resolve()
    if a.out.exists():raise ValueError('Use a new diagnostic directory')
    a.out.mkdir(parents=True,mode=0o700)
    stage=a.source_work/'processed/eab/openhands/ohs21'
    target=a.out/'processed/eab/openhands/ohs21';target.parent.mkdir(parents=True)
    target.symlink_to(stage,target_is_directory=True)
    output=a.out/'results';output.mkdir()
    os.environ.update(EAB_ROOT=str(a.out),EAB10_OUT=str(output),EAB10_MEMGB='60',EAB10_POOL='1',EAB10_POOL_ZERO='1')
    code=a.package/'code'
    for directory in (code,code/'eab_rev10',code/'eab_rev11'):sys.path.insert(0,str(directory))
    import common10 as H
    import practical as P
    from eab_arrival import layouts as LY
    import pyarrow.compute as pc
    import psutil
    H.HTTP,H.TCP=a.http_port,a.tcp_port
    H.DB='portable_merge_cap_diagnostic'
    LY.SCRATCH,LY.ch_client,LY.DB=H.TMP,H.chc,H.DB
    if H.ch_up():raise ValueError('Diagnostic port already in use')
    server=None;monitor=None;stop=threading.Event();merge_samples=[]
    began=time.monotonic()
    try:
        H.start();server=psutil.Process(H.server_pid())
        c=H.chc()
        actual={n:str(c.command(f"select value from system.server_settings where name='{n}'")) for n in
            ('max_server_memory_usage','background_pool_size','background_merges_mutations_concurrency_ratio')}
        thresholds={n:str(c.command(f"select value from system.merge_tree_settings where name='{n}'")) for n in
            ('number_of_free_entries_in_pool_to_execute_mutation','number_of_free_entries_in_pool_to_lower_max_size_of_merge','number_of_free_entries_in_pool_to_execute_optimize_entire_partition')}
        if int(actual['background_pool_size'])!=1 or float(actual['background_merges_mutations_concurrency_ratio'])!=1 or any(int(v)!=0 for v in thresholds.values()):
            raise ValueError('Fixed coupled cap not applied')
        (output/'ACTUAL_SETTINGS.json').write_text(json.dumps(dict(server=actual,free_entry_thresholds=thresholds,
            Q2=P.PORTABLE_Q2_SETTINGS,cpus=os.cpu_count(),configured_server_limit_GiB=60,
            physical_machine_RAM_B=psutil.virtual_memory().total),indent=2)+'\n')
        c.close()
        def sample_merges():
            sampler=H.chc()
            try:
                while not stop.is_set():
                    count,memory=sampler.query('select count(),sum(memory_usage) from system.merges where database={d:String}',parameters={'d':H.DB}).result_rows[0]
                    merge_samples.append(dict(elapsed_s=round(time.monotonic()-began,3),active_merges=int(count),tracked_memory_B=int(memory or 0)))
                    stop.wait(.1)
            finally:sampler.close()
        monitor=threading.Thread(target=sample_merges);monitor.start()
        window=H.Win('ohs21',orders=('real',))
        build_rows=H.run_cell(LY,window,'real','msg','sess',dict(name='tableB128_W27',codec='ZSTD(3, 27)',block_MiB=128),str(output/'build_cells.csv'),{},DBN=H.DB,keep=True)
        result=build_rows[-1]
        stop.set();monitor.join()
        if result['failed_all']!=0:raise ValueError('Merge failed under fixed coupled cap')
        c=H.chc();oracles=[]
        def fingerprint(rows):
            digest=hashlib.sha256();count=0
            for row in rows:
                digest.update(json.dumps(list(row),ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n');count+=1
            return count,digest.hexdigest()
        for table,arrow,columns,order in (
            ('arr_msg',window.ws.msg,['sid','ord','parent','role','content','tool_name','tokens','ts','usr','extra'],['sid','ord']),
            ('arr_req',window.ws.req,['sid','turn','ts','tokens','ords'],['sid','turn'])):
            names=['user' if name=='usr' and 'user' in arrow.column_names else name for name in columns]
            ordered=arrow.take(pc.sort_indices(arrow,sort_keys=[(k,'ascending') for k in order]))
            def expected_rows():
                for batch in ordered.select(names).to_batches(max_chunksize=128):
                    for record in batch.to_pylist():yield [record[name] for name in names]
            expected=fingerprint(expected_rows())
            with c.query_rows_stream(f"select {','.join(columns)} from {H.DB}.{table} order by {','.join(order)}",settings=P.PORTABLE_Q2_SETTINGS) as stream:
                actual_image=fingerprint(stream)
            if actual_image!=expected:raise ValueError('Full normalized table payload oracle failed')
            oracles.append(dict(table=table,rows=expected[0],canonical_sha256=expected[1],verified=True))
        words=json.loads((a.source_work/'private_patterns/patterns_ohs21.json').read_text())
        mt=window.ws.msg;Q2=[]
        for klass in ('rare','medium','common'):
            word=words[klass]['pattern']
            expected=set(pc.unique(pc.filter(mt.column('sid'),pc.match_substring(mt.column('content'),word))).to_pylist())
            for mode in ('warm','cold'):
                if mode=='cold':
                    import subprocess
                    subprocess.run(['sudo','-n','sh','-c','sync; echo 3 > /proc/sys/vm/drop_caches'],check=True,capture_output=True)
                    for name in ('MARK','UNCOMPRESSED','PRIMARY INDEX'):c.command(f'SYSTEM DROP {name} CACHE')
                result_set={r[0] for r in c.query(f'select distinct sid from {H.DB}.arr_msg where position(content,{{p:String}})>0',parameters={'p':word},settings=P.PORTABLE_Q2_SETTINGS).result_rows}
                if result_set!=expected:raise ValueError('Exact Q2 session-set oracle failed')
                Q2.append(dict(pattern_class=klass,mode=mode,sessions=len(expected),verified=True))
        c.close()
        with (output/'build_cells_merges.csv').open() as f:events=list(csv.DictReader(f))
        intervals=[]
        for event in events:
            if int(event['error']):continue
            end=datetime.datetime.fromisoformat(event['event_time']).timestamp()
            intervals.extend([(end-float(event['duration_ms'])/1000,1),(end,-1)])
        active=peak=0
        for _,delta in sorted(intervals):active+=delta;peak=max(peak,active)
        proof=dict(status='passed',diagnostic_only=True,one_fixed_coupled_cap=True,
            source_manifest_sha256=hashlib.sha256((a.package/'PACKAGE_MANIFEST.json').read_bytes()).hexdigest(),
            failed_merges=0,full_table_payload_oracles=oracles,Q2_oracles=Q2,
            sampled_system_merges_max=max((r['active_merges'] for r in merge_samples),default=0),
            successful_part_log_interval_overlap_max=peak,tracked_merge_peak_B=result['merge_peak_all_B'],
            sampled_build_RSS_B=max(row.get(n,0) or 0 for row in build_rows for n in ('rss_load_B','rss_merge_B','rss_final_B')),
            elapsed_s=round(time.monotonic()-began,2),performance_claims_allowed=False,
            full_representative_profile_completed=False,old_failure_cause_established=False,
            original_frozen_profile_reproduced=False,full_manuscript_reproduction=False,public_release=False)
        (output/'MERGE_SAMPLES.json').write_text(json.dumps(merge_samples,indent=2)+'\n')
        (output/'VALIDATED.json').write_text(json.dumps(proof,indent=2)+'\n')
        print(json.dumps({k:v for k,v in proof.items() if k not in ('Q2_oracles','full_table_payload_oracles')}))
    finally:
        stop.set()
        if monitor:monitor.join(timeout=10)
        if server:
            owned=[server]+server.children(recursive=True)
            for process in owned:
                try:process.terminate()
                except psutil.NoSuchProcess:pass
            _,alive=psutil.wait_procs(owned,timeout=120)
            if any(p.status()!=psutil.STATUS_ZOMBIE for p in alive):raise RuntimeError('Owned diagnostic server did not stop')


if __name__=='__main__':main()
