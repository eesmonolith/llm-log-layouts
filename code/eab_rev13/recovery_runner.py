"""Run an explicit bounded validation/reproduction recovery without rewriting old evidence."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
sys.path.insert(0,str(Path(__file__).resolve().parent))
from night_runner import atomic, cleanup, stamp, terminate_stage


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--manifest',required=True,type=Path)
    ap.add_argument('--out',required=True,type=Path)
    ap.add_argument('--max-seconds',type=int,default=10800)
    a=ap.parse_args();raw=a.manifest.read_bytes();config=json.loads(raw)
    assert config['sealed'] and len(config['stages'])==2
    for name,h in config['source_sha256'].items():
        assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==h,'recovery_source_drift'
    out=a.out.resolve();out.mkdir(parents=True,exist_ok=True)
    status=out/'night_status.json';assert not status.exists(),'recovery_status_already_exists'
    started=time.monotonic();deadline=started+a.max_seconds
    state=dict(run_id=config['run_id'],parent_run=config['parent_run'],state='running',started_utc=stamp(),
               manifest_sha256=hashlib.sha256(raw).hexdigest(),stages=[],compute_cap_seconds=a.max_seconds)
    active=None
    def checkpoint():
        state.update(checkpoint_utc=stamp(),elapsed_s=round(time.monotonic()-started,2));atomic(status,state)
    def stop(*_):raise TimeoutError('recovery_interrupted')
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    checkpoint()
    try:
        for stage in config['stages']:
            if time.monotonic()>=deadline:break
            rec=dict(name=stage['name'],state='running',started_utc=stamp(),command=stage['command'])
            state['stages'].append(rec);state['active_stage']=stage['name'];checkpoint()
            limit=min(deadline,time.monotonic()+stage['max_seconds'])
            with (out/(stage['name']+'.log')).open('x') as log:
                active=subprocess.Popen(stage['command'],env=dict(os.environ,**stage['env']),
                    stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
                timed_out=False
                while active.poll() is None:
                    if time.monotonic()>=limit:
                        timed_out=True;terminate_stage(active);break
                    checkpoint();time.sleep(5)
                rec.update(returncode=active.returncode,ended_utc=stamp(),
                    state='timeout' if timed_out else ('complete' if active.returncode==0 else 'failed'))
            active=None
            if rec['state']=='complete':
                try:
                    proof=Path(stage['proof']);value=json.loads(proof.read_text())
                    assert all(value.get(k)==v for k,v in stage['proof_fields'].items())
                    rec.update(proof_validated=True,proof_sha256=hashlib.sha256(proof.read_bytes()).hexdigest())
                except Exception as exc:rec.update(state='validation_failed',proof_validated=False,proof_error_type=type(exc).__name__)
            for run_id in config['owned_run_ids']:cleanup(run_id,config['owned_http_ports'])
            checkpoint()
        attempted={s['name'] for s in state['stages']}
        for stage in config['stages']:
            if stage['name'] not in attempted:state['stages'].append(dict(name=stage['name'],state='not_run_budget'))
        state['state']='complete' if all(r['state']=='complete' for r in state['stages']) else 'partial_or_failed'
    except BaseException as exc:state.update(state='controller_failed',error_type=type(exc).__name__)
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if active is not None and active.poll() is None:terminate_stage(active)
        for run_id in config['owned_run_ids']:
            try:cleanup(run_id,config['owned_http_ports'])
            except Exception as exc:state['cleanup_error_type']=type(exc).__name__
        state.update(ended_utc=stamp(),active_stage=None);checkpoint()
        r=subprocess.run(['sudo','-n','shutdown','--no-wall','-h','+5'],capture_output=True,timeout=20)
        state['completion_shutdown_scheduled']=r.returncode==0;checkpoint()
    if state['state']!='complete':raise SystemExit(1)


if __name__=='__main__':main()
