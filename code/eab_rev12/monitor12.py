"""Periodically collect night results; collect again before stopping the VM."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shlex
import signal
import subprocess
import time


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('directory', type=Path)
    ap.add_argument('--max-seconds', type=int, default=10920)
    a = ap.parse_args()
    local = a.directory.resolve()
    info = json.loads((local/'run_info.json').read_text())
    host, run_id = info['host'], info['run_id']
    if not re.fullmatch(r'[a-z]+@[0-9.]+', host) or not re.fullmatch(r'[A-Za-z0-9_-]+', run_id):
        raise SystemExit('Invalid host or run identifier')
    remote = 'llm-log-layouts/work/rev12/results/' + run_id
    start = time.monotonic()
    last, failures = None, 0
    result = dict(run_id=run_id, state='monitoring', successful_collections=0)

    def collect():
        proc = subprocess.run(['rsync','-a','--timeout=45','-e',
                               'ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=10 -o ServerAliveCountMax=3',
                               host+':'+remote+'/',str(local)+'/'],
                              capture_output=True, text=True, timeout=120)
        if proc.returncode == 0:
            result['successful_collections'] += 1
        else:
            print(json.dumps(dict(collection_rc=proc.returncode, diagnostic=proc.stderr[-600:])),flush=True)
        return proc.returncode

    def interrupted(_signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise KeyboardInterrupt()

    signal.signal(signal.SIGTERM, interrupted)
    try:
        while time.monotonic()-start < a.max_seconds:
            proc = subprocess.run(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=10',host,
                                   'cat '+shlex.quote(remote+'/night_status.json')],
                                  capture_output=True, text=True, timeout=20)
            if proc.returncode:
                failures += 1
                if failures >= 8:
                    raise RuntimeError('Repeated status connection failures')
                time.sleep(30)
                continue
            failures = 0
            state = json.loads(proc.stdout)
            now = (state['state'],state.get('stage'),state.get('e7_final_cells'))
            if now != last:
                print(json.dumps(dict(utc=datetime.now(timezone.utc).isoformat(),state=now)),flush=True)
                last = now
            # Collection is periodic even if a long stage has not changed.
            collect()
            if state['state'] in ('complete','failed','timeout'):
                result.update(state=state['state'],stage=state.get('stage'))
                break
            time.sleep(30)
        else:
            result['state']='timeout'
    except BaseException as exc:
        result.update(state='monitor_error',error_type=type(exc).__name__)
    finally:
        result['collect_rc']=-1
        for attempt in range(3):
            try:
                result['collect_rc']=collect()
            except Exception as exc:
                result['collection_error_type']=type(exc).__name__
            if result['collect_rc']==0:
                break
            time.sleep(5)
        try:
            stopped=subprocess.run(['gcloud','compute','instances','stop',info['instance'],
                                    '--zone='+info['zone'],'--quiet'],
                                   capture_output=True,text=True,timeout=300)
            result['vm_stop_rc']=stopped.returncode
        except Exception as exc:
            result.update(vm_stop_rc=-1,stop_error_type=type(exc).__name__)
        result['ended_utc']=datetime.now(timezone.utc).isoformat()
        (local/'monitor_result.json').write_text(json.dumps(result,indent=2)+'\n')
        info.update(state=result['state'],vm_stopped=result.get('vm_stop_rc')==0)
        (local/'run_info.json').write_text(json.dumps(info,indent=2)+'\n')
        print(json.dumps(result),flush=True)


if __name__=='__main__':
    main()
