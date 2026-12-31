"""Bounded serial night runner. Root owns the atomic stages.json queue.

Stage commands are argument arrays, not shell snippets. Aggregate results are
checkpointed separately from private staged inputs. No paper files are edited.
"""
from __future__ import annotations
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def stamp():
    return datetime.now(timezone.utc).isoformat()


def atomic(path, obj):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj, indent=2) + '\n')
    tmp.replace(path)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--out', type=Path, required=True)
    ap.add_argument('--max-seconds', type=int, default=10800)
    a = ap.parse_args()
    out = a.out.resolve()
    config_path = out / 'stages.json'
    config = json.loads(config_path.read_text())
    status_path = out / 'night_status.json'
    if status_path.exists():
        raise SystemExit('Duplicate night controller refused')
    logs = out / 'logs'
    logs.mkdir(exist_ok=True)
    state = dict(run_id=config['run_id'], state='running', started_utc=stamp(), stages=[],
                 max_runtime_seconds=a.max_seconds)
    start = time.monotonic()
    active = None

    def interrupted(signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise TimeoutError('night controller interrupted')

    signal.signal(signal.SIGTERM, interrupted)

    def checkpoint():
        state['elapsed_s'] = round(time.monotonic() - start, 1)
        cells = out / 'e7_resume/e7_cells_slot7.csv'
        if cells.exists():
            try:
                with cells.open() as f:
                    rows = [r for r in csv.DictReader(f) if r.get('state') == 'final']
                state['e7_final_cells'] = len(rows)
            except Exception:
                pass
        state['checkpoint_utc'] = stamp()
        atomic(status_path, state)

    def cleanup():
        import psutil
        cfg = json.loads(config_path.read_text())
        specs = cfg.get('owned_servers', [])
        owned = {}
        for proc in psutil.process_iter(['pid', 'cmdline']):
            try:
                argv = proc.info['cmdline'] or []
                if any(s['path_arg'] in argv and s['port_arg'] in argv for s in specs):
                    owned[proc.pid] = proc
                    owned.update({p.pid:p for p in proc.children(recursive=True)})
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        for proc in owned.values():
            try:
                proc.terminate()
            except psutil.NoSuchProcess:
                pass
        if owned:
            _, alive = psutil.wait_procs(list(owned.values()), timeout=60)
            for proc in alive:
                try:
                    if proc.status() != psutil.STATUS_ZOMBIE:
                        proc.kill()
                except psutil.NoSuchProcess:
                    pass

    checkpoint()
    terminal = 'failed'
    try:
        while True:
            if time.monotonic() - start >= a.max_seconds:
                raise TimeoutError('night runtime cap')
            config = json.loads(config_path.read_text())
            done = {r['name'] for r in state['stages'] if r['state'] == 'complete'}
            pending = [s for s in config['stages'] if s['name'] not in done]
            if not pending:
                if config.get('all_stages_ready'):
                    terminal = 'complete'
                    break
                state['stage'] = 'waiting_for_prepared_stages'
                checkpoint()
                time.sleep(5)
                continue
            stage = pending[0]
            name = stage['name']
            state['stage'] = name
            rec = dict(name=name, state='running', started_utc=stamp(),
                       command=stage['command'], source_sha256={})
            for filename in stage.get('source_files', []):
                rec['source_sha256'][filename] = hashlib.sha256(Path(filename).read_bytes()).hexdigest()
            state['stages'].append(rec)
            checkpoint()
            print(stamp(), 'START', name, flush=True)
            with (logs / (name + '.log')).open('x') as fh:
                env = dict(os.environ, **stage.get('env', {}))
                active = subprocess.Popen(stage['command'], env=env, stdout=fh,
                                          stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                          start_new_session=True)
                while active.poll() is None:
                    elapsed = time.monotonic() - start
                    if elapsed >= a.max_seconds:
                        raise TimeoutError('night runtime cap')
                    checkpoint()
                    time.sleep(5)
                rc = active.returncode
            active = None
            rec.update(returncode=rc, ended_utc=stamp(), state='complete' if rc == 0 else 'failed')
            checkpoint()
            cleanup()
            if rc:
                raise RuntimeError('stage failed: ' + name)
            print(stamp(), 'COMPLETE', name, flush=True)
    except BaseException as exc:
        terminal = 'timeout' if isinstance(exc, TimeoutError) else 'failed'
        state['error_type'] = type(exc).__name__
        if state['stages'] and state['stages'][-1]['state'] == 'running':
            state['stages'][-1].update(state=terminal, ended_utc=stamp())
    finally:
        if active is not None and active.poll() is None:
            os.killpg(active.pid, signal.SIGTERM)
            try:
                active.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(active.pid, signal.SIGKILL)
                active.wait()
        cleanup()
        state.update(state=terminal, ended_utc=stamp())
        checkpoint()
        print(stamp(), terminal, flush=True)
    if terminal != 'complete':
        sys.exit(1)


if __name__ == '__main__':
    main()
