"""Execute a sealed, bounded serial experiment manifest on the dedicated VM."""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time


def stamp():
    return datetime.now(timezone.utc).isoformat()


def atomic(path, value):
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(value, indent=2) + '\n')
    temp.replace(path)


def terminate_stage(proc):
    import psutil
    try:
        descendants=psutil.Process(proc.pid).children(recursive=True)
    except psutil.NoSuchProcess:
        descendants=[]
    try:
        os.killpg(proc.pid,signal.SIGTERM)
    except ProcessLookupError:
        pass
    # A stage may intentionally start independent worker/server sessions.
    # Retain their identities before their parent exits and they are reparented.
    for child in descendants:
        try:child.terminate()
        except psutil.NoSuchProcess:pass
    _,alive=psutil.wait_procs(descendants,timeout=25)
    for child in alive:
        try:child.kill()
        except psutil.NoSuchProcess:pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid,signal.SIGKILL)
        proc.wait(timeout=10)


def cleanup(run_id, ports):
    """Only this run's explicitly named ClickHouse paths AND ports are owned."""
    import psutil
    owned = {}
    for proc in psutil.process_iter(['pid', 'cmdline']):
        try:
            argv = proc.info['cmdline'] or []
            path_match = any(arg.startswith('--path=') and run_id in arg and 'rev13' in arg for arg in argv)
            port_match = any(arg in {'--http_port=' + str(p) for p in ports} for arg in argv)
            if path_match and port_match:
                owned[proc.pid] = proc
                owned.update({child.pid: child for child in proc.children(recursive=True)})
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    for proc in owned.values():
        try:
            proc.terminate()
        except psutil.NoSuchProcess:
            pass
    if owned:
        _, alive = psutil.wait_procs(list(owned.values()), timeout=20)
        for proc in alive:
            try:
                proc.kill()
            except psutil.NoSuchProcess:
                pass
        _, alive = psutil.wait_procs(alive, timeout=10)
        if any(p.is_running() and p.status() != psutil.STATUS_ZOMBIE for p in alive):
            raise RuntimeError('owned_server_cleanup_incomplete')


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--manifest', required=True, type=Path)
    ap.add_argument('--out', required=True, type=Path)
    ap.add_argument('--max-seconds', type=int, default=27000)
    ap.add_argument('--no-shutdown', action='store_true', help='Local self-test only')
    a = ap.parse_args()
    manifest_bytes = a.manifest.read_bytes()
    config = json.loads(manifest_bytes)
    if config.get('sealed') is not True or len(config.get('stages', [])) != 3:
        raise RuntimeError('Exactly three prepared stages and a sealed manifest are required')
    for filename, expected in config['source_sha256'].items():
        if hashlib.sha256(Path(filename).read_bytes()).hexdigest() != expected:
            raise RuntimeError('Source drift before launch: ' + Path(filename).name)
    out = a.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    status = out / 'night_status.json'
    if status.exists():
        raise RuntimeError('Existing run status; refusing overlapping/repeated launch')
    logs = out / 'controller_logs'
    logs.mkdir(exist_ok=True)
    started = time.monotonic()
    deadline = started + a.max_seconds
    state = dict(run_id=config['run_id'], state='running', started_utc=stamp(),
                 manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(), stages=[],
                 compute_cap_seconds=a.max_seconds)
    active = None

    def checkpoint():
        state.update(checkpoint_utc=stamp(), elapsed_s=round(time.monotonic()-started, 1))
        atomic(status, state)

    def interrupted(signum, frame):
        raise TimeoutError('controller_signal_' + str(signum))

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    checkpoint()
    try:
        for stage in config['stages']:
            if time.monotonic() >= deadline:
                break
            for filename, expected in config['source_sha256'].items():
                if hashlib.sha256(Path(filename).read_bytes()).hexdigest() != expected:
                    raise RuntimeError('Source drift between stages: ' + Path(filename).name)
            state['active_stage'] = stage['name']
            record = dict(name=stage['name'], state='running', started_utc=stamp(),
                          command=stage['command'])
            state['stages'].append(record)
            checkpoint()
            limit = min(deadline, time.monotonic() + stage['max_seconds'])
            with (logs / (stage['name'] + '.log')).open('x') as log:
                active = subprocess.Popen(stage['command'], env=dict(os.environ, **stage.get('env', {})),
                                          stdout=log, stderr=subprocess.STDOUT,
                                          stdin=subprocess.DEVNULL, start_new_session=True)
                timed_out = False
                while active.poll() is None:
                    if time.monotonic() >= limit:
                        timed_out = True
                        terminate_stage(active)
                        break
                    checkpoint()
                    time.sleep(5)
                record.update(returncode=active.returncode, ended_utc=stamp(),
                              state='timeout' if timed_out else ('complete' if active.returncode == 0 else 'failed'))
            if record['state'] == 'complete':
                try:
                    proof = json.loads(Path(stage['proof']).read_text())
                    if any(proof.get(key) != value for key, value in stage['proof_fields'].items()):
                        raise RuntimeError('stage_proof_mismatch')
                    record['proof_sha256'] = hashlib.sha256(Path(stage['proof']).read_bytes()).hexdigest()
                    record['proof_validated'] = True
                except Exception as exc:
                    record.update(state='validation_failed', proof_validated=False,
                                  proof_error_type=type(exc).__name__)
            active = None
            cleanup(config['run_id'], config['owned_http_ports'])
            checkpoint()
        attempted = {s['name'] for s in state['stages']}
        for stage in config['stages']:
            if stage['name'] not in attempted:
                state['stages'].append(dict(name=stage['name'], state='not_run_budget'))
        state['state'] = 'complete' if all(s['state']=='complete' for s in state['stages']) else 'partial_or_failed'
    except BaseException as exc:
        state.update(state='interrupted' if isinstance(exc, TimeoutError) else 'controller_failed',
                     error_type=type(exc).__name__)
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if active is not None and active.poll() is None:
            terminate_stage(active)
        try:
            cleanup(config['run_id'], config['owned_http_ports'])
        except Exception as exc:
            state['cleanup_error_type'] = type(exc).__name__
        state.update(ended_utc=stamp(), active_stage=None)
        checkpoint()
        if not a.no_shutdown:
            # A local collector normally stops the VM immediately. This guest
            # fallback also works if the laptop sleeps or the chat disconnects.
            r = subprocess.run(['sudo', '-n', 'shutdown', '--no-wall', '-h', '+5'],
                               capture_output=True, text=True, timeout=20)
            state['completion_shutdown_scheduled'] = r.returncode == 0
            checkpoint()
    print(json.dumps(dict(run_id=config['run_id'], state=state['state'], stages=state['stages'])), flush=True)
    if state['state'] != 'complete':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
