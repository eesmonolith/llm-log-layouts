"""Paired bursts from an offline single-index build. Use a fresh label per attempt."""
import contextlib
import csv
import concurrent.futures
import json
import logging
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time

from protocol import CLIENTS, N, ROUNDS, SEED, VIEWS, order, schedule, serial, validate

ROOT = Path(__file__).resolve().parents[2]
# Use a distinct module name when this script is imported.
import importlib.util
spec = importlib.util.spec_from_file_location('reverse', ROOT / 'code/pvldb_factor_reverse/run.py')
R = importlib.util.module_from_spec(spec)
spec.loader.exec_module(R)
C, H, M = R.C, R.H, R.M
SRC = ROOT / 'processed/pvldb_factor_reverse/apr21'
REF = ROOT / 'results/pvldb_factor_reverse/apr21'
BASE = ROOT / 'results/pvldb_mixcheck/apr21'


def safety():
    for p in C.psutil.process_iter(['name']):
        assert 'clickhouse' not in (p.info['name'] or '').lower()
    assert not C.psutil.pid_exists(int((SRC / 'server.pid').read_text()))
    C.check()


def copy_fixture(dest):
    source = SRC / 'ch_data'
    assert source == source.resolve()
    # Copy only the atomic fact databases. The server creates its own system DB.
    for v in C.VIEWS:
        db = 'fact_' + v
        meta, data = source / 'metadata' / db, source / 'data' / db
        paths = [meta.with_suffix('.sql'), data, meta]
        for link in [meta, *data.iterdir()]:
            assert link.is_symlink() and not os.path.isabs(os.readlink(link))
            assert source / 'store' in link.resolve(strict=True).parents
            paths.append(link.resolve())
        for src in paths:
            dst = dest / src.relative_to(source)
            dst.parent.mkdir(exist_ok=True, parents=True)
            if src.is_symlink() or src.is_file():
                shutil.copy2(src, dst, follow_symlinks=False)
            else:
                shutil.copytree(src, dst, symlinks=True)
    for item in dest.rglob('*'):
        assert dest in item.resolve(strict=True).parents


@contextlib.contextmanager
def private_server(p, out):
    safety()
    xml = H.config_xml()
    no_query_log = re.sub(r'<query_log>.*?</query_log>', '', xml)
    assert no_query_log != xml
    config = p / 'config.xml'
    config.write_text(no_query_log)
    args = ['clickhouse', 'server', f'--config-file={config}', '--',
            f'--path={H.CH_DATA}/', f'--http_port={H.HTTP}', f'--tcp_port={H.TCP}',
            '--mysql_port=', '--postgresql_port=', '--listen_host=127.0.0.1',
            '--logger.level=none', '--logger.console=0']
    proc = subprocess.Popen(args, cwd=H.CH_DATA, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        (p / 'server.pid').write_text(str(proc.pid))
        for _ in range(120):
            assert proc.poll() is None
            if H.ch_up():
                break
            time.sleep(.25)
        assert proc.poll() is None and H.ch_up()
        with contextlib.closing(H.chc()) as c:
            R.verify(c, out, REF / 'sizes.csv', R.SMALL)
            assert c.command('SELECT version()') == '26.10.2.103'
            assert int(c.command("EXISTS TABLE system.query_log")) == 0
            for key, value in [('max_server_memory_usage', 8 * 1024**3), ('background_pool_size', 4)]:
                assert int(c.command(f"SELECT value FROM system.server_settings WHERE name='{key}'")) == value
            C.save(out / 'server.json', dict(version='26.10.2.103', max_server_memory_usage=8*1024**3,
                   background_pool_size=4, config_sha256=C.sha(config), query_log_sink=False,
                   isolated_fixture_verified=True, loopback_only=True))
        yield
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=60)
        assert not H.ch_up()


def invoke(client, view, call, probes, patterns):
    kind, pos = call
    if kind == 'Q1':
        key, truth = probes[pos]
    else:
        key, truth = patterns['rare', pos]
    start = time.perf_counter_ns()
    err = ''
    try:
        if kind == 'Q1':
            ans = M.q1(client, view, key, 'mix_q1')
        else:
            ans, count = M.q2(client, view, 1, key, 'mix_q2')
        end = time.perf_counter_ns()
        if ans != truth or (kind == 'Q2' and count != len(truth)):
            err = 'oracle'
    except Exception as exc:
        end = time.perf_counter_ns()
        err = type(exc).__name__
    return dict(kind=kind, start_ns=start, end_ns=end, ms=(end-start)/1e6,
                ok=int(not err), error=err)


def write_rows(path, rows):
    new = not path.exists()
    with path.open('a', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        if new:
            writer.writeheader()
        writer.writerows(rows)
    if any(not r['ok'] for r in rows):
        raise RuntimeError('failed call')


def run_pair_member(out, clients, pool, probes, patterns, run, pair, n, count, view, position):
    calls = schedule(run, count)
    barrier = threading.Barrier(n + 1, timeout=120)

    def worker(i):
        rows = []
        barrier.wait()
        for j in range(i, N, n):
            obs = invoke(clients[i], view, calls[j], probes, patterns)
            rows.append(dict(run=run, pair=pair, clients=n, searches=count, layout=view,
                             position=position, worker=i, slot=j, **obs))
        return rows

    assert shutil.disk_usage(ROOT).free > 700 * 1024**2
    jobs = [pool.submit(worker, i) for i in range(n)]
    barrier.wait()
    rows = [r for job in jobs for r in job.result()]
    write_rows(out / 'obs.csv', rows)
    elapsed = (max(r['end_ns'] for r in rows) - min(r['start_ns'] for r in rows)) / 1e9
    C.emit(out / 'episodes.csv', run=run, pair=pair, clients=n, searches=count,
           layout=view, position=position, elapsed_s=elapsed, cps=N/elapsed,
           load=os.getloadavg()[0], free_B=shutil.disk_usage(ROOT).free, swap_B=C.psutil.swap_memory().used)
    print(time.strftime('%T'), run, pair, view, n, count, round(N / elapsed, 2), flush=True)


def execute(out, probes, patterns):
    with contextlib.ExitStack() as stack:
        clients = []
        for _ in range(max(CLIENTS)):
            c = M.client()
            stack.callback(c.close)
            stack.callback(c.close_connections)
            clients.append(c)
        for view in VIEWS:
            for i in range(3):
                literal, truth = patterns['rare', i]
                valid, (kept, total) = C.plans(c, view, 1, literal)
                assert valid and len(truth) == 6
                C.emit(out / 'plans.csv', layout=view, sessions=len(truth), kept=kept, total=total)
            warm = [('Q1', i) for i in range(50)] + [('Q2', i) for i in range(3)]
            write_rows(out / 'warm.csv', [
                dict(layout=view, **invoke(clients[i % len(clients)], view, call, probes, patterns))
                for i, call in enumerate(warm)])
        for run in ROUNDS:
            for view in (VIEWS if run % 2 else VIEWS[::-1]):
                write_rows(out / 'serial.csv', [
                    dict(run=run, layout=view, **invoke(clients[0], view, call, probes, patterns))
                    for call in serial(run)])
        print('Checked warm-up and serial calibration', flush=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(CLIENTS)) as pool:
            for run in ROUNDS:
                for pair, n, count, views in order(run):
                    for position, view in enumerate(views, 1):
                        run_pair_member(out, clients, pool, probes, patterns, run, pair, n, count, view, position)


def main(label):
    assert __debug__ and re.fullmatch('[a-zA-Z0-9_]+', label)
    validate()
    p = ROOT / 'processed/pvldb_mixcheck' / label
    out = BASE / label
    assert p.resolve() == p and out.resolve() == out and not p.exists() and not out.exists()
    H.R10, H.RES, H.CH_DATA, H.TMP = str(p), str(out), str(p / 'ch_data'), str(p / 'tmp')
    H.HTTP, H.TCP = 19340, 19341
    safety()
    p.mkdir(parents=True, mode=0o700)
    out.mkdir(mode=0o700)
    try:
        inputs = C.hashes()
        assert json.loads((REF / 'ready.json').read_text())['inputs'] == inputs
        for phase in ['smallfirst', 'largeafter']:
            assert (REF / phase / 'querylog.csv').is_file()
            with (REF / phase / 'episodes.csv').open() as f:
                episodes = list(csv.DictReader(f))
                assert len(episodes) == 162
        sources = [Path(__file__), Path(__file__).with_name('protocol.py'), Path(R.__file__),
                   Path(M.__file__), BASE / 'PLAN.md', REF / 'sizes.csv', C.STAGE / 'params.json']
        H.env_json(str(out / 'env.json'), dict(seed=SEED, rounds=ROUNDS, calls=N, clients=CLIENTS,
                   settings_q1=C.cfg(0), settings_q2=C.cfg(1), http=H.HTTP, tcp=H.TCP,
                   query_log_sink=False, inputs=inputs, driver={str(f.relative_to(ROOT)): C.sha(f) for f in sources},
                   versions={x: C.metadata.version(x) for x in ['clickhouse-connect','pyarrow','numpy','psutil','urllib3']}))
        copy_fixture(p / 'ch_data')
        probes, patterns = M.load_probes(), C.oracle()
        with private_server(p, out):
            execute(out, probes, patterns)
        assert not (p / 'ch_data/data/system/query_log').exists()
        C.save(out / 'FINISHED.json', dict(server_stopped=True, query_log_absent=True, calls=N * 2 * len(ROUNDS) * 21))
    except BaseException as exc:
        C.save(out / 'FAILED.json', dict(error=type(exc).__name__))
        raise


if __name__ == '__main__':
    os.umask(0o077)
    os.environ['NO_PROXY'] = os.environ['no_proxy'] = '127.0.0.1,localhost'
    logging.disable(logging.CRITICAL)
    try:
        main(*sys.argv[1:])
    except BaseException as exc:
        import traceback
        print(type(exc).__name__, [(Path(fr.filename).name, fr.lineno) for fr in traceback.extract_tb(exc.__traceback__)])
        sys.exit(1)
