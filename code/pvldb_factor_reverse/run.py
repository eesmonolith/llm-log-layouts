"""Run the matched Apr 21 control in reverse order with one physical filter at a time."""
import sys, csv, contextlib, json, shutil, time, re, os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DRIVERS = ROOT / 'code/pvldb_factor'
sys.path.insert(0, str(DRIVERS))
import common as C
sys.path.insert(0, str(DRIVERS))
import build as B
import measure as M

H = C.H
assert all(Path(x.__file__).parent == DRIVERS for x in [C, B, M])
SMALL = 'ngrambf_v1(4,16384,3,0)'
LARGE = 'ngrambf_v1(4,262144,3,0)'
PHASES = {'build': 19320, 'small': 19322, 'swap': 19324, 'large': 19326}


def init(name, phase):
    assert re.fullmatch('[a-zA-Z0-9_]+', name)
    p = ROOT / 'processed/pvldb_factor_reverse' / name
    out = ROOT / 'results/pvldb_factor_reverse' / name
    if phase in ('swap', 'large'):
        p = p / 'large'
    assert p.resolve() == p and out.resolve() == out
    H.R10, H.RES = str(p), str(out)
    H.CH_DATA, H.TMP = str(p / 'ch_data'), str(p / 'tmp')
    H.HTTP, H.TCP = PHASES[phase], PHASES[phase]+1
    return p, out


def inventory(c, v, ix):
    db = 'fact_'+v
    t, col = C.COLS[v]
    assert Path(c.command("SELECT path FROM system.disks WHERE name='default'")).resolve() == Path(H.CH_DATA)
    rows = c.query(f"SELECT table, name, data_compressed_bytes, marks_bytes FROM system.data_skipping_indices WHERE database='{db}'").result_rows
    assert len(rows) == int(bool(ix)), (v, len(rows))
    total, parts = c.query(f"SELECT sum(bytes_on_disk), count() FROM system.parts WHERE active AND database='{db}'").result_rows[0]
    assert parts == (2 if v=='msg' else 1)
    b, marks = 0, 0
    if ix:
        assert tuple(rows[0][:2]) == (t, 'ix')
        b, marks = rows[0][2:]
        assert b and marks
        ddl = c.command(f'SHOW CREATE TABLE {db}.{t}')
        assert ix in ddl.replace(' ', '')
    return dict(total_B=total, parts=parts, index_B=b, mark_B=marks, indexes=len(rows))


def verify(c, out, sizes, ix):
    observed = {v:inventory(c, v, ix) for v in C.VIEWS}
    prev = {row['layout']:row for row in csv.DictReader(sizes.open())}
    for v, now in observed.items():
        assert now['total_B'] == int(prev[v]['with_index_B'])
        for key in ('index_B', 'mark_B', 'parts'):
            assert now[key] == int(prev[v][key])
    C.save(out / 'isolated.json', dict(ix=ix, active=observed, driver_sha256=C.sha(Path(__file__)),
                                       q1_source_sha256=C.sha(C.STAGE / 'params.json')))


def replacement(p, base):
    assert not p.exists()
    assert (base/'smallfirst/querylog.csv').is_file()
    assert json.loads((base/'ready.json').read_text())['inputs'] == C.hashes()
    src = p.parent / 'ch_data'
    pid = int((p.parent/'server.pid').read_text().strip())
    assert not C.psutil.pid_exists(pid)
    for item in src.rglob('*'):
        if item.is_symlink():
            assert not os.path.isabs(os.readlink(item))
            assert src in item.resolve().parents
    C.check()
    p.mkdir(mode=0o700)
    # Copy the offline fixture. No file in the 16 KiB build is altered for the replacement.
    shutil.copytree(src, p/'ch_data', symlinks=True)
    out = base / 'replacement'
    out.mkdir()
    H.RES = str(out)
    H.env_json(str(out/'env.json'), dict(driver_sha256=C.sha(Path(__file__)), ix=LARGE))
    with C.server():
        c = H.chc()
        verify(c, out, base/'sizes.csv', SMALL)
        assert Path(H.CH_DATA).parent == p and p.name == 'large'
        for v in C.VIEWS:
            t, col = C.COLS[v]
            table = f'fact_{v}.{t}'
            c.command(f'ALTER TABLE {table} DROP INDEX ix', settings={'mutations_sync':2})
            plain = inventory(c, v, None)
            C.emit(out/'no_index.csv', layout=v, **plain)
            begin = time.perf_counter()
            c.command(f'ALTER TABLE {table} ADD INDEX ix {col} TYPE {LARGE} GRANULARITY 1')
            c.command(f'ALTER TABLE {table} MATERIALIZE INDEX ix', settings={'mutations_sync':2})
            elapsed = time.perf_counter()-begin
            now = inventory(c, v, LARGE)
            C.emit(out/'sizes.csv', layout=v, merged_B=plain['total_B'], with_index_B=now['total_B'],
                   index_B=now['index_B'], mark_B=now['mark_B'], parts=now['parts'], materialization_s=elapsed)
            print('materialized', v, now['total_B'], flush=True)
        for (k, i), (s, truth) in C.oracle().items():
            for v in C.VIEWS:
                for idx in (0, 1):
                    valid, (kept, total) = C.plans(c, v, idx, s)
                    C.emit(out/'plans.csv', layout=v, klass=k, lit=i, idx=idx, used=valid, kept=kept,
                           total=total, oracle_sessions=len(truth))
        c.close()


def main(name, phase):
    p, base = init(name, phase)
    if phase == 'build':
        B.IX = SMALL
        B.init = lambda n: init(n, phase)
        B.main(name)
    elif phase == 'swap':
        replacement(p, base)
    else:
        small = phase == 'small'
        label = 'smallfirst' if small else 'largeafter'
        path = base if small else base / 'replacement'
        assert (path/'plans.csv').exists() and (p/'ch_data').is_dir()

        @contextlib.contextmanager
        def verified_server():
            with C.server() as spec:
                c = H.chc()
                verify(c, base/label, path/'sizes.csv', SMALL if small else LARGE)
                c.close()
                yield spec

        M.init = lambda n: init(n, phase)
        M.server = verified_server
        M.main(name, label)


if __name__ == '__main__':
    assert __debug__, "Run with Python assertions enabled"
    main(*sys.argv[1:])
