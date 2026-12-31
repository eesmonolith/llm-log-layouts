"""Measure only the separate B128 session-to-tenant table. No identifiers are logged."""
import argparse, json, platform, sys, tempfile
from contextlib import closing
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'code/pvldb6_append'))
from run import ch, Client, Server, pq, pa
ch.HTTP, ch.TCP = 18747, 19747
DDL = ("CREATE TABLE sessions (sid String CODEC(ZSTD(3,27)), "
       "tenant Nullable(String) CODEC(ZSTD(3,27))) ENGINE=MergeTree ORDER BY sid "
       "SETTINGS min_compress_block_size=134217728,max_compress_block_size=134217728")
TAGS = "v2r0125 v2r0412 ohs21 v2r0421 v2d0503 v2d0423 v2d0224 v2d0128".split()


def load(data, tag):
    base = data / ('openhands' if tag == 'ohs21' else 'exgentic') / tag
    t = pq.read_table(base/'sessions.parquet', columns=['sid', 'tenant'])
    ref = dict(zip(t['sid'].to_pylist(), t['tenant'].to_pylist()))
    assert len(t) == len(ref) and None not in ref and 0 < len(ref) < 50000
    requests = pq.read_table(base/'api.parquet', columns=['sid', 'tenant'])
    keys = requests['sid'].to_pylist()
    assert set(keys) == set(ref)
    assert all(ref[k] == v for k, v in zip(keys, requests['tenant'].to_pylist()))
    return t, ref, len(keys)


def build(c, t, ref):
    c.execute(DDL)
    c.insert('sessions', t)
    c.execute('OPTIMIZE TABLE sessions FINAL SETTINGS alter_sync=2,optimize_throw_if_noop=0')
    rows = c.rows('SELECT sid, tenant FROM sessions')
    assert len(rows) == len(ref)
    assert {r['sid']:r['tenant'] for r in rows} == ref
    part, = c.rows("SELECT bytes_on_disk, data_compressed_bytes, part_type, rows "
                   "FROM system.parts WHERE active AND database=currentDatabase() AND table='sessions'")
    assert int(part['rows']) == len(ref)
    c.execute('DROP TABLE sessions SYNC')
    return (int(part['bytes_on_disk']), int(part['data_compressed_bytes']), part['part_type'])


def main():
    if not __debug__:
        raise RuntimeError('Assertions required')
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data', type=Path, required=True, help='staged processed/eab directory')
    p.add_argument('--output', type=Path, required=True, help='a fresh JSON path')
    args = p.parse_args()
    if args.output.exists():
        raise FileExistsError('Choose a new output file')
    rec = dict(ddl=DDL, python=platform.python_version(), pyarrow=pa.__version__,
               architecture=platform.machine(), system=platform.system(), os_release=platform.release(),
               timezone='UTC', warmup_builds=1, measured_builds=3, seed=None, results={})
    with tempfile.TemporaryDirectory(dir=args.output.parent.resolve()) as tmp:
        path = Path(tmp)
        with Server(path, path, 1, 64), closing(Client()) as c:
            rec['version'] = c.rows('SELECT version() AS v')[0]['v']
            assert rec['version'] == '26.10.2.103'
            for tag in TAGS:
                t, ref, n = load(args.data, tag)
                build(c, t, ref)
                builds = [build(c, t, ref) for _ in range(rec['measured_builds'])]
                assert len(set(builds)) == 1
                rec['results'][tag] = dict(sessions=len(ref), requests_checked=n,
                    map_disk_B=[b[0] for b in builds], compressed_B=builds[0][1],
                    part_type=builds[0][2], full_roundtrip=True)
                print(tag, len(ref), builds[0], flush=True)
    with args.output.open('x') as f:
        json.dump(rec, f, indent=2)
        f.write('\n')


if __name__ == '__main__':
    main()
