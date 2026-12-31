"""Verify aggregate map sizes and two existing session-ordered trajectory replays."""
import argparse
import csv
from io import StringIO
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def read(path):
    with path.open(newline='') as f:
        return list(csv.DictReader(f))


def render(rows):
    out = StringIO()
    w = csv.DictWriter(out, rows[0].keys(), lineterminator='\n')
    w.writeheader()
    w.writerows(rows)
    return out.getvalue()


def summaries(data, paired):
    measurements = json.loads((data/'measured.json').read_text())
    assert measurements['version'] == '26.10.2.103'
    assert measurements['ddl'].count('CODEC(ZSTD(3,27))') == 2
    assert measurements['ddl'].count('compress_block_size=134217728') == 2
    assert 'ORDER BY sid' in measurements['ddl']
    assert (measurements['warmup_builds'], measurements['measured_builds']) == (1, 3)
    observed = measurements['results']
    ref = {r['tag']:r for r in read(ROOT/'results/pvldb6_append/summary.csv') if r['setting']=='B128'}
    assert len(ref) == 8 and set(ref) == set(observed)
    assert sum(x['requests_checked'] for x in observed.values()) == 83279
    rows = []
    for r in read(paired):
        tag = r['sample']
        if tag == 'v2all':
            continue
        x = observed[tag]
        assert x['requests_checked'] == int(ref[tag]['requests'])
        assert x['sessions'] == int(ref[tag]['sessions'])
        assert x['full_roundtrip'] and x['part_type'] == 'Compact'
        builds = x['map_disk_B']
        assert len(builds) == 3 and len(set(builds)) == 1
        size = builds[0]
        assert size >= x['compressed_B'] > 0
        req, msg = int(r['B128_requests_B']), int(r['B128_messages_B'])
        assert req - msg == int(r['B128_saving_B'])
        net = req - msg - size
        rows.append(dict(sample=tag, requests=x['requests_checked'], sessions=x['sessions'],
                         request_B=req, message_B=msg, map_B=size, saving_B=req-msg,
                         saving_with_map_B=net, saving_with_map_pct=round(100*net/req, 8)))
    assert len(rows) == 8 and {r['sample'] for r in rows} == set(observed)
    return rows


def replays():
    rows = []
    for slot, tag, work in [(0,'full3g_r4','swe_agent'), (2,'full3g_v2','swe_rebench')]:
        fname = f'e7_cells_slot{slot}.csv'
        raw = read(ROOT/'results/eab/rev10/e7'/fname)
        pair = [r for r in raw if (r['tag'],r['order'],r['key'],r['cfg_name'],r['state']) ==
                (tag, 'bulk','sess','W27','final')]
        assert len(pair) == 2
        layout = {r['view']:r for r in pair}
        for view, n in [('req',1),('msg',2)]:
            r = layout[view]
            assert r['workload']==work and int(r['semi_synthetic'])==1
            assert r['codec']=='ZSTD(3, 27)' and r['block_MiB']=='128'
            assert int(r['failed_all'])==0 and int(r['parts'])==n
            assert int(r['requests'])==int(layout['req']['rows'])
            assert r['n_sessions']==layout['req']['n_sessions']
        req, msg = int(layout['req']['bytes']), int(layout['msg']['bytes'])
        rows.append(dict(workload=work, stage=tag, source=fname, requests=int(r['requests']),
                         sessions=int(r['n_sessions']), request_B=req, message_B=msg,
                         saving_pct=round(100*(req-msg)/req,8)))
    return rows


def main():
    if not __debug__:
        raise RuntimeError('Assertions required')
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--paired', type=Path, default=ROOT/'supplement/data/S1_matched_paired_bytes.csv')
    p.add_argument('--base', type=Path, default=ROOT/'results/pvldb7_map')
    p.add_argument('--write', action='store_true', help='create new summaries')
    args = p.parse_args()
    for fname, rows in [('summary.csv', summaries(args.base,args.paired)), ('replay.csv', replays())]:
        expect = render(rows)
        out = args.base/fname
        if args.write:
            with out.open('x', newline='') as f:
                f.write(expect)
        assert out.read_text() == expect, fname
        print(f'Verified {len(rows)} rows of {fname}')


if __name__ == '__main__':
    main()
