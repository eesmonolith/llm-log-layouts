"""Cross-check the storage, query and filter numbers used in the article."""
import csv
from pathlib import Path

base = Path(__file__).resolve().parents[1]
sup = base / 'supplement/data'
res = base / 'results'

def read(path):
    with path.open() as f:
        return list(csv.DictReader(f))

level = {r['sample']: float(r['net_pp']) for path in
         [sup / 'S10_SYMMETRIC.csv', res / 'pvldb8_wide/SYMMETRIC.csv']
         for r in read(path) if r['level'] == '19'}
assert len(level) == 8
assert (round(min(level.values()), 1), round(max(level.values()), 1)) == (15.8, 37.9)
saving = [float(r['wide_same_object_saving_pct']) for r in read(sup / 'S8_MECHANISM.csv')]
assert len(saving) == 8 and (round(min(saving), 1), round(max(saving), 1)) == (7.0, 21.7)
pool, = [r for r in read(sup / 'S1_matched_paired_bytes.csv') if r['sample'] == 'v2all']
assert int(pool['B128_requests_B']) - int(pool['B128_messages_B']) == int(pool['B128_saving_B']) == 46417851
diag = {r['cell']: r for r in read(sup / 'S15_diagnostics.csv')}
for size, mb in [('16', [33, 195, 141]), ('128', [152, 842, 296])]:
    rows = [diag[k + size] for k in ('req', 'typ', 'msg')]
    assert [round(float(r['read_rows'])) for r in rows] == [102, 118, 13900]
    assert [round(float(r['CompressedReadBufferBytes']) / 1e6) for r in rows] == mb
cross = [r for r in read(res / 'pvldb8_queries/crossings.csv')
         if r['format'] == 'typ' and r['term'] in ('C1', 'common')
         and r['cache'] == 'warm' and r['MiB'] == '16']
assert sorted(round(float(r['crossing_pct']), 2) for r in cross) == [0.73, 1.49]
filters = res / 'pvldb9_filter'
sizes = {r['layout']: r for r in read(filters / 'storage.csv')}
assert {int(sizes['equal_' + k]['uncompressed_B']) for k in ('typ', 'msg')} == {42 * 16384}
assert round(100 * (1 - int(sizes['equal_msg']['total_B']) / int(sizes['equal_typ']['total_B'])), 1) == 21.0
cps = {(r['layout'], r['klass'], r['clients']): float(r['cps_mean'])
       for r in read(filters / 'throughput.csv')}
ratios = [cps[k, s, n] / cps['equal_typ', s, n] for k, s, n in cps if k == 'equal_msg']
assert len(ratios) == 9 and (round(min(ratios), 2), round(max(ratios), 2)) == (1.38, 2.25)
print('Verified pooled storage, matched encodings, diagnostic counts, thresholds and filter comparisons.')
