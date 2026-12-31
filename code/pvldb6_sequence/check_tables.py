"""Verify aggregate arithmetic without the local ClickHouse parts or Parquet files."""
import csv
import json
from hashlib import sha256
from math import isclose
from pathlib import Path
import argparse

def verify(base):
    info = json.loads((base/'VALIDATION.json').read_text())
    def rows(name):
        f = base/(name+'.csv')
        assert sha256(f.read_bytes()).hexdigest()==info['csv_sha256'][name]
        return list(csv.DictReader(f.read_text().splitlines()))
    bins = rows('BINS')
    stages = rows('SUMMARY')
    deltas = rows('DECOMPOSITION')
    assert len(stages)==24 and len(bins)==192 and len(deltas)==8
    for row in stages:
        pairs=[p for p in bins if (row['sample'],row['stage'])==(p['sample'],p['stage'])]
        assert len(pairs)==8
        for key in ['sequences','matched_B']:
            assert int(row[key])==sum(int(p[key]) for p in pairs)
        assert sum(int(row[k]) for k in row if k.endswith('_bits'))==8*int(row['sequence_B'])
        for k,den,num in [('B_per_sequence','sequences','sequence_B'),('mean_match_B','sequences','matched_B'),
                       ('seq_per_request','requests','sequences')]:
            assert isclose(float(row[k]),int(row[num])/int(row[den]))
        for rank in [25,50,75,90,95,99,100]:
            value=int(row[f'p{rank}_B'])
            lo=sum(int(p['sequences']) for p in pairs if int(p['max_B'])<value)
            hi=sum(int(p['sequences']) for p in pairs if int(p['min_B'])<=value)
            assert 100*lo<rank*int(row['sequences'])<=100*hi
    for d in deltas:
        st={x['stage']:x for x in stages if x['sample']==d['sample']}
        assert set(st)=={'B128','Wide','First'}
        w, f=st['Wide'],st['First']
        diff=lambda k:int(w[k])-int(f[k])
        assert diff('sequence_B')==int(d['sequence_delta_B'])
        assert diff('zstd_B')==int(d['repeat_B'])
        for k in d:
            if k.endswith('_bits'):
                assert diff(k)==int(d[k])
        assert isclose(float(d['mean_cost_pct'])+float(d['count_pct']),100)
        assert isclose(float(d['count_B_per_request'])+float(d['mean_cost_B_per_request']),
                       diff('sequence_B')/int(w['requests']))
        assert isclose(sum(float(d[k[:-5]+'_pct']) for k in d if k.endswith('_bits')),100)
    print('Verified 24 streams, 192 bins, eight paired reductions.')

if __name__=='__main__':
    if not __debug__: raise RuntimeError('Assertions required')
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path, nargs='?', default=Path('results/pvldb6_sequence'))
    verify(parser.parse_args().directory)
