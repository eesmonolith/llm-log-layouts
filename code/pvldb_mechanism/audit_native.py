"""Independent re-read of native parts through ClickHouse, plus checks on released aggregates."""
import subprocess,json,csv,hashlib,sys,struct
from pathlib import Path
from itertools import accumulate
base=Path('results/pvldb_mechanism/20261227/native_eight')
import argparse
parser=argparse.ArgumentParser()
parser.add_argument('--base',type=Path,default=base)
base=parser.parse_args().base
m=base/'matched'
def rows(f):return list(csv.DictReader(open(f)))
def read(f):return json.loads(f.read_text())
cases=[]
for path in sorted((m/'receipts').glob('*.json')):
    d=read(path)
    tag=d['tag']
    for k,layout in d['layout'].items():
        src=base/d['selected_from'][k]['path']
        assert hashlib.sha256(src.read_bytes()).hexdigest()==d['selected_from'][k]['sha256']
        assert read(src)['layout'][k]==layout
        part=Path(layout['part_path'])
        if not part.is_dir():
            retained=Path('processed/pvldb_mechanism/20261227/private_native_eight')
            target=read(retained/'manifest.json')[str(part)]
            part=retained/tag/k
            assert part.resolve()==Path(target['retained']).resolve()
            assert all(hashlib.sha256((part/name).read_bytes()).hexdigest()==sha for name,sha in target['files'].items())
        streams=sorted(part.glob('*.bin'))
        assert len(streams)==len(layout['files'])
        expected={f['file']:f for f in layout['files']}
        blob=bytearray()
        sizes=[]
        for stream in streams:
            meta=expected[stream.name]
            data=stream.read_bytes()
            assert hashlib.sha256(data).hexdigest()==meta['sha256']
            blob+=data
            sizes+=list(zip(meta['blocks'],meta['compressed']))
        stat=subprocess.run(['clickhouse','compressor','--stat'],input=blob,capture_output=True,check=True)
        decoded=[list(map(int,line.split()[1:])) for line in stat.stdout.splitlines()]
        assert [tuple(x) for x in decoded]==sizes
        assert sum(16+b for a,b in sizes)==len(blob)==int(layout['part']['data_compressed_bytes'])
        assert sum(a for a,b in sizes)==int(layout['part']['data_uncompressed_bytes'])
        del blob
        cases.append(dict(sample=tag,table=k,files=len(streams),frames=len(sizes)))
print(len(cases),sum(c['frames'] for c in cases))
assert len(cases)==24 and __debug__
checks=rows(base/'ATTRIBUTION.csv')
assert len(checks)==8
physical=rows(base/'PHYSICAL.csv')
for a,b in zip(checks,physical):
    assert a['sample']==b['sample']
    net=int(a['request_B'])-int(a['message_B'])-int(a['request_index_B'])
    assert int(a['net_B'])==net==int(b['net_B'])
    assert sum(int(b[k]) for k in b if k.endswith('_B') and k!='net_B')==net
    assert sum(int(a[k+'_B']) for k in ('reset','window','repeats','other','index'))==net
    assert int(a['other_bridge_B'])==int(b['bridge_B'])==0
    p=read(m/'projected'/(a['sample']+'.json'))
    s=read(m/'sections'/(a['sample']+'.json'))
    f,=[x for x in s['layout']['api']['files'] if x['file']==s['body_check']['file']]
    assert p['body_sha256']==f['raw_sha256']
    assert int(a['repeats_B'])==f['wide']['zstd_B']-p['first512']['zstd_B']
    assert int(a['other_B'])==int(a['request_B'])-f['native']['zstd_B']+p['first512']['zstd_B']-int(a['message_B'])
    paths=[x for x in rows(base/'ORDER_SENSITIVITY.csv') if x['sample']==a['sample']]
    assert len({x['order'] for x in paths})==6 and all(sum(int(x[t+'_B']) for t in ('reset','window','repeats'))==f['native']['zstd_B']-p['first512']['zstd_B'] for x in paths)
assert sum(int(r['requests']) for r in checks)==83279
(base/'INDEPENDENT_CHECKS.json').write_text(json.dumps(dict(clickhouse_compressor_stat=cases,physical_reconciled=8,sequential_reconciled=8,orders_verified=48),indent=2)+'\n')
