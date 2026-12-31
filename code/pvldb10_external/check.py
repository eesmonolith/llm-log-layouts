"""Validate the complete S31 storage receipt with the standard library."""
import hashlib,json,sys
from pathlib import Path
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here))
from fetch import SHA
if not __debug__:raise RuntimeError('Enable assertions')
receipt=here.parents[1]/'results/pvldb10_external/receipt.json'
if len(sys.argv)==2:receipt=Path(sys.argv[1])
data=json.loads(receipt.read_text())
assert data['source_sha256']==SHA and data['version']=='26.10.2.103'
assert data['runner']==hashlib.sha256((here/'measure.py').read_bytes()).hexdigest()
assert data['counts']==dict(requests=344,pairs=288,tasks=60,retained=12,not_chat=2,status_402=52,unpaired=2)
assert set(data['cohorts'])=={'all'}
g=data['cohorts']['all']
assert (g['sessions'],g['requests'],g['messages'],g['canonical_B'])==(12,288,992,37770166)
names=('arr_api','arr_typ','arr_msg','arr_req')
expected={'Default':(2053834,1884468,357729,8188),'B128':(356317,348941,312138,7693)}
assert set(expected)==set(g['tables'])
for k,v in expected.items():
    tables=g['tables'][k]
    assert set(tables)==set(names)
    for n,size in zip(names,v,strict=True):
        p=tables[n]
        assert p['verified'] and p['parts']==1 and p['bytes_on_disk']==size
        assert p['rows']==(992 if n=='arr_msg' else 288)
        assert p['part_type']==('Compact' if n=='arr_req' else 'Wide')
        assert ('ZSTD(3, 27)' if k=='B128' else 'ZSTD(3)') in p['ddl']
        assert ('max_compress_block_size=134217728,' if k=='B128' else 'max_compress_block_size=1048576,') in p['ddl']
        assert len(p['stream_sha256'])==64 and p['stream_sha256']==g['tables']['Default'][n]['stream_sha256']
a,t,m,i=expected['B128']
assert m+i<a<sum(expected['Default'][2:]) and m+i<t
print('S31 checked 8 tables. B128 savings vs JSON and typed: %.2f%%, %.2f%%'%(100*(1-(m+i)/a),100*(1-(m+i)/t)))
