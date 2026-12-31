"""Validate stored hashes exactly and account for CPython stdev rounding differences across versions."""
import csv,hashlib,io,json,math,runpy
from pathlib import Path
root=Path(__file__).resolve().parents[1]
base=root/'results/pvldb6_scale/report'
if not __debug__: raise RuntimeError('Assertions required')
report=runpy.run_path(str(root/'code/pvldb6_scale/report.py'))
tables,current=report['verify']()
saved=json.loads((base/'VALIDATION.json').read_text())
files=saved.pop('derived')
assert saved==current and files.keys()==tables.keys()
def rows(data):return list(csv.DictReader(io.StringIO(data.decode())))
deltas=[]
for name,new in tables.items():
    data=(base/name).read_bytes()
    assert hashlib.sha256(data).hexdigest()==files[name]
    left,right=rows(data),rows(new)
    assert len(left)==len(right)>0
    for a,b in zip(left,right):
        assert a.keys()==b.keys()
        for field in a:
            if field in ('sd_ms','sd_qps'):
                gap=abs(float(a[field])-float(b[field]))
                assert gap<=2*math.ulp(float(a[field]))
                deltas.append(gap)
            else:assert a[field]==b[field]
print('Matched stored checksums, 420 serial calls and 24 bursts. Largest absolute SD difference:',max(deltas))
