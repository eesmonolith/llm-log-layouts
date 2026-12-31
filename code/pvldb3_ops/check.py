"""Secondary verification, including individual query-log counters."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))

from report import *
name,label=sys.argv[1:]
root=ROOT/'results/pvldb3_ops'/name
run=root/label
out=run/'report'
aud=load(out/'VALIDATION.json')
assert all(sha(ROOT/k)==s for k,s in aud['inputs'].items())
times=read(run/'times.csv')
prof=read(run/'profile.csv')
modes={z['call']:z['mode'] for z in times if int(z['run'])}
counts={}
for m in ('cold','warm'):
    q=[p for p in prof if modes.get(p['call'])==m]
    assert len(q)==936
    a,b=('mark_hits','mark_misses') if m=='warm' else ('mark_misses','mark_hits')
    assert all(int(r[a])>0 and int(r[b])==0 for r in q)
    c=[p for p in times if p['call'] in modes and p['mode']==m]
    assert len(c)==786
    assert all(int(r['ok'])==1 and int(r['before'])==int(r['pages'])*(m=='warm') for r in c)
    counts[m]=dict(mark_hits=sum(int(r['mark_hits']) for r in q),mark_misses=sum(int(r['mark_misses']) for r in q),sql_statements=len(q),calls=len(c),verified_before=len(c))
for r in read(out/'summary.csv'):
    t=sorted(float(p['ms']) for p in times if p['call'] in modes and p['mode']==r['cache'] and p['kind']==r['query'] and p['layout']==r['layout'] and r['literal'] in ('all',p['target']))
    assert len(t)==int(r['n']) and all(abs(a-float(r[b]))<1e-8 for a,b in [(sum(t)/len(t),'mean_ms'),(t[(len(t)-1)//2],'p50_ms'),(t[math.ceil(len(t)*.95)-1],'p95_ms')])
print(json.dumps(dict(counts=counts,summary_rows=34,passed=True,validation_sha256=sha(out/'VALIDATION.json'),script=sha(Path(__file__))),indent=2))
