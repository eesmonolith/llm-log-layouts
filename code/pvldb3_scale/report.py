"""Check complete paired cells, summarize serial calls and descriptive variations."""
from pathlib import Path
from statistics import fmean,stdev
from hashlib import sha256
from math import ceil
import csv,json,sys
D=Path(__file__).resolve().parents[2]
R=D/'results/pvldb3_scale'
def read(p):return json.loads(p.read_text())
def rows(p):
    with p.open() as f:return list(csv.DictReader(f))
def h(p):return sha256(p.read_bytes()).hexdigest()
def export(p,data):
    with p.open('x',newline='') as f:
        w=csv.DictWriter(f,data[0]);w.writeheader();w.writerows(data)
def q(t,p):
    return sorted(t)[ceil(len(t)*p)-1]
def report(selected,final):
    out=[];parts=[];ratios=[];diag=[]
    src=read(R/'stage.json')
    for x in selected:
        label,name=x.split('/')
        cell=R/label/name
        protocol=read(cell.parent/'plan.json')
        assert protocol['source']==h(R/'stage.json')
        assert all(h(D/f)==d for f,d in protocol['scripts'].items())
        assert name in protocol['cells']
        done=read(cell/'complete.json')
        assert done['obs']==h(cell/'obs.csv') and done['sizes']==h(cell/'sizes.csv')
        v,scope=name[:3],int(name[3:])
        sizes=rows(cell/'sizes.csv')
        assert sum(int(r['parts']) for r in sizes)==len(sizes)==(1+(v=='msg'))
        assert sum(int(r['rows']) for r in sizes)==206915+914671*(v=='msg')
        total=sum(int(r['bytes']) for r in sizes)
        obs=rows(cell/'obs.csv')
        assert len(obs)==132
        ar=dict(label=label,cell=name,layout=v,B=scope,bytes=total,MB=total/1e6)
        for op,n in [('q1',30),('q2',3)]:
            ours=[r for r in obs if r['operation']==op]
            assert len(ours)==4*n and {(int(r['rep']),int(r['probe'])) for r in ours}=={(j,i) for j in [-1,0,1,2] for i in range(n)}
            assert all(r['cell']==name and r['verified']=='1' and int(r['count'])==(1 if op=='q1' else src['hits'][int(r['probe'])]) for r in ours)
            dur=[float(r['ms']) for r in ours if int(r['rep'])>=0]
            assert all(a>0 for a in dur)
            for m,val in [('mean',fmean(dur)),('sd',stdev(dur)),('p50',q(dur,.5)),('p95',q(dur,.95))]:
                ar[op+'_'+m+'_ms']=val
            for i in range(n):
                d=[float(r['ms']) for r in ours if int(r['rep'])>=0 and int(r['probe'])==i]
                parts.append(dict(cell=name,op=op,probe=i,mean_ms=fmean(d),sd_ms=stdev(d),min_ms=min(d),max_ms=max(d)))
        host=read(cell.parent/'server_slot0.json')
        assert host['version']=='26.10.2.103' and int(host['max_server_memory_usage'])==13*2**30 and int(host['background_pool_size'])==1
        assert read(cell/'build.json')['errors']==0
        assert protocol['cells'][0]==name and protocol['q2settings']['max_threads']==6 and protocol['q2settings']['max_block_size']==256
        if final:
            queries=read(cell/'q2_diagnostics.json')['queries']
            assert len(queries)==12 and [r[3] for r in queries]==src['hits']*4
            q1=rows(cell/'q1_diagnostics.csv')
            assert [r['ms'] for r in q1]==[r['ms'] for r in obs if r['operation']=='q1']
            diag.append(dict(cell=name,**{f:fmean(float(row[f]) for row in q1[30:]) for f in ('read_rows','read_bytes','ReadCompressedBytes','CompressedReadBufferBytes','CompressedReadBufferBlocks','SelectedMarks','UserTimeMicroseconds')},q2_read_rows=fmean(r[1] for r in queries[3:]),q2_read_bytes=fmean(r[2] for r in queries[3:])))
        out.append(ar)
        print(name,*(f'{ar[k]:.3f}' for k in ('MB','q1_mean_ms','q2_mean_ms','q1_p50_ms','q1_p95_ms','q2_p50_ms','q2_p95_ms')))
    if not final:return
    assert len(selected)==6 and {x['cell'] for x in out}=={'req128','typ128','msg128','req16','typ16','msg16'}
    for b in (16,128):
        m={r['layout']:r for r in out if r['B']==b}
        for v in ['req','typ']:
            t,a=m[v],m['msg']
            loss=a['q1_mean_ms']-t['q1_mean_ms']
            win=t['q2_mean_ms']-a['q2_mean_ms']
            ratios.append(dict(B=b,encoding=v,saving_pct=100*(1-a['bytes']/t['bytes']),retrieval_msg_over_request=a['q1_mean_ms']/t['q1_mean_ms'],search_request_over_msg=t['q2_mean_ms']/a['q2_mean_ms'],serial_qstar_pct=100*loss/(loss+win) if win>0 and loss>0 else None))
    p=R/'report'
    p.mkdir()
    export(p/'diagnostics.csv',diag)
    export(p/'summary.csv',out);export(p/'by_probe.csv',parts);export(p/'ratios.csv',ratios)
    files={str(f.relative_to(R)):h(f) for f in sorted(R.rglob('*')) if f.is_file()}
    (p/'VALIDATION.json').write_text(json.dumps(dict(files=files,cells=selected,q1=540,q2=54,warmups=198,source=src,script=h(Path(__file__))),indent=2)+'\n')
if __name__=='__main__':
    lst=sys.argv[1:]
    final='--final' in lst
    if final:lst.remove('--final')
    report(lst or [str(p.parent.relative_to(R)) for p in sorted(R.glob('[CDEFGH]/*/complete.json'))],final)
