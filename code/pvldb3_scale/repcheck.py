"""Report the prespecified extra fresh-build retrieval replication separately."""
from report import *
groups=[('msg128','D','I'),('typ128','C','J')]
rowsout=[];paired={}
for cell,old,new in groups:
    for label in [old,new]:
        x=R/label/cell
        oldcell=R/old/cell
        v=read(x/'complete.json')
        assert v['obs']==h(x/'obs.csv') and v['sizes']==h(x/'sizes.csv')
        assert read(x/'build.json')['errors']==0
        sizes=rows(x/'sizes.csv')
        assert [r['uncompressed'] for r in sizes]==[r['uncompressed'] for r in rows(oldcell/'sizes.csv')]
        obs=[r for r in rows(x/'obs.csv') if r['operation']=='q1']
        assert len(obs)==120 and all(r['verified']=='1' for r in obs)
        plan=read(x.parent/'plan.json')
        assert plan['source']==h(R/'stage.json') and all(h(D/file)==sha for file,sha in plan['scripts'].items())
        assert [(int(r['rep']),int(r['probe'])) for r in obs]==[(rep,i) for rep in (-1,0,1,2) for i in range(30)]
        vals=list(map(lambda r:float(r['ms']),obs[30:]))
        diag=rows(x/'q1_diagnostics.csv')
        assert [r['ms'] for r in diag]==[r['ms'] for r in obs]
        stage='first' if old==label else 'repeat'
        paired[stage,cell]=[fmean(vals[i::30]) for i in range(30)]
        summary=dict(label=label,build=stage,cell=cell,bytes=sum(int(r['bytes']) for r in sizes),mean_ms=fmean(vals),sd_ms=stdev(vals),p50_ms=q(vals,.5),p95_ms=q(vals,.95))
        for f in ('read_rows','read_bytes','ReadCompressedBytes','CompressedReadBufferBytes','SelectedMarks','UserTimeMicroseconds'):
            summary[f]=fmean(int(row[f]) for row in diag[30:])
        rowsout.append(summary)
reportdir=R/'replication';reportdir.mkdir()
export(reportdir/'summary.csv',rowsout)
pairwins={s:sum(m<t for m,t in zip(paired[s,'msg128'],paired[s,'typ128'])) for s in ['first','repeat']}
files={str(f.relative_to(R)):h(f) for f in sorted(R.rglob('*')) if f.is_file() and f.parent.name!='replication'}
(reportdir/'VALIDATION.json').write_text(json.dumps(dict(files=files,extra_timed_calls=180,extra_warmups=60,probes=30,message_lower_mean_by_probe=pairwins,summary=rowsout,scripts={p.name:h(p) for p in Path(__file__).parent.glob('*.py')}),indent=2)+'\n')
print(pairwins)
