"""Audit the two models and produce the sample-level synthesis."""
import argparse,csv,json,math,statistics,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import numpy as np
from model import evaluate,sha,root,read,write,code
from count import names,stage

def audit(dest):
    checks=[json.loads((dest/f).read_text()) for f in ['VALIDATION.json','index_check.json','profile_with_layout.json']]
    inputs=json.loads((dest/'input_hashes.json').read_text())
    for group in [inputs,checks[0]['source_hashes'],checks[1]['inputs'],checks[2]['inputs']]:
        for k,v in group.items():
            assert sha(root/k)==v,k
    for k,v in checks[0]['output_hashes'].items():
        assert sha(dest/k)==v
    assert sha(dest/'index_profile.csv')==checks[1]['output_sha256']
    assert sha(dest/'profile_with_layout.csv')==checks[2]['output_sha256']
    assert sha(dest/'index_check.json')==checks[2]['base']
    x=read(dest/'features.csv')
    f=read(dest/'level3.csv')
    fold=read(dest/'folds.csv')
    d=read(dest/'profile_with_layout.csv')
    i=read(dest/'index_profile.csv')
    for r in fold:
        n=r['sample']
        test=f[names.index(n)]
        pred=sum(v*float(test[k]) for k,v in json.loads(r['weights']).items())
        assert math.isclose(pred,float(r['pred']),abs_tol=1e-10)
        assert math.isclose(abs(pred-float(r['actual'])),float(r['abs_err']),abs_tol=1e-10)
        assert n not in set(r['trained_on'].split('|'))
    for a,b in zip(d,i,strict=True):
        assert a['sample']==b['sample']
        residual=[int(t['idx_B'])-int(t['proxy_B']) for t in i[:8] if t['sample']!=a['sample']]
        assert float(a['median_offset_B'])==statistics.median(residual)
        assert int(a['proxy_B'])==int(a['layout_ts_B'])+sum(int(b[s+'_B']) for s in ('session','turn','event','token','refs'))
        assert math.isclose(float(a['pred']), (int(a['proxy_B'])+statistics.median(residual))/int(a['requests']))
        assert int(a['shuffled_refs_B'])>int(a['ordered_refs_B'])
    table=[]
    sources={}
    for row,p,idx,raw,n in zip(x,f,d[:9],i[:9],names,strict=True):
        assert row['sample']==p['sample']==idx['sample']==raw['sample']==n
        assert float(p['index_actual'])==float(idx['actual'])
        repeats=int(row['reuse'])
        q=int(row['requests'])
        if n!=names[-1]:
            src=stage(n)/'subset_stats.json'
            sources[str(src.relative_to(root))]=sha(src)
            s=json.loads(src.read_text())
            assert s['requests']==q and s['context_occurrences']==repeats+int(row['new']) and s['sessions']==int(row['sessions'])
            edit=s['mutated_requests']/q
        else:
            assert int(row['sessions'])==q
            edit=0
        table.append(dict(sample=n,requests=q,
                          repeats_per_request=repeats/q,
                          repeated_KiB_per_request=int(row['reused_B'])/(q*1024),
                          repeated_mean_B=int(row['reused_B'])/repeats if repeats else '',
                          nonprefix_fraction=edit,
                          repeat_measured=float(p['repeat_actual']),repeat_nnls=float(p['repeat_pred']),
                          seq_measured=p['sequence_actual'],seq_nnls=p['sequence_pred'],
                          index_measured=float(idx['actual']),index_profile=float(idx['pred']),
                          index_nnls=float(p['index_pred']),
                          index_reference_array_B_per_request=int(raw['refs_B'])/q,
                          index_shuffled_array_B_per_request=int(raw['shuffle_B'])/q,
                          wide_index_measured=p['wide_index_actual'],wide_index_nnls=p['wide_index_pred'],
                          repeat_per_reuse=float(p['repeat_actual'])*q/repeats if repeats else '',
                          index_per_reuse=float(idx['actual'])*q/repeats if repeats else ''))
    write(dest/'comparison.csv',table)
    folds=[]
    summary={}
    for y in ['repeat','index']:
        Y=np.array([r[y+'_measured'] for r in table])
        cols=['repeats_per_request','repeated_KiB_per_request']
        for edit in [False,True]:
            fields=cols+(['nonprefix_fraction'] if edit else [])
            X=np.array([[r[k] for k in fields] for r in table])
            if y=='index':
                fields=['base']+fields
                X=np.column_stack((np.ones(len(X)),X))
            err=[]
            for j in range(9):
                train=[i for i in range(8) if i!=j]
                pred,b=evaluate(X[train],Y[train],X[j])
                if y=='repeat' and not edit:
                    assert math.isclose(pred,table[j]['repeat_nnls'])
                folds.append(dict(sample=names[j],target=y,include_edit=edit,actual=Y[j],pred=pred,
                                  abs_err=abs(Y[j]-pred),coefficients=json.dumps(dict(zip(fields,b)))))
                err.append(abs(Y[j]-pred))
            summary[y+('_edited' if edit else '_reuse_length')]=dict(mae=statistics.mean(err[:8]),single_abs=err[-1])
    write(dest/'sensitivity.csv',folds)
    summary['per_repeat']={k:[min(r[k] for r in table[:8]),max(r[k] for r in table[:8])] for k in ['repeat_per_reuse','index_per_reuse']}
    summary['min_shuffle']=min(float(r['shuffle_B'])/float(r['refs_B']) for r in i[:8])
    summary['max_shuffle']=max(float(r['shuffle_B'])/float(r['refs_B']) for r in i[:8])
    summary['wins_repeat_vs_mean']=sum(float(t['abs_err'])<float(z['abs_err']) for t,z in zip(
        [r for r in fold if r['model']=='joint' and r['level']=='3' and r['target']=='repeat' and r['evaluation']=='loo'],
        [r for r in fold if r['model']=='mean' and r['level']=='3' and r['target']=='repeat' and r['evaluation']=='loo'],strict=True))
    print(summary)
    sources[str(Path(__file__).resolve().relative_to(root))]=sha(Path(__file__))
    sources[str((code/'secondary_plan.md').relative_to(root))]=sha(code/'secondary_plan.md')
    files={p.name:sha(p) for p in dest.iterdir() if p.is_file()}
    with (dest/'AUDIT.json').open('x') as s:
        json.dump(dict(summary=summary,inputs=sources,files=files,verified=len(fold),profiles=len(d),sensitivity=len(folds)),s,indent=2)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('output',type=Path)
    audit(p.parse_args().output)
