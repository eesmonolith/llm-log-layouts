"""Post-hoc leave-one-sample-out prediction from session-local message counts."""
import argparse, csv, hashlib, json, sys, statistics, platform
from pathlib import Path
import numpy as np
import scipy, scipy.optimize
import pyarrow

code=Path(__file__).resolve().parent
root=code.parents[1]
symmetric=root/'results/pvldb_symmetric/20261227'
single='single_turn_replay'
target_columns=dict(repeat='repeats_B',sequence='repeat_seq_B',index='request_index_B',wide_index='wide_request_index_B')

def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()
def read(p):
    with p.open() as f:
        return list(csv.DictReader(f))
def write(p,rows):
    with p.open('x') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
def evaluate(X,y,x):
    # NNLS with a per-column scale for stability. Check the KKT conditions.
    scale=np.linalg.norm(X,axis=0)
    assert (scale>0).all()
    A=X/scale
    b,_=scipy.optimize.nnls(A,y)
    gradient=A.T@(A@b-y)
    assert (b>=0).all() and gradient.min()>-1e-8 and max(abs(gradient*b))<1e-7
    weights=b/scale
    return float(x@weights),weights.tolist()
def main(dest):
    plan=json.loads((code/'plan.json').read_text())
    sym=read(symmetric/'SYMMETRIC.csv')
    single_row,=read(symmetric/'SINGLE_TURN.csv')
    F=read(dest/'features.csv')
    assert F[-1]['sample']==single and len(F)==9
    design={}
    for f in F:
        n=int(f['requests'])
        design[f['sample']]=dict(one=1.,sessions=int(f['sessions'])/n,new=int(f['new'])/n,
            reuse=int(f['reuse'])/n,reused_KiB=int(f['reused_B'])/(1024*n))
    assert len(design)==9
    assert sum(int(f['requests']) for f in F[:-1])==83279
    assert sum(int(f['canonical_B']) for f in F[:-1])==10667001454
    assert single_row['requests']==F[-1]['requests']
    assert design[single]['reuse']==design[single]['reused_KiB']==0
    if (dest/'plan_timestamp.txt').exists():
        assert sha(code/'plan.json') in (dest/'plan_timestamp.txt').read_text()
    detail=[]
    summary=[]
    all_fit=[]
    for level in (3,9,19):
        rows=[r for r in sym if int(r['level'])==level]
        assert len(rows)==8 and [r['sample'] for r in rows]==list(design)[:-1]
        assert all(r['requests']==f['requests'] for r,f in zip(rows,F))
        for target,key in target_columns.items():
            family='repeat' if target in ('repeat','sequence') else 'index'
            # Zero repeat follows from message identities. No single-turn Wide index target.
            extra=level==3 and target in ('repeat','index')
            y=np.array([int(r[key])/int(r['requests']) for r in rows])
            test_single=int(single_row['index_B'])/int(single_row['requests']) if target=='index' else 0.
            for model,cols in plan['models'][family].items():
                X=np.array([[d[k] for k in cols] for d in design.values()])
                errs=[]
                for i in range(8+int(extra)):
                    train=[j for j in range(8) if j!=i]
                    assert i not in train
                    pred,weights=evaluate(X[train],y[train],X[i])
                    if model=='mean':
                        assert abs(pred-statistics.mean(y[train]))<1e-10
                    actual=float(y[i]) if i<8 else test_single
                    if i<8:
                        errs.append(abs(actual-pred))
                    detail.append(dict(level=level,sample=list(design)[i],target=target,model=model,
                        evaluation='loo' if i<8 else 'single',actual=actual,pred=pred,err=pred-actual,abs_err=abs(actual-pred),
                        trained_on='|'.join(list(design)[j] for j in train),
                        weights=json.dumps(dict(zip(cols,weights)),sort_keys=True)))
                assert len(errs)==8
                summary.append(dict(level=level,target=target,model=model,n=8,mae=statistics.mean(errs),
                    max_abs_err=max(errs),single_abs_err=abs(test_single-pred) if extra else ''))
                _,b=evaluate(X[:8],y,X[-1])
                all_fit.append(dict(level=level,target=target,model=model,coefficients=json.dumps(dict(zip(cols,b)),sort_keys=True)))
    write(dest/'folds.csv',detail)
    write(dest/'scores.csv',summary)
    write(dest/'all_fit.csv',all_fit)
    draft=[]
    for f in F:
        name=f['sample']
        row=dict(sample=name,**design[name])
        for target in target_columns:
            pairs=[x for x in detail if x['sample']==name and x['target']==target and x['model']=='joint' and x['level']==3]
            if not pairs:
                assert name==single and target in ('sequence','wide_index')
                for k in ('actual','pred'):row[target+'_'+k]=''
                continue
            one,=pairs
            for k in ('actual','pred'):row[target+'_'+k]=one[k]
        draft.append(row)
    write(dest/'level3.csv',draft)
    manifest=dict(python=sys.version,system=platform.platform(),numpy=np.__version__,scipy=scipy.__version__,arrow=pyarrow.__version__,
        seeds=None,source_hashes={str(f.relative_to(root)):sha(f) for f in [symmetric/'SYMMETRIC.csv', symmetric/'SINGLE_TURN.csv',code/'model.py',code/'count.py',code/'plan.json',root/'code/pvldb_mechanism/measure_serializations.py',root/'code/eab/common.py',root/'code/k1/model.py']},
        output_hashes={f.name:sha(f) for f in [dest/'features.csv',dest/'input_hashes.json',dest/'folds.csv',dest/'scores.csv',dest/'all_fit.csv',dest/'level3.csv']},
        samples=8,heldout_replay=1,levels=[3,9,19],fold_rows=len(detail),kkt=True,units='B/request')
    with (dest/'VALIDATION.json').open('x') as f:json.dump(manifest,f,indent=2)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('output',type=Path)
    main(p.parse_args().output)
