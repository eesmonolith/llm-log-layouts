"""Read-only, dependency-free verification of archived regressions and profiles."""
from pathlib import Path
import argparse, csv, json, hashlib, math, statistics
code=Path(__file__).resolve().parent
root=code.parents[1]
def read(p):
    with p.open() as f:return list(csv.DictReader(f))
def sha(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def eq(a,b):
    assert math.isclose(float(a),float(b),rel_tol=1e-9,abs_tol=1e-8),(a,b)
def check_model(rows,fields,y,coefficients,test,expected):
    # Check optimality by gradient signs on the nonnegative orthant, without SciPy.
    beta=json.loads(coefficients)
    def pred(row):return sum(float(row[k])*v for k,v in beta.items())
    for k,b in beta.items():
        assert b>=0 and k in fields
        slope=sum(float(r[k])*(pred(r)-float(r[y])) for r in rows)
        assert slope>=-1e-6 and (not b or abs(slope)<1e-6),(slope,k,b)
    eq(pred(test),expected)
def main(d,full=False,require_stages=False):
    j=lambda f:json.loads((d/f).read_text())
    a=j('AUDIT.json')
    for k,v in a['files'].items():assert sha(d/k)==v,k
    # Two public utilities have redactions. Keep the historical ledger intact.
    public_digests={'code/eab/common.py': 'c2eda12838f7de4d3ea44f4ff1c70dd113901872e7aed5374da886db4588aff6', 'code/eab_rev14/matrix.py': '53b01278f2ba6282725ae338240390e2d740a68884e9448ada1f8cfdb44fdfdb'}
    groups=[a['inputs'],j('VALIDATION.json')['source_hashes'],j('index_check.json')['inputs'],j('profile_with_layout.json')['inputs']]
    omitted=set()
    if full:groups.append(j('input_hashes.json'))
    for group in groups:
        for k,v in group.items():
            assert len(v)==64 and int(v,16)>=0
            if k.startswith('processed/') and not (root/k).exists() and not require_stages:
                omitted.add(k)
                continue
            digest=sha(root/k)
            assert digest==v or digest==public_digests.get(k),k
    if full:
        pub=root/'supplement/data'
        csvs=list(pub.glob('S16_*.csv'))
        assert len(csvs)==9
        for p in csvs:assert read(p)==read(d/p.name[4:]),p.name
        for name in ('SYMMETRIC','SINGLE_TURN'):
            assert read(pub/f'S10_{name}.csv')==read(root/f'results/pvldb_symmetric/20261227/{name}.csv')
    if omitted: print(len(omitted),'undistributed stage files not checked. Use --require-stages after local staging.')
    grid=read(root/'results/pvldb_symmetric/20261227/SYMMETRIC.csv')
    single,=read(root/'results/pvldb_symmetric/20261227/SINGLE_TURN.csv')
    current=read(d/'comparison.csv')
    assert len(current)==9
    features=read(d/'features.csv')
    models=read(d/'folds.csv')
    assert len(models)==a['verified']
    fields=['one','reuse','reused_KiB','sessions','new']
    for row in models:
        r=[x for x in grid if x['level']==row['level']]
        assert len(r)==8
        for ob,f in zip(r,features[:8],strict=True):
            assert ob['sample']==f['sample']
            q=int(f['requests'])
            assert q==int(ob['requests'])
            ob.update(one=1,reuse=int(f['reuse'])/q,reused_KiB=int(f['reused_B'])/(q*1024),
                       sessions=int(f['sessions'])/q,new=int(f['new'])/q,
                       repeat=int(ob['repeats_B'])/q,index=int(ob['request_index_B'])/q,
                       sequence=int(ob['repeat_seq_B'])/q,wide_index=int(ob['wide_request_index_B'])/q)
        heldout=dict(sample=single['sample'],one=1,reuse=0,reused_KiB=0,new=2,sessions=1,
                     repeat=0,index=int(single['index_B'])/int(single['requests']))
        test,=[x for x in r+[heldout] if x['sample']==row['sample']]
        train=[x for x in r if x['sample']!=row['sample']]
        assert row['trained_on'].split('|')==[x['sample'] for x in train]
        eq(row['actual'],test[row['target']])
        check_model(train,fields,row['target'],row['weights'],test,row['pred'])
        eq(abs(float(row['pred'])-float(row['actual'])),row['abs_err'])
    for t in read(d/'scores.csv'):
        rows=[float(m['abs_err']) for m in models if m['evaluation']=='loo' and all(m[k]==t[k] for k in ['level','target','model'])]
        assert len(rows)==8
        eq(statistics.mean(rows),t['mae'])
        eq(max(rows),t['max_abs_err'])
    for ob in current:ob['base']=1
    for item in read(d/'sensitivity.csv'):
        test,=[x for x in current if x['sample']==item['sample']]
        train=[x for x in current[:8] if x['sample']!=item['sample']]
        check_model(train,['base','repeats_per_request','repeated_KiB_per_request','nonprefix_fraction'],
                    item['target']+'_measured',item['coefficients'],test,item['pred'])
    prof=read(d/'profile_with_layout.csv')
    for p in prof:
        residual=[int(r['idx_B'])-int(r['proxy_B']) for r in prof[:8] if r['sample']!=p['sample']]
        eq(statistics.median(residual),p['median_offset_B'])
        eq((int(p['proxy_B'])+statistics.median(residual))/int(p['requests']),p['pred'])
        eq(int(p['idx_B'])/int(p['requests']),p['actual'])
        eq(abs(float(p['pred'])-float(p['actual'])),p['abs_err'])
    for k,rows in [('loo',prof[:8]),('replay',prof[8:])]:
        eq(statistics.mean(float(r['abs_err']) for r in rows),j('profile_with_layout.json')['metrics'][k]['abs_err'])
    rerr=[float(r['repeat_nnls'])-float(r['repeat_measured']) for r in current[:8]]
    serr=[float(r['seq_nnls'])-float(r['seq_measured']) for r in current[:8]]
    print('Verified',len(models),'model rows,',a['sensitivity'],'sensitivity rows and',len(prof),'profiles')
    print('Sign agreement of repeat and sequence errors:',sum(x*y>0 for x,y in zip(rerr,serr)),'of 8')
    print('MAE of difference in errors (B/request):',statistics.mean(abs(x-y) for x,y in zip(rerr,serr)))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('output',type=Path)
    p.add_argument('--with-inputs',action='store_true')
    p.add_argument('--require-stages',action='store_true',help='also require the original staged inputs')
    opts=p.parse_args()
    main(opts.output,opts.with_inputs or opts.require_stages,opts.require_stages)
