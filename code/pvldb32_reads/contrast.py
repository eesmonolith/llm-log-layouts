"""Summarize retrieval components across sizes and verify steady counters after warmup."""
from pathlib import Path
from collections import defaultdict
import csv, json, sys, statistics as st
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb10_scale'))
from check import records,digest,load,emit
O=ROOT/'results/pvldb32_reads'
D=O/'reads'
REF=ROOT/'results/pvldb31_size'
if not __debug__: raise RuntimeError("Assertions required")
def stats(create):
    q=defaultdict(set)
    verified=0
    totals=defaultdict(list)
    ledger=load(REF/'visits/complete.json')
    for i,n in enumerate(load(D/'plan.json')['visit_order']):
        ref=REF/'visits'/str(i)
        assert digest(ref/'done.json')==ledger[str(i)]
        assert digest(ref/'calls.csv')==load(ref/'done.json')['calls.csv']
        assert digest(D/str(i)/'statements.csv')==load(D/str(i)/'done.json')['statements.csv']
        for r in records(D/str(i)/'statements.csv'):
            if int(r['round'])<=0:continue
            verified+=1
            k=n,r['part'],int(r['probe'])
            q[k].add(tuple(int(r[name]) for name in ['CompressedReadBufferBytes','CompressedReadBufferBlocks','ReadCompressedBytes']))
            totals[n,r['part']].append(int(r['client_sql_ns'])/1e6)
    assert verified==3240 and len(q)==270
    for n in (3,10,30):
        assert all(len(totals[n,p])==360 for p in ('index','body','typed'))
    rows=[]
    for n in (3,10,30):
        a,b,c=[st.mean(totals[n,part]) for part in ('index','body','typed')]
        rows.append(dict(GB=n,probe_statement_pairs=90,stable_after_warmup=sum(len(v)==1 for k,v in q.items() if k[0]==n),
            index_ms=f'{a:.8f}',body_ms=f'{b:.8f}',typed_ms=f'{c:.8f}',body_minus_typed_ms=f'{b-c:.8f}',
            index_and_body_minus_typed_ms=f'{a+b-c:.8f}'))
    emit(O/'contrast.csv',rows,create)
    print('After warm-up:',verified,'SQL statements')
if __name__=='__main__':stats('--create' in sys.argv)
