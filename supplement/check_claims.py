"""Check revised headline quantities from the sibling aggregate files, without source logs."""
import csv, hashlib, json, math
from pathlib import Path
from statistics import mean
base=Path(__file__).resolve().parent
ledger=json.loads((base/'REBUILD.json').read_text())
def check(value, desc):
    if not value: raise ValueError(desc)
def rows(key):
    with (base/'data'/(key+'.csv')).open(encoding='utf-8',newline='') as f:
        return list(csv.DictReader(f))
def ratio(r,num,den):
    return 100*int(r[num])/int(r[den])
for k,record in ledger['csv_outputs'].items():
    b=(base/'data'/(k+'.csv')).read_bytes()
    check(hashlib.sha256(b).hexdigest()==record['sha256'] and len(rows(k))==record['rows'],k)
check(hashlib.sha256((base/'SUPPLEMENT.md').read_bytes()).hexdigest()==ledger['supplement_sha256'],'supplement')
original=[r for r in rows('S1_matched_paired_bytes') if r['sample']!='v2all']
check(len(original)==8,'n=8')
rates=[100*(1-int(r['B128_messages_B'])/int(r['B128_requests_B'])) for r in original]
check((round(min(rates),1),round(max(rates),1))==(10.7,38.8),'B128 saving')
check(sum(int(r['B128_requests_B'])<int(r['default_messages_B']) for r in original)==6,'one-sided tuning')
sym=rows('S10_SYMMETRIC')
check(len(sym)==24 and all(int(r['repeats_B'])>int(r['wide_request_index_B']) and ratio(r,'repeat_seq_B','repeats_B')>50 for r in sym),'24 Wide tests')
sequence_ratios=[int(r['repeat_seq_B'])/int(r['wide_request_index_B']) for r in sym]
check([round(f(sequence_ratios),2) for f in (min,max)]==[2.47,14.15],'Wide sequence savings relative to index')
a=rows('S10c_ATTRIBUTION')
check(len(a)==8 and sum(ratio(r,'repeat_seq_B','net_B')<50 for r in a)==6,'net share')
paths=rows('S9_ORDER_SENSITIVITY')
for r in a:
    check(sum(int(r[k+'_B']) for k in ('frame','window','repeats','other','index'))==int(r['net_B']),r['sample'])
    group=[u for u in paths if u['sample']==r['sample']]
    check(len(group)==6,r['sample'])
    for measure,stem in [('reset_B','body_frame'),('repeats_B','body_repeats')]:
        v=[100*int(x[measure])/int(r['request_B']) for x in group]
        for f in (min,max):
            check(math.isclose(f(v),float(r[stem+'_'+f.__name__+'_pp'])),r['sample'])
obs=rows('S2b_ORDER')
check(len(obs)==8 and sum(float(r['saving_insertion_pct'])>float(r['saving_session_pct']) for r in obs)==7,'observed keys')
comp={r['cell']:r for r in rows('S15_summary')}
check(len(comp)==6,'scale cells')
check([round(float(comp[k]['q2_mean_ms']),2) for k in ('typ128','msg128')]==[1074.04,150.27],'search')
check(round(100*(1-int(comp['msg128']['bytes'])/int(comp['typ128']['bytes'])),1)==22.4,'typed saving')
for k,expected in [('128',True),('16',False)]:
    check((float(comp['msg'+k]['q1_mean_ms'])<float(comp['typ'+k]['q1_mean_ms']))==expected,'retrieval')
for key,(saving,crossing) in {'typ16':(37.6,1.49),'req16':(41.7,.19),'typ128':(22.4,None),'req128':(25.7,.32)}.items():
    req=comp[key]
    msg=comp['msg'+req['B']]
    extra=float(msg['q1_mean_ms'])-float(req['q1_mean_ms'])
    saved=float(req['q2_mean_ms'])-float(msg['q2_mean_ms'])
    check(round(100*(1-int(msg['bytes'])/int(req['bytes'])),1)==saving,key)
    check(saved>0 and (round(100*extra/(extra+saved),2) if extra>0 else None)==crossing,key)
filters={r['layout']:r for r in rows('S12h_STORAGE') if r['filter_KiB']=='16'}
check([round(int(filters[k]['isolated_total_B'])/1e6,2) for k in ('msg','typ')]==[17.15,9.91],'filter totals')
four=[r for r in rows('S13_ratios') if int(r['clients'])==4]
check(len(four)==7 and all(r['winner_by_mean_ratio']==r['predicted'] for r in four),'rare 4-client ratios')
import sys
sys.path.insert(0, str(base))
import controls
for rel, key in [('data/controls.json','controls'),('controls.py','controls_code'),('figures/fig_s2_interleaving.pdf','figure_s2')]:
    check(hashlib.sha256((base/rel).read_bytes()).hexdigest()==ledger[key+'_sha256'],rel)
stored=json.loads((base/'data/controls.json').read_text())
test=controls.compute(base)
test.update(controls.thresholds(base,stored['vm']))
check(all(stored[k]==v for k,v in test.items()),'sensitivity, growth and thresholds')
check(all(' '.join(map(str,row)) in (base/'SUPPLEMENT.md').read_text().replace(' | ',' ')
          for key in ('model','growth','deletion','mixed','rounds') for row in test[key]),'display agreement')
print('Verified' ,len(ledger['csv_outputs']),'CSV files and the storage, order, scale, filter and replay checks.')
