#!/usr/bin/env python3
"""Derive ver20 uncertainty and reporting-completeness rows from frozen saved results.
No DB, VM, raw-data load, query execution, network, or private literal output.
"""
from pathlib import Path
import argparse,csv,hashlib,itertools,json,math,statistics as st
ROOT=Path(__file__).resolve().parents[2]
R11='results/eab/rev11/20261105_845d8da0/practical/'
R14='results/eab/rev14/20261109_generalization_v1/'
SRC={};SELECTORS=[]
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def read(rel):
 p=ROOT/rel;SRC[rel]=sha(p)
 with p.open(newline='') as f:return [dict(r,_line=i) for i,r in enumerate(csv.DictReader(f),2)]
def select(rows,rel,**selector):
 out=[r for r in rows if all(str(r.get(k))==str(v) for k,v in selector.items())]
 assert out,(rel,selector)
 SELECTORS.append(dict(file=rel,selector=selector,lines=[r['_line'] for r in out]))
 return out
def stat(xs):
 return dict(n=len(xs),mean=st.mean(xs),sample_sd=st.stdev(xs) if len(xs)>1 else 0.,minimum=min(xs),maximum=max(xs))
def percentile(xs,p):
 x=sorted(xs);return x[max(0,math.ceil(p*len(x))-1)]
def fmt(x):return f'{x:.2f}'
def msd(x):return f"{x['mean']:.2f} $\\pm$ {x['sample_sd']:.2f}"
def line(cols):return ' & '.join(cols)+r' \\'+'\n'
def make():
 obs=read(R11+'observations.csv');tables=read(R11+'tables.csv');conc=read(R11+'concurrent.csv');build=read(R11+'build_cells.csv')
 representations=[];patterns=[];decomp=[];primary=[]
 for tag,label in [('ohs21','A (OH)'),('v2r0421','B (Apr 21)')]:
  for scope,setting in [('B16_W24','B16'),('tableB128_W27','B128')]:
   item=dict(tag=tag,setting=setting,scope=scope,views={},patterns={})
   for view in ['req','msg']:
    q1=select(obs,R11+'observations.csv',tag=tag,scope=scope,view=view,mode='warm',query='q1')
    assert len(q1)==250 and all(r['verified']=='1' for r in q1)
    groups={i:[float(r['wall_ms']) for r in q1 if int(r['probe_index'])==i] for i in range(50)}
    assert all(len(x)==5 for x in groups.values())
    targetmeans=[st.mean(v) for v in groups.values()]
    repmeans=[st.mean(float(r['wall_ms']) for r in q1 if int(r['repetition'])==j) for j in range(5)]
    q2={}
    for pat in ['rare','medium','common']:
     rr=select(obs,R11+'observations.csv',tag=tag,scope=scope,view=view,mode='warm',query='q2_'+pat)
     assert len(rr)==5 and all(r['verified']=='1' for r in rr)
     q2[pat]=stat([float(r['wall_ms']) for r in rr])
    item['views'][view]=dict(q1=stat([float(r['wall_ms']) for r in q1]),q1_target_means=stat(targetmeans),q1_repetition_index_means=stat(repmeans),q1_target_mean_IQR=[percentile(targetmeans,.25),percentile(targetmeans,.75)],median_within_target_sample_SD=st.median(st.stdev(v) for v in groups.values()),q2=q2)
   r,m=item['views']['req'],item['views']['msg'];a=m['q1']['mean']-r['q1']['mean'];assert a>0
   alo=m['q1_repetition_index_means']['minimum']-r['q1_repetition_index_means']['maximum'];ahi=m['q1_repetition_index_means']['maximum']-r['q1_repetition_index_means']['minimum'];assert alo>0
   for pat in ['rare','medium','common']:
    rq,mq=r['q2'][pat],m['q2'][pat];b=rq['mean']-mq['mean'];blo=rq['minimum']-mq['maximum'];bhi=rq['maximum']-mq['minimum'];assert blo>0
    item['patterns'][pat]=dict(a_ms=a,b_ms=b,q_percent=100*a/(a+b),observed_component_combination_range_percent=[100*alo/(alo+bhi),100*ahi/(ahi+blo)],a_range=[alo,ahi],b_range=[blo,bhi],combinations=625)
   rb=int(select(tables,R11+'tables.csv',tag=tag,scope=scope,view='req')[0]['bytes']);mb=int(select(tables,R11+'tables.csv',tag=tag,scope=scope,view='msg')[0]['bytes'])
   representations.append(line([label,setting,fmt(rb/mb),msd(r['q1_target_means']),msd(m['q1_target_means']),msd(r['q2']['common']),msd(m['q2']['common']),fmt(item['patterns']['common']['q_percent'])]))
   cells=[]
   for p in ['rare','medium','common']:
    s=item['patterns'][p];lo,hi=s['observed_component_combination_range_percent'];cells.append(f"{s['q_percent']:.2f} [{lo:.2f}, {hi:.2f}]")
   patterns.append(line([label,setting]+cells))
   decomp.append(line([label,setting]+[f"{item['views'][v]['q1_target_mean_IQR'][0]:.2f}--{item['views'][v]['q1_target_mean_IQR'][1]:.2f}" for v in ['req','msg']]+[fmt(item['views'][v]['median_within_target_sample_SD']) for v in ['req','msg']]))
   primary.append(item)
 concurrent=[];conrows=[]
 for tag,label in [('ohs21','A (OH)'),('v2r0421','B (Apr 21)')]:
  for scope,setting in [('default','Default'),('B16_W24','B16'),('tableB128_W27','B128')]:
   cc=dict(tag=tag,scope=scope)
   for view in ['req','msg']:
    rr=select(conc,R11+'concurrent.csv',tag=tag,scope=scope,view=view,threads=1);assert len(rr)==3 and all(r['verified']=='1' and r['errors']=='0' for r in rr)
    cc[view]=dict(ops_per_s=st.median(float(r['ops_per_s']) for r in rr),peak_rss_GiB=st.median(float(r['sampled_peak_rss_B'])/2**30 for r in rr),episodes=3)
   concurrent.append(cc);conrows.append(line([label,setting]+[fmt(cc[v]['ops_per_s']) for v in ['req','msg']]+[fmt(cc[v]['peak_rss_GiB']) for v in ['req','msg']]))
 states=[];staterows=[]
 for tag,label in [('ohs21','A (OH)'),('v2r0421','B (Apr 21)')]:
  for scope,setting in [('default','Default'),('B16_W24','B16'),('tableB128_W27','B128')]:
   for view in ['req','msg']:
    rows=select(build,R11+'build_cells.csv',tag=tag,cfg_name=scope,view=view,key='sess',order='real')
    d={r['state']:r for r in rows};assert set(d)=={'premerge','merged','final'}
    it=dict(tag=tag,setting=setting,view=view,premerge_B=int(d['premerge']['bytes']),background_settled_B=int(d['merged']['bytes']),final_B=int(d['final']['bytes']),settle_s=float(d['merged']['settle_s']),settle_timeout=int(d['merged']['settle_timeout']),optimize_s=float(d['final']['optimize_s']),failed_all=int(d['final']['failed_all']))
    assert not it['failed_all'];states.append(it)
    staterows.append(line([label,setting,view]+[fmt(it[k]/1e6) for k in ['premerge_B','background_settled_B','final_B']]+[fmt(it['optimize_s'])]))
 replay=[];replayrows=[]
 allq=read(R14+'all_query_summaries.csv')
 for cohort,label in [('general_chat','Dialogue'),('tool_trajectories','Tools'),('one_turn_negative','Single-turn'),('oh_anchor','Public OH replay')]:
  cells={}
  for view in ['req','msg']:
   for query,mode in [('q1','warm'),('q1','cold'),('q2_common','warm'),('q2_common','cold')]:
    r=select(allq,R14+'all_query_summaries.csv',cohort=cohort,view=view,key='sess',scope='B16_W16',query=query,mode=mode);assert len(r)==1 and r[0]['verified']=='1'
    cells[f'{view}_{query}_{mode}']=dict(p50_ms=float(r[0]['p50_ms']),p95_ms=float(r[0]['p95_ms']),n=int(r[0]['n']))
  replay.append(dict(cohort=cohort,key='sess',scope='B16_W16',cells=cells))
  replayrows.append(line([label]+[fmt(cells[f'{v}_{q}_{m}']['p50_ms']) for q,m in [('q1','warm'),('q1','cold'),('q2_common','warm'),('q2_common','cold')] for v in ['req','msg']]))
 out={'m20_representation_rows.tex':''.join(representations),'m20_patterns_rows.tex':''.join(patterns),'m20_q1_decomposition_rows.tex':''.join(decomp),'m20_oneclient_rows.tex':''.join(conrows),'m20_buildstates_rows.tex':''.join(staterows),'m20_replay_queries_rows.tex':''.join(replayrows)}
 facts=dict(primary=primary,oneclient=concurrent,build_states=states,replay=replay)
 ledger=dict(status='derived_from_saved_verified_observations',source_sha256=SRC,selectors=SELECTORS,facts=facts,uncertainty_definition={'Q1_SD':'sample SD across50 target means; each target mean averages its5 warm serial repeats','Q2_SD':'sample SD across5 warm repeats of one fixed literal','q_star_range':'Observed minima/maxima of Q1 repetition-index means and Q2 repetitions combined across625 combinations. Descriptive within-run envelope, not bootstrap or confidence interval; fixed targets/server/log/pattern. No artificial pairing of repetition indices across representations.','Q1_loop':'target outer, repetition inner; repetition-index means are not separate time-contiguous runs'},new_measurements=False,cloud=False,private_literals_emitted=False,generator_sha256=sha(Path(__file__)))
 out['m20_sources.json']=json.dumps(ledger,indent=2,ensure_ascii=False)+'\n'
 return out
if __name__=='__main__':
 ap=argparse.ArgumentParser();ap.add_argument('--out',type=Path,default=ROOT/'paper/tables');ap.add_argument('--check',action='store_true');a=ap.parse_args();files=make()
 a.out.mkdir(parents=True,exist_ok=True)
 for n,s in files.items():
  if a.check:assert (a.out/n).read_text()==s,n
  else:(a.out/n).write_text(s)
 print(json.dumps({'status':'passed','files':len(files),'source_hashes':len(SRC),'mode':'check' if a.check else 'write'},indent=2))
