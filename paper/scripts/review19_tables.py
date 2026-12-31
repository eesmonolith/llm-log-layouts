#!/usr/bin/env python3
"""Derive review19 tables/figure data from saved aggregate results only."""
from __future__ import annotations
import argparse,csv,hashlib,importlib.util,json,re,statistics,sys
from decimal import Decimal,localcontext
from pathlib import Path
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('r16saved',ROOT/'paper/scripts/review16_tables.py');R=importlib.util.module_from_spec(spec);spec.loader.exec_module(R)
D=Decimal
P=R.P
LOGS=[('ohs21','A (OH)'),('v2r0421','B (Apr 21)')]
SETTINGS=[('default','Default'),('B16_W24','B16'),('B16_W27','B16/W128'),('tableB128_W27','B128'),('percol128_W27','Body-only')]
def row(*v):return ' & '.join(map(str,v))+r' \\'
def fmt(v,n=2):return format(v,f'.{n}f')
def med(v):return R.median(v)
def main():
 ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--out',type=Path,default=ROOT/'paper/tables');ap.add_argument('--check',action='store_true');args=ap.parse_args()
 out=args.out.resolve();out.mkdir(parents=True,exist_ok=True)
 assert out!=ROOT/'results'and ROOT/'results'not in out.parents
 if args.check:assert out!=ROOT/'paper/tables'
 src=R.Sources(ROOT);tables={};ledger={};figures={};facts={}
 with localcontext()as ctx:
  ctx.prec=40
  tables['r19_representation_rows.tex']=[];rep=[];tables['r19_request_rows.tex']=[];baseline=[];tables['r19_concurrent_rows.tex']=[];con=[]
  for tag,label in LOGS:
   for scope,setting in SETTINGS:
    cells={}
    for view in ['req','msg']:
     done,dr=src.one(P+'completed.csv',tag=tag,view=view,scope=scope);assert done['verified']=='1'and done['query_rows']=='8'
     cell,cr=src.one(P+'tables.csv',tag=tag,view=view,scope=scope);cells[view]=(cell,cr)
    req,rs=cells['req'];msg,ms=cells['msg'];default,ds=src.one(P+'tables.csv',tag=tag,view='req',scope='default')
    q,qs=src.one(P+'queries.csv',tag=tag,view='req',scope=scope,query='q1',mode='warm');qd,qds=src.one(P+'queries.csv',tag=tag,view='req',scope='default',query='q1',mode='warm');assert q['verified']==qd['verified']=='1'and q['n']==qd['n']=='250'
    nums=[D(req['bytes'])/D(default['bytes']),D(q['p50_ms'])/D(qd['p50_ms']),D(req['merge_tracker_peak_B'])/D(2**30),D(q['p50_ms'])]
    observations=src.select(P+'observations.csv',tag=tag,view='req',scope=scope,query='q1',mode='warm');assert len(observations)==250 and all(c['verified']=='1'for _,c in observations)
    rounds=[]
    for repetition in range(5):
     rr=[c for _,c in observations if c['repetition']==str(repetition)];assert len(rr)==50 and len({c['probe_index']for c in rr})==50
     rounds.append(med([D(c['wall_ms'])for c in rr]))
    assert min(rounds)<=D(q['p50_ms'])+D('.0001')and max(rounds)>=D(q['p50_ms'])-D('.0001')
    oref=src.source(P+'observations.csv',observations,{'tag':tag,'view':'req','scope':scope,'query':'q1','mode':'warm'})
    tables['r19_request_rows.tex'].append(row(label,setting,*[fmt(x)for x in nums]));baseline.append({'tag':tag,'setting':setting,'scope':scope,'stored_bytes_over_default':str(nums[0]),'Q1p50_over_default':str(nums[1]),'peak_merge_GiB':str(nums[2]),'Q1p50_ms':str(nums[3]),'Q1_round_p50_ms':[str(v)for v in rounds],'Q1_round_min_over_default':str(min(rounds)/D(qd['p50_ms'])),'Q1_round_max_over_default':str(max(rounds)/D(qd['p50_ms'])),'sources':[rs,ds,qs,qds,oref]})
    if scope in ['B16_W24','tableB128_W27']:
     means,mrefs=R.means(src,tag,scope);a=means['msg_q1']-means['req_q1'];b=means['req_q2_common']-means['msg_q2_common'];assert a>0 and b>0
     v=[D(req['bytes'])/D(msg['bytes']),means['req_q1'],means['msg_q1'],means['req_q2_common'],means['msg_q2_common'],100*a/(a+b)]
     tables['r19_representation_rows.tex'].append(row(label,setting,*[fmt(x)for x in v]));rep.append({'tag':tag,'scope':scope,'unrounded':[str(x)for x in v],'operation_means_ms':{k:str(x)for k,x in means.items()},'sources':{'tables':[rs,ms],'observations':mrefs}})
    if scope in ['default','B16_W24','tableB128_W27']:
     vals=[];refs=[]
     for view in ['req','msg']:
      c,cf=src.one(P+'concurrent_summary.csv',tag=tag,view=view,scope=scope,threads='32');assert c['episodes']=='3'
      episodes=src.select(P+'concurrent.csv',tag=tag,view=view,scope=scope,threads='32');assert len(episodes)==3 and {r['episode']for _,r in episodes}=={'0','1','2'}and all(r['verified']=='1'and r['errors']=='0'for _,r in episodes)
      assert med([D(r['ops_per_s'])for _,r in episodes])==D(c['ops_per_s_median'])
      assert med([D(r['sampled_peak_rss_B'])for _,r in episodes])==D(c['sampled_peak_rss_B_median'])
      vals.append((D(c['ops_per_s_median']),D(c['sampled_peak_rss_B_median'])/D(2**30)));refs.extend([cf,src.source(P+'concurrent.csv',episodes,{'tag':tag,'view':view,'scope':scope,'threads':'32'})])
     v=[vals[0][0],vals[1][0],vals[0][1],vals[1][1]]
     tables['r19_concurrent_rows.tex'].append(row(label,setting,fmt(v[0],0),fmt(v[1],0),fmt(v[2]),fmt(v[3])));con.append({'tag':tag,'scope':scope,'threads':32,'episodes_per_cell':3,'req_ops_s':str(v[0]),'msg_ops_s':str(v[1]),'req_peakRSS_GiB':str(v[2]),'msg_peakRSS_GiB':str(v[3]),'sources':refs})
  ledger['r19_representation_rows.tex']={'columns':['query log','setting','request/messagebytes','requestQ1meanms','messageQ1meanms','requestQ2commonmeanms','messageQ2commonmeanms','break-even searchcallspercent'],'rows':rep}
  ledger['r19_request_rows.tex']={'columns':['query log','setting','requestbytes/defaultrequest','requestQ1p50/defaultrequestQ1p50','requestpeakmergeGiB','requestQ1p50ms'],'rows':baseline,'display_role':'Figure2 data; standalone rows retained for traceability, no required duplicate table'}
  ledger['r19_concurrent_rows.tex']={'columns':['query log','setting','requestops_s','messageops_s','requestRSSGiB','messageRSSGiB'],'rows':con,'aggregation':'Median of3freshserver episodes with32clients, complete client Q1work included.'}
  figures['RQ2_request_costs']=baseline
  # Replay: express the residual saving as a percentage so single-turn's negative
  # value remains visible at two decimals rather than rounding a ratio to1.00.
  tables['r19_replay_rows.tex']=[];replay=[]
  for x in R.replay_values(src):
   label='Public OH replay'if x['cohort']=='oh_anchor'else x['label'];saving=D(100)*(1-1/x['values'][2]);vals=[x['saving_percent'],x['values'][1],saving]
   tables['r19_replay_rows.tex'].append(row(label,*[fmt(v)for v in vals]));replay.append({'cohort':x['cohort'],'label':label,'requestB16saving_vs_default_percent':str(vals[0]),'requestQ1p50_B16_over_default':str(vals[1]),'messageB16saving_vs_requestB16_percent':str(vals[2]),'B16_request_over_messagebytes_unrounded':str(x['values'][2]),'sources':x['sources']})
  ledger['r19_replay_rows.tex']={'columns':['replaydataset','B16requestbytes saved versus default percent','B16requestQ1p50/default','B16messagebytes saved versus B16request percent'],'rows':replay,'rounding':'All display numbers2decimal; negative message saving correctly shows single-turn disadvantage.'}
  _,support=R.support(src);groups={k:[x for x in support if x['kind']==k]for k in {x['kind']for x in support}}
  tables['r19_range_rows.tex']=[]
  for x in groups['time_range_and_B16_retention']:
   label=dict(LOGS)[x['tag']];tables['r19_range_rows.tex'].append(row(label,*[fmt(D(v))for v in x['timestamp_over_session_Q4b']],*[fmt(D(v),1)for v in x['saving_retained_percent']]))
  ledger['r19_range_rows.tex']={'columns':['query log','timestamp/session latency at0.1percent','timestamp/session latency at10percent','sessionB16savingretainedpercent','timestampB16savingretainedpercent'],'rows':groups['time_range_and_B16_retention']}
  tables['r19_codec_rows.tex']=[]
  for x in groups['external_codec']:
   label='OH'if x['tag']=='ohs21'else'SWE-agent';v=list(map(D,x['values_MB']))
   for state,indices in [('Off',[0,2]),('On',[1,3])]:tables['r19_codec_rows.tex'].append(row(label,state,*[fmt(v[i])for i in indices]))
  ledger['r19_codec_rows.tex']={'columns':['content','LDM','W2MB','W128MB'],'rows':groups['external_codec']}
  tables['r19_invariance_rows.tex']=[]
  for x in groups['permutation_hash']:
   label='Timestamp'if x['key']=='true_ts'else'Insertion order';tables['r19_invariance_rows.tex'].append(row(label,*[fmt(D(v))for v in x['values_MB']],'Same'if x['same_hash']else'Different'))
  ledger['r19_invariance_rows.tex']={'columns':['key','sessionloadMB','timestamploadMB','finalbodyhashcomparison'],'rows':groups['permutation_hash']}
  tables['r19_live_rows.tex']=[row('Request'if x['view']=='req'else'Message',*[fmt(D(v),1)for v in x['values']])for x in groups['live_Aw']]
  ledger['r19_live_rows.tex']={'columns':['table','Default mergeoutput/retainedbytes','B128 mergeoutput/retainedbytes'],'rows':groups['live_Aw'],'aggregation':'Firstlive run;8samplemedian; successful background merges before forcedfullmerge;20MiB/s.'}
  # Seven settings, including the mixed128MiBblock/2MiBwindow treatment.
  tables['r19_sweep_rows.tex']=[];sweep=[]
  for cfg,label in [('B1','B1'),('B4','B4'),('B16','B16'),('B64','B64'),('B128','B128'),('B128w0','B128/W2'),('percol','Body-only')]:
   spreads=[];peaks=[];refs=[]
   for view in ['req','msg']:
    ratios=[];vpeaks=[]
    cells=src.select('results/eab/rev10/e2/e2_final.csv',view=view,key='sess',cfg=cfg);assert len(cells)==5
    for line,c in cells:
     base,br=src.one('results/eab/rev10/e2/e2_final.csv',tag=c['tag'],view=view,key='sess',cfg='B128');assert c['failed_merges']=='0'
     ratios.append(D(c['final_B'])/D(base['final_B']));vpeaks.append(D(c['merge_peak_GiB']));refs.extend([src.source('results/eab/rev10/e2/e2_final.csv',[(line,c)],{'tag':c['tag'],'view':view,'key':'sess','cfg':cfg}),br])
    spreads.append(R.span(ratios));peaks.append(med(vpeaks))
   tables['r19_sweep_rows.tex'].append(row(label,*spreads,*[fmt(x)for x in peaks]));sweep.append({'cfg':cfg,'label':label,'bytes_over_B128_ranges':spreads,'peakmerge_medianGiB':[str(x)for x in peaks],'sources':refs})
  ledger['r19_sweep_rows.tex']={'columns':['setting','requestbytes/B128range','messagebytes/B128range','requestpeakmergeGiBmedian','messagepeakmergeGiBmedian'],'rows':sweep,'aggregation':'Five samples, within-view relativebytes; medianofper-cell successful mergeevent allocationpeaks.'}
  # Existing three-seed extension is request-only and deliberately separate.
  rawcross,cross=R.cross(src);figures['RQ3_interleaving']=cross
  seedpoints=[]
  for tag,label in [('full3g_r4','SWE-agent (3 GB)'),('full10g_v2','SWE-rebench (10 GB)')]:
   for target in [100,400]:
    ratios=[];refs=[];actual=[]
    for seed in [1,2,3]:
     sel={'tag':tag,'view':'req','seed':str(seed),'target_Na':f'{target}.0','cfg_name':'W27','state':'final'}
     t,tr=src.one(R.R12+'e7_resume/e7_cells_slot7.csv',key='time',**sel);s,sr=src.one(R.R12+'e7_resume/e7_cells_slot7.csv',key='sess',**sel)
     assert t['failed_all']==s['failed_all']=='0'and t['input_fingerprint']==s['input_fingerprint']
     ratios.append(D(t['bytes'])/D(s['bytes']));refs.extend([tr,sr]);actual.append(t['mean_active'])
    seedpoints.append({'tag':tag,'label':label,'target_Na':target,'actual_mean_open_sessions':actual,'individual_ratios':[str(v)for v in ratios],'median':str(med(ratios)),'minimum':str(min(ratios)),'maximum':str(max(ratios)),'sources':refs})
  figures['RQ3_seed_extension']=seedpoints
  seedpath='paper/tables/d9_cross_seed_rows.tex'
  seedtext=(ROOT/seedpath).read_text();src.hashes[seedpath]=R.sha(ROOT/seedpath)
  tables['r19_seed_rows.tex']=[l for l in seedtext.splitlines()if l.strip()and not l.startswith('%')]
  ledger['r19_seed_rows.tex']={'source':{'file':seedpath,'sha256':src.hashes[seedpath]},'role':'Request-only3seed ranges atN_a100/400,W128; kept separate from pairedsingle-schedule figure.'}
  # Historical source audit: the fiveExgentic selections differ from the eight
  # principal storage samples and must not be silently relabeled as them.
  prefix=src.select('results/eab/rev6/a0/a0_rates.csv');prefix=[x for x in prefix if x[1]['workload'].startswith('exgentic/')];assert len(prefix)==5
  tables['r19_prefix_rows.tex']=[];pfx=[]
  for line,c in prefix:
   v=100*D(c['mutated_requests'])/D(c['requests']);rewrite=100*D(c['mutated_nonecho_nonint'])/D(c['requests'])
   label=c['workload'].replace('exgentic/','').replace('v2d','v2/').replace('d','v1/',1)if not c['workload'].startswith('exgentic/v2')else c['workload'].replace('exgentic/v2d','v2/')
   tables['r19_prefix_rows.tex'].append(row(label,c['requests'],fmt(v,1),fmt(rewrite,1)));pfx.append({'workload':c['workload'],'requests':int(c['requests']),'prefix_violation_count':int(c['mutated_requests']),'prefix_violation_percent':str(v),'other_changed_history_count':int(c['mutated_nonecho_nonint']),'other_changed_history_percent':str(rewrite),'source':src.source('results/eab/rev6/a0/a0_rates.csv',[(line,c)],{'workload':c['workload']})})
  ledger['r19_prefix_rows.tex']={'columns':['historical source selection','requests','nonappendonlypercent','changedhistoryexcludingecho_interleave_disjointpercent'],'rows':pfx,'scope':'HistoricalfiveExgentic-sourceaudit, not the same five sample sweep or main8 samples.'}
  # Repeated Linux table builds: recompute range from all three raw run files.
  reps=[]
  for i in [1,2,3]:
   n=f'results/eab/linux/rep{i}/results/eab/rev5/blocks/sorted_tuned.csv';rr=src.read(n);assert len(rr)==14;reps.append({tuple(c[k]for k in ['view','N','key','codec','block_MiB']):(line,c,n)for line,c in rr})
  assert set(reps[0])==set(reps[1])==set(reps[2]);spreads=[]
  for key in reps[0]:
   vals=[D(x[key][1]['final_bytes'])for x in reps];spreads.append(100*(max(vals)-min(vals))/med(vals))
  platform=src.read('results/eab/rev10/e2/e2_repro.csv');assert len(platform)==40;rat=[D(c['rev10_B'])/D(c['rev9_B'])for _,c in platform]
  tables['r19_repro_rows.tex']=[row('Linux repeat',14,3,fmt(max(spreads),4),'--'),row('Linux/Mac',40,1,'--',fmt(min(rat),5)+'--'+fmt(max(rat),5))]
  ledger['r19_repro_rows.tex']={'columns':['comparison','configurationpairs_or_configurations','builds_per_platform_configuration','maximum3runrange_over_medianpercent','LinuxoverMacfinalbyteratio'],'Linux_keys':[list(k)for k in reps[0]],'Linux_max_range_percent':str(max(spreads)),'platform_ratio_range':[str(min(rat)),str(max(rat))],'sources':{'Linux':[{'file':f'results/eab/linux/rep{i}/results/eab/rev5/blocks/sorted_tuned.csv','sha256':src.hashes[f'results/eab/linux/rep{i}/results/eab/rev5/blocks/sorted_tuned.csv']}for i in [1,2,3]],'platform':src.source('results/eab/rev10/e2/e2_repro.csv',platform,{})}}
  # Failure has no valid result row; retain the audited failure record explicitly.
  success,sref=src.one('results/eab/rev10/e1b/e1_summary_slot0.csv',tag='v2all',view='req',key='sess',cfg='tuned')
  failurefile='results/eab/rev10/e1b/README.md';failuretext=(ROOT/failurefile).read_text();src.hashes[failurefile]=R.sha(ROOT/failurefile);assert 'code 241'in failuretext and '40.00 GiB'in failuretext and 'No result row exists'in failuretext
  tables['r19_completion_rows.tex']=[row('Unpartitioned','Complete',fmt(D(success['final_bytes'])/D(1000000)),'--'),row('Daily partitions','Failed','--','241')]
  ledger['r19_completion_rows.tex']={'columns':['partitioning','completion','validFINAL_MB','errorcode'],'sources':[sref,{'file':failurefile,'sha256':src.hashes[failurefile]}],'settings':'Joined29,996,366,328canonicalbytes;B128sessionkey;40GiBserverlimit;1runpertreatment. Failedcell nofinalbytesinferred.'}
  # Existing verified headline/sample rows get role labels; all numeric cells stay exact.
  for oldname,newname in [('d16_viewratio_rows.tex','r19_headline_rows.tex'),('f17_sample_rows.tex','r19_sample_rows.tex')]:
   text=(ROOT/'paper/tables'/oldname).read_text();src.hashes['paper/tables/'+oldname]=R.sha(ROOT/'paper/tables'/oldname)
   lines=[]
   for line in text.splitlines():
    if line.startswith('%'):continue
    line=line.replace('OH run 1','A (OH)')
    if line.startswith('Apr 21'):line='B (Apr 21)'+line[len('Apr 21'):]
    lines.append(line)
   tables[newname]=lines;ledger[newname]={'source':{'file':'paper/tables/'+oldname,'sha256':src.hashes['paper/tables/'+oldname]},'numeric_cells_unchanged':True,'query_roles':'A=OH;B=Apr21. Five-sample sweep isFeb24,A(OH),Apr23,B(Apr21),Jan25.'}
  # Production schema summary answers within-keytuning only; noLaminar-reference ratio.
  audit,aledger=R.audit(src);tables['r19_audit_rows.tex']=[]
  for line in audit:
   cells=line.split('\\\\')[0].strip().split(' & ');assert len(cells)==6
   cells=cells[:5];cells[0]=cells[0].replace('(Ref.)','').strip();tables['r19_audit_rows.tex'].append(row(*cells))
  ledger['r19_audit_rows.tex']={'columns':['projects/tables','nativekeypatternsummary','Default_MB_range','bodyonlyB128_MB_range','Default_over_bodyonlyB128_range'],'rows':aledger,'removed_display':'Tuned/Laminarreference comparison; underlyingvalues preserved in priorledger.'}
  facts['query_roles']={'A':'OpenHands evaluation run1','B':'Exgenticv2 Apr21 recordedday;fixedseedselected;botharepairedquerylogs'}
  facts['body_only_Q1p50ms']=[{'tag':x['tag'],'setting':x['setting'],'Q1p50_ms':x['Q1p50_ms']}for x in baseline if x['setting']in ['B128','Body-only']]
  facts['external_LDM_SWE_shortwindow_growth_ratio']=str(D(groups['external_codec'][1]['values_MB'][1])/D(groups['external_codec'][1]['values_MB'][0]))
  facts['prefix_audit_scope']=ledger['r19_prefix_rows.tex']['scope'];facts['n_a_definition']='mean number of started-but-unfinished sessions seen by a request'
  facts['session_load_W2_missing']='Bulk/session-order W2 measured cells absent; no interpolation/extrapolation. PairedtrendfigureusesonlyNa25/100/400.'
  facts['ZSTD_3_27']='Level3;27islog2byteswindowsize,2**27bytes=128MiB;theconfiguredlargewindowalsoenablesLDMperreplayharness.'
  facts['Q1_errorbars']='Point:pooled250verifiedwarmQ1-observationp50fromsummary. Bars:minimum/maximumof5within-runrepetition-roundp50s(eachsame50probetargets), dividedbythesamelogDefaultpooledp50. Descriptivevariation,notindependentrunCI.'
 for name,lines in tables.items():
  text='% generated by paper/scripts/review19_tables.py; saved aggregate data only\n'+'\n'.join(lines)+'\n'
  if args.check:assert (ROOT/'paper/tables'/name).read_text()==text,name
  (out/name).write_text(text)
 report={'status':'passed','source_sha256':src.hashes,'tables':ledger,'figure_data':figures,'facts':facts,'new_measurements':False,'cloud':False,'public_update':False,'generator_sha256':R.sha(Path(__file__))}
 for n,h in src.hashes.items():assert R.sha(ROOT/n)==h,n
 (out/'r19_sources.json').write_text(json.dumps(report,indent=2,ensure_ascii=False)+'\n')
 print(json.dumps({'status':'passed','tables':{n:len(v)for n,v in tables.items()},'source_files':len(src.hashes),'new_measurements':False},indent=2))
if __name__=='__main__':main()
