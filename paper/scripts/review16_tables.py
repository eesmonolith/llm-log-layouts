#!/usr/bin/env python3
"""Derive review-16 displays from saved verified measurements only.

No benchmark, database, VM, cloud, download, or publication action is performed.
Arithmetic means are recomputed from verified per-operation observations; the
serial Q1/Q2 mix is an additive model, not a measured mixed-workload benchmark.
"""
from __future__ import annotations
import argparse,csv,hashlib,importlib.util,json,math,statistics,sys
from collections import defaultdict
from decimal import Decimal,localcontext
from pathlib import Path
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parents[2]
P='results/eab/rev11/20261105_845d8da0/practical/'
R12='results/eab/rev12/20261105_night_abeb28/'
R13='results/eab/rev13/20261106_night_722424/'
R14='results/eab/rev14/20261109_generalization_v1/'
TAGS=[('ohs21','OH'),('v2r0421',r'Apr 21$^r$')]
SETTINGS=[('default','Default'),('B16_W24','B16'),('tableB128_W27','B128')]
REPLAYS=[('general_chat','Dialogue'),('tool_trajectories','Tools'),('one_turn_negative','Single-turn'),('oh_anchor','OH replay')]
D=Decimal

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def require(c,m):
 if not c:raise ValueError(m)
def f(v,n=2):return format(v,f'.{n}f')
def span(values,n=2):
 a,b=min(values),max(values)
 return f(a,n) if f(a,n)==f(b,n) else f(a,n)+'--'+f(b,n)
def median(values):
 s=sorted(values);k=len(s)//2
 return s[k] if len(s)%2 else (s[k-1]+s[k])/2

def line_ranges(lines):
 out=[]
 for x in sorted(lines):
  if out and x==out[-1][1]+1:out[-1][1]=x
  else:out.append([x,x])
 return out
class Sources:
 def __init__(self,root):self.root=root;self.rows={};self.hashes={}
 def read(self,name):
  if name not in self.rows:
   p=self.root/name;self.hashes[name]=sha(p)
   with p.open(newline='')as stream:self.rows[name]=list(enumerate(csv.DictReader(stream),2))
  return self.rows[name]
 def select(self,name,**selector):
  return [(line,row) for line,row in self.read(name) if all(row.get(k)==str(v) for k,v in selector.items())]
 def source(self,name,rows,selector):return {'file':name,'sha256':self.hashes[name],'line_ranges':line_ranges([x[0]for x in rows]),'row_count':len(rows),'selector':selector}
 def one(self,name,**selector):
  rows=self.select(name,**selector);require(len(rows)==1,f'Expected one row {name} {selector}; got {len(rows)}')
  return rows[0][1],{'file':name,'line':rows[0][0],'sha256':self.hashes[name],'selector':selector}

def means(src,tag,scope):
 vals={};refs={}
 for view in ['req','msg']:
  for query,n in [('q1',250),('q2_common',5)]:
   sel={'tag':tag,'view':view,'scope':scope,'query':query,'mode':'warm'}
   rows=src.select(P+'observations.csv',**sel)
   require(len(rows)==n and all(r['verified']=='1'for _,r in rows),'Unexpected/invalid raw observations')
   key=view+'_'+query;vals[key]=sum(D(r['wall_ms'])for _,r in rows)/D(n);refs[key]=src.source(P+'observations.csv',rows,sel)
 return vals,refs

def decision(src):
 rows=[];ledger=[]
 for tag,label in TAGS:
  for scope,setting in SETTINGS:
   vals,refs=means(src,tag,scope)
   for view in ['req','msg']:
    complete,_=src.one(P+'completed.csv',tag=tag,view=view,scope=scope)
    require(complete['verified']=='1'and complete['query_rows']=='8','Incomplete practical cell')
   r,rs=src.one(P+'tables.csv',tag=tag,view='req',scope=scope)
   m,ms=src.one(P+'tables.csv',tag=tag,view='msg',scope=scope)
   delta1=vals['msg_q1']-vals['req_q1'];delta2=vals['req_q2_common']-vals['msg_q2_common']
   require(delta1>0 and delta2>0,'Expected opposite pure-operation ranking')
   qstar=delta1/(delta1+delta2)
   nums=[D(r['bytes'])/D(m['bytes']),vals['req_q1']/vals['msg_q1'],vals['req_q2_common']/vals['msg_q2_common'],100*qstar]
   rows.append(' & '.join([label,setting,*[f(x)for x in nums]])+r' \\')
   ledger.append({'tag':tag,'scope':scope,'means_ms':{k:str(v)for k,v in vals.items()},'q_search_fraction_crossing':str(qstar),'q_search_percent_crossing':str(100*qstar),'formatted':[f(x)for x in nums],'sources':{'observations':refs,'storage':[rs,ms]},'formula':'q*=(M1-R1)/[(M1-R1)+(R2-M2)]; T_v(q)=(1-q)*mean_Q1_v+q*mean_Q2common_v','limits':'Measured pure-operation means. Additive serial-cost model, not mixed execution, throughput, SLA, CI or independent-workload inference.'})
 return rows,ledger

def audit(src):
 spec=importlib.util.spec_from_file_location('display15_saved',src.root/'paper/scripts/display15_tables.py');mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
 mod.AUDIT_GROUPS=[('Time-based mappings','four mapped keys',['otel_traces','otel_logs','helicone','litellm']),('Langfuse obs.','tenant, day, random',['lf_obs']),('Langfuse events','tenant, min., trace hash',['lf_events']),('Opik spans','tenant, trace',['opik_spans']),('Laminar spans (Ref.)','tenant, trace',['laminar_spans'])]
 return mod.derive_audit(src)

def replay_values(src):
 vals=[]
 for tag,label in REPLAYS:
  effect,es=src.one(R14+'practical_effects.csv',cohort=tag,view='req',key='sess')
  r,rs=src.one(R14+tag+'/cells.csv',cohort=tag,view='req',key='sess',cfg_name='B16_W16',state='final')
  m,ms=src.one(R14+tag+'/cells.csv',cohort=tag,view='msg',key='sess',cfg_name='B16_W16',state='final')
  require(r['failed_all']==m['failed_all']=='0','Replay merge failure')
  qdef,qd=src.one(R14+'all_query_summaries.csv',cohort=tag,view='req',key='sess',scope='default',query='q1',mode='warm')
  qb16,qb=src.one(R14+'all_query_summaries.csv',cohort=tag,view='req',key='sess',scope='B16_W16',query='q1',mode='warm')
  require(qdef['verified']==qb16['verified']=='1'and qdef['n']==qb16['n']=='100','Replay query invalid')
  nums=[D(effect['B16_W16_B'])/D(effect['default_B']),D(qb16['p50_ms'])/D(qdef['p50_ms']),D(r['bytes'])/D(m['bytes'])]
  require(int(effect['B16_W16_B'])==int(r['bytes']),'Replay storage effect mismatch')
  vals.append({'cohort':tag,'label':label,'values':nums,'saving_percent':100*(1-nums[0]),'sources':[es,rs,ms,qd,qb]})
 return vals

def support(src):
 rows=[];ledger=[]
 def group(title,heads):
  rows.extend([r'\midrule',r'\multicolumn{3}{@{}l}{'+title+r'} \\', ' & '.join(heads)+r' \\'])
 def add(cells,item):rows.append(' & '.join(cells)+r' \\');ledger.append(item)
 group('(a) External level-3 Zstandard; independent 128 MiB frames, decimal MB',['Content','W2: LDM off / on','W128: LDM off / on'])
 for tag,label in [('ohs21','OH'),('full3g_r4','SWE-agent')]:
  entries=[src.one(R12+'codec/cells.csv',tag=tag,config=c)for c in ['W21_ldm0','W21_ldm1','W27_ldm0','W27_ldm1']]
  for x,_ in entries:require(x['verified']==x['paper_eligible']=='1'and x['input_sha256']==x['decode_sha256'],'Codec verification')
  require(len({x['input_sha256']for x,_ in entries})==1,'Codec input mismatch')
  nums=[D(x['compressed_bytes'])/1000000 for x,_ in entries]
  add([label,f(nums[0])+' / '+f(nums[1]),f(nums[2])+' / '+f(nums[3])],{'kind':'external_codec','tag':tag,'values_MB':[str(x)for x in nums],'sources':[ref for _,ref in entries]})
 group('(b) OH fully merged request bodies, B128/W128; input-permutation test',['Key','Session load $\\to$ timestamp load (MB)','Body hashes'])
 for key,label in [('true_ts','Immutable timestamp'),('rank','Insertion order')]:
  entries=[src.one(R12+'timestamp/cells.csv',tag='ohs21',key=key,order=o)for o in ['bulk','real']]
  for x,_ in entries:require(x['verified']==x['paper_eligible']=='1'and x['payload_order_sha256']==x['expected_order_sha256'],'Key hash verification')
  nums=[D(x['body_compressed_bytes'])/1000000 for x,_ in entries];same=entries[0][0]['payload_order_sha256']==entries[1][0]['payload_order_sha256']
  require(same==(key=='true_ts'),'Unexpected hash relation')
  add([label,f(nums[0])+r' $\to$ '+f(nums[1]),'Same'if same else'Different'],{'kind':'permutation_hash','key':key,'values_MB':[str(x)for x in nums],'same_hash':same,'sources':[ref for _,ref in entries]})
 group('(c) Session-key replay tables; B16 relative to default and matched message tables',['Replay set','Request bytes saved (\\%); Q1 p50/default','B16 request/message bytes'])
 for v in replay_values(src):
  a,b,c=v['values'];add([v['label'],f(v['saving_percent'],1)+'; '+f(b,2),f(c,3)],{'kind':'replay_B16','cohort':v['cohort'],'B16_over_default_bytes':str(a),'B16_over_default_Q1_p50':str(b),'B16_req_over_msg_bytes':str(c),'B16_saving_percent':str(v['saving_percent']),'sources':v['sources']})
 group('(d) Request tables, session key; 32 clients, median of three fresh-server episodes',['Log','Operations/s: Default $\\to$ B128','Peak RSS (GiB): Default $\\to$ B128'])
 for tag,label in TAGS:
  entries=[src.one(P+'concurrent_summary.csv',tag=tag,view='req',scope=s,threads='32')for s in ['default','tableB128_W27']]
  require(all(x['episodes']=='3'for x,_ in entries),'Serving episode count')
  ops=[D(x['ops_per_s_median'])for x,_ in entries];rss=[D(x['sampled_peak_rss_B_median'])/D(2**30)for x,_ in entries]
  add([label,f(ops[0],0)+r' $\to$ '+f(ops[1],0)+' ('+f(100*ops[1]/ops[0],1)+r'\%)',f(rss[0])+r' $\to$ '+f(rss[1])],{'kind':'throughput_and_RSS','tag':tag,'ops_per_s':[str(x)for x in ops],'sampled_peak_RSS_GiB':[str(x)for x in rss],'throughput_retained_percent':str(100*ops[1]/ops[0]),'sources':[ref for _,ref in entries]})
 group('(e) First live run, eight-sample median; session key, 20 MiB/s timestamp replay',['Representation','$A_w$: Default','$A_w$: B128/W128'])
 allrows=[]
 for slot in range(3):
  name=f'results/eab/rev10/e1/e1_summary_slot{slot}.csv'
  allrows.extend([(name,line,row)for line,row in src.read(name)])
 for view,label in [('req','Request'),('msg','Message')]:
  nums=[];refs=[]
  for cfg in ['default','tuned']:
   chosen=[(name,line,row)for name,line,row in allrows if row['view']==view and row['cfg']==cfg and row['key']=='sess'and row['order']=='real'and D(row['mibps'])==20]
   require(len(chosen)==8 and len({x[2]['tag']for x in chosen})==8 and all(x[2]['live_failed_merges']=='0'for x in chosen),'Live median rows')
   nums.append(median([D(row['live_merge_written_B'])/D(row['final_bytes'])for _,_,row in chosen]));refs.extend([{'file':name,'line':line,'sha256':src.hashes[name],'selector':{'tag':row['tag'],'view':view,'cfg':cfg,'key':'sess','order':'real','mibps':'20'}}for name,line,row in chosen])
  add([label,f(nums[0],1),f(nums[1],1)],{'kind':'live_Aw','view':view,'values':[str(x)for x in nums],'formula':'successful live compressed merge output before forced FINAL / FINAL retained bytes; median8samples','sources':refs})
 group('(f) Request tables, B16; immutable timestamp versus session key',['Log','Timestamp/session range latency: 0.1\\%; 10\\%','B16 saving retained: session $\\to$ timestamp (\\%)'])
 for tag,label in TAGS:
  latency=[];refs=[]
  for target in ['sel0.1pct','sel10pct']:
   perkey=[]
   for key in ['sess','true_ts']:
    selected=src.select(R13+'A/queries.csv',tag=tag,view='req',key=key,scope='B16_W24',query='q4b',mode='warm',range=target)
    require(len(selected)==3 and {x['anchor']for _,x in selected}=={'0.25','0.5','0.75'} and all(x['verified']=='1'and x['n']=='5'for _,x in selected),'Range-anchor protocol')
    perkey.append(median([D(x['p50_ms'])for _,x in selected]));refs.append(src.source(R13+'A/queries.csv',selected,{'tag':tag,'key':key,'scope':'B16_W24','query':'q4b','range':target}))
   latency.append(perkey[1]/perkey[0])
  retained=[]
  for key in ['sess','true_ts']:
   entries=[src.one(R13+'A/tables.csv',tag=tag,view='req',key=key,scope=s)for s in ['default','B16_W24','B128_W27']]
   require(all(x['verified']=='1'for x,_ in entries),'Scope bytes unverified');d,b16,b128=[D(x['bytes'])for x,_ in entries];retained.append(100*(d-b16)/(d-b128));refs.extend([ref for _,ref in entries])
  add([label,f(latency[0])+'; '+f(latency[1]),f(retained[0],1)+r' $\to$ '+f(retained[1],1)],{'kind':'time_range_and_B16_retention','tag':tag,'timestamp_over_session_Q4b':[str(x)for x in latency],'saving_retained_percent':[str(x)for x in retained],'saving_formula':'100*(default-B16)/(default-B128), within same log/key','range_formula':'median of3anchor-specificwarm-p50s; each5repetitions; timestamp/session','sources':refs})
 return rows,ledger

def cross(src):
 raw=[]
 for slot in range(3):
  name=f'results/eab/rev10/e7/e7_cells_slot{slot}.csv';raw.extend((name,line,row)for line,row in src.read(name)if row['state']=='final')
 def one(order,view,key,cfg):
  cells=[x for x in raw if x[2]['tag']=='full3g_r4'and x[2]['order']==order and x[2]['view']==view and x[2]['key']==key and x[2]['cfg_name']==cfg]
  require(len(cells)==1,f'Cross missing/duplicate {order,view,key,cfg}')
  name,line,row=cells[0];require(row['failed_all']=='0'and row['block_MiB']=='128','Cross scope/failure');return D(row['bytes']),{'file':name,'line':line,'sha256':src.hashes[name],'selector':{'tag':'full3g_r4','order':order,'view':view,'key':key,'cfg_name':cfg,'state':'final'}}
 rows=[];ledger=[]
 for order,label in [('bulk','Session load'),('na25',r'Replay, $N_a=25$'),('na100',r'Replay, $N_a=100$'),('na400',r'Replay, $N_a=400$')]:
  nums=[];refs=[]
  for cfg in ['W27','W21']:
   if order=='bulk'and cfg=='W21':nums.append(None);continue
   t,ts=one(order,'req','time',cfg);s,ss=one(order,'req','sess',cfg);nums.append(t/s);refs.extend([ts,ss])
  for cfg in ['W27','W21']:
   if order=='bulk'and cfg=='W21':nums.append(None);continue
   r,rs=one(order,'req','time',cfg);m,ms=one(order,'msg','time',cfg);nums.append(r/m);refs.extend([rs,ms])
  rows.append(' & '.join([label,*['n/a'if x is None else f(x)for x in nums]])+r' \\')
  ledger.append({'order':order,'columns':['request insertion/session W128','request insertion/session W2','insertion-key request/message W128','insertion-key request/message W2'],'values':[None if x is None else str(x)for x in nums],'sources':refs,'unmeasured':'bulk W2 not run; n/a rather than inferred'})
 return rows,ledger

def model(src):
 rows=[];ledger=[]
 for tag,label in [('full3g_r4','SWE-agent (3 GB)'),('full10g_v2','SWE-rebench (10 GB)')]:
  name=R12+f'reach/reach_decomposition_{tag}.csv';values=[[],[],[],[]];refs=[];perseed=[]
  for seed in ['1','2','3']:
   a,ar=src.one(name,model='chunk64',seed=seed,order=f'na100_s{seed}')
   b,br=src.one(name,model='chunk64',seed=seed,order=f'na400_s{seed}')
   ma,mas=src.one(R12+'e7_resume/e7_cells_slot7.csv',tag=tag,view='req',seed=seed,target_Na='100.0',key='time',cfg_name='W27',state='final')
   mb,mbs=src.one(R12+'e7_resume/e7_cells_slot7.csv',tag=tag,view='req',seed=seed,target_Na='400.0',key='time',cfg_name='W27',state='final')
   require(ma['failed_all']==mb['failed_all']=='0'and ma['input_fingerprint']==mb['input_fingerprint']==a['input_fingerprint']==b['input_fingerprint'],'Model measurement input mismatch')
   require(ma['permutation_sha256']==a['permutation_sha256']and mb['permutation_sha256']==b['permutation_sha256'],'Model schedule mismatch')
   pred=D(b['finite_frame_residual_bytes'])/D(a['finite_frame_residual_bytes']);measured=D(mb['bytes'])/D(ma['bytes'])
   saved,savedref=src.one(R12+'model_check/model_e7_relative.csv',tag=tag,model='chunk64',seed=seed)
   require(abs(float(pred)-float(saved['predicted_ratio_400_over_100']))<1e-10 and abs(float(measured)-float(saved['measured_ratio_400_over_100']))<1e-10,'Frozen relative model mismatch')
   nums=[100*D(b['c128_copy_coverage']),100*D(b['frame_boundary_fraction_of_uncovered']),pred,measured]
   for col,v in zip(values,nums):col.append(v)
   refs.extend([ar,br,mas,mbs,savedref]);perseed.append({'seed':seed,'prediction_400_over_100':str(pred),'measurement_400_over_100':str(measured),'prediction_error_percent':str(100*(pred/measured-1))})
  displays=[span(values[0],2),span(values[1],2),span(values[2],3),span(values[3],3)]
  rows.append(' & '.join([label,*displays])+r' \\');ledger.append({'tag':tag,'formatted':displays,'per_seed':perseed,'sources':refs,'model':'Frozen primary content-defined chunk model (mean64B), uniform frame phase, same W=B128MiB; relative JSON-residual surrogate at400/100.','not_claimed':'Not observed encoder matches, calibrated absolute compressed-byte prediction, or validation of append-only prefix model on rewritten histories.'})
 return rows,ledger

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,default=ROOT);p.add_argument('--out',type=Path,required=True);p.add_argument('--check',action='store_true');args=p.parse_args();root=args.root.resolve();out=args.out.resolve();require(out!=root and not str(out).startswith(str(root/'results')+'/'),'Output must not modify measured results');out.mkdir(parents=True,exist_ok=True)
 src=Sources(root);allledgers={};checks=[]
 with localcontext()as ctx:
  ctx.prec=40
  for name,fn in [('d16_decision_rows.tex',decision),('d16_audit_rows.tex',audit),('d16_support_rows.tex',support),('d16_cross_rows.tex',cross),('d16_model_rows.tex',model)]:
   rows,ledger=fn(src);target=out/name;target.write_text('% generated by paper/scripts/review16_tables.py; saved measurements only\n'+'\n'.join(rows)+'\n');allledgers[name]=ledger
   if args.check:
    equal=target.read_bytes()==(root/'paper/tables'/name).read_bytes();require(equal,f'Output mismatch {name}');checks.append({'file':name,'byte_identical':True})
 for n,h in src.hashes.items():require(sha(root/n)==h,'Input changed '+n)
 report={'status':'passed','new_measurements':False,'cloud':False,'public_update':False,'source_sha256':src.hashes,'tables':allledgers,'comparisons':checks,'generator_sha256':sha(Path(__file__))}
 (out/'d16_display_sources.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps({'status':'passed','tables':{k:len(v)for k,v in allledgers.items()},'source_files':len(src.hashes),'check':args.check},indent=2))
if __name__=='__main__':main()
