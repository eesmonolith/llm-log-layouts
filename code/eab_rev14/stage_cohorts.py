"""Freeze rev14 cohorts, canonical records, replay and private query parameters.

No database/compression benchmark is performed. Payloads remain in processed/.
"""
from __future__ import annotations
import argparse, collections, hashlib, json, math, re, sys, time
from pathlib import Path
from types import SimpleNamespace
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
CODE=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(CODE))
sys.path.insert(0,str(Path(__file__).resolve().parent))
from eab.common import join_msg,mjson,split_msg
from eab import stage as ST
from eab_rev4 import realorder as RO
from eab_rev5 import replay_ts as RT
from prepare_candidates import SEED,digest,array_objects

def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(4<<20),b''):h.update(b)
    return h.hexdigest()

def jsonwrite(path,obj):path.write_text(json.dumps(obj,indent=2)+'\n')

def load_candidates(path):
    with path.open() as f:
        for line in f:yield json.loads(line)

def metadata(r):
    return {k:r[k] for k in ('source','group_sha256','path_sha256','sid','requests','logical_request_bytes','content_sha256')}

def hash_select(rows,budget,max_sessions=None):
    rows=sorted(rows,key=lambda r:digest(f'{SEED}\0sample\0{r["group_sha256"]}'))
    selected=[];total=0
    for r in rows:
        if total>=budget or (max_sessions is not None and len(selected)>=max_sessions):break
        selected.append(r);total+=r['logical_request_bytes']
    return selected,total

def oh_candidates(path):
    messages=collections.defaultdict(list)
    for batch in pq.ParquetFile(path/'messages.parquet').iter_batches():
        for r in batch.to_pylist():
            messages[r['sid']].append((r['ord'],join_msg(*(r[k] for k in ('role','content','tool_name','tokens','ts','user','extra')))))
    requests=collections.defaultdict(list)
    for batch in pq.ParquetFile(path/'requests.parquet').iter_batches():
        for r in batch.to_pylist():requests[r['sid']].append((r['turn'],r['ords']))
    for sid,items in messages.items():
        items.sort();msgs=[m for _,m in items];seqs=[o for _,o in sorted(requests[sid])]
        sizes=[len(mjson(m).encode()) for m in msgs]
        yield dict(source='openhands_pinned_existing_stage',sid=sid,group_sha256=digest(sid),path_sha256=digest(seqs),
                   content_sha256=digest([(m['role'],m['content']) for m in msgs]),messages=msgs,ord_sequences=seqs,
                   requests=len(seqs),logical_request_bytes=ST.api_bytes_of(sizes,seqs),source_generated_messages=len(msgs),
                   source_timestamp_missing=0)

def schedule(rows,ghcp):
    n=np.array([r['requests'] for r in rows],dtype=np.int64)
    ws=SimpleNamespace(sids=[r['sid'] for r in rows],n_req=n,off=np.r_[0,np.cumsum(n)])
    if np.all(n==1):
        order=sorted(range(len(rows)),key=lambda i:digest(f'{SEED}\0negative_replay_clock\0{rows[i]["group_sha256"]}'))
        ts=np.empty(len(rows),dtype=np.float64)
        ts[order]=np.arange(len(rows),dtype=np.float64)
        branch='one_turn_one_second_sequential';target=None
    else:
        ts=RT.build(ws,RO,100,SEED,ghcp);branch='frozen_GHCP_gap_Poisson_start_replay';target=100
    perm,ordered,active=RO.real_order(ws,ts)
    return ts,dict(seed=SEED,branch=branch,target_Na=target,achieved_mean_active=float(active.mean()),
                   target_matched=bool(target is not None and abs(float(active.mean())/target-1)<=.02),
                   target_applicable=target is not None,span_s=float(ts.max()-ts.min()),
                   layout_ts_sha256=hashlib.sha256(ts.astype('<f8').tobytes()).hexdigest(),
                   permutation_sha256=hashlib.sha256(perm.astype('<i8').tobytes()).hexdigest(),
                   native_arrival=False)

def strict_patterns(rows):
    """All ASCII whole-word proposals; Aho-Corasick validates literal substrings."""
    words=set();session_text=[]
    for r in rows:
        texts=[m['content'] or '' for m in r['messages']]
        session_text.append(texts)
        for text in texts:words.update(re.findall(r'(?<![A-Za-z])[A-Za-z]{3,14}(?![A-Za-z])',text))
    words=sorted(words);trans=[{}];failure=[0];outputs=[[]]
    for i,word in enumerate(words):
        node=0
        for char in word:
            if char not in trans[node]:trans[node][char]=len(trans);trans.append({});failure.append(0);outputs.append([])
            node=trans[node][char]
        outputs[node].append(i)
    queue=collections.deque(trans[0].values())
    while queue:
        a=queue.popleft()
        for char,b in trans[a].items():
            queue.append(b);f=failure[a]
            while f and char not in trans[f]:f=failure[f]
            failure[b]=trans[f].get(char,0);outputs[b].extend(outputs[failure[b]])
    counts=collections.Counter()
    for texts in session_text:
        matched=set()
        for text in texts:
            node=0
            for char in text:
                while node and char not in trans[node]:node=failure[node]
                node=trans[node].get(char,0)
                matched.update(outputs[node])
        counts.update(matched)
    bands={'rare':(.01,.005,.05),'medium':(.25,.15,.45),'common':(.75,.65,1.)};result={};N=len(rows)
    for label,(target,lo,hi) in bands.items():
        valid=[i for i in counts if counts[i]>=2 and lo<=counts[i]/N<=hi]
        if not valid:result[label]={'status':'N/A','reason':'no_candidate_in_predeclared_literal_substring_prevalence_band','sessions':N};continue
        i=min(valid,key=lambda i:(abs(counts[i]/N-target),digest(f'{SEED}\0Q2\0{words[i]}')))
        actual=[r['sid'] for r,texts in zip(rows,session_text) if any(words[i] in text for text in texts)]
        assert len(actual)==counts[i]
        result[label]={'status':'available','pattern':words[i],'matched_sessions':len(actual),'sessions':N,
                       'fraction':len(actual)/N,'oracle_session_set_sha256':digest(sorted(actual))}
    return result,dict(candidate_words=len(words),selector='all_ASCII_wholeword_3_14_proposals_exact_case_sensitive_substring_AhoCorasick',out_of_band_fallback=False)

def stage(rows,out,budget,ghcp,label):
    if out.exists():raise ValueError('Fresh stage directory required')
    out.mkdir(parents=True);rows=sorted(rows,key=lambda r:r['sid']);ts,replay=schedule(rows,ghcp)
    ms=ST.MSG_SCHEMA.append(pa.field('layout_ts',pa.float64()));rs=ST.REQ_SCHEMA.append(pa.field('layout_ts',pa.float64()))
    aps=pa.schema([('sid',pa.string()),('turn',pa.int32()),('tenant',pa.string()),('ts',pa.float64()),('tokens',pa.int64()),('body',pa.string()),('layout_ts',pa.float64())])
    cs=pa.schema([('sid',pa.string()),('turn',pa.int32()),('ts',pa.float64()),('source_ts',pa.float64())])
    writers={name:ST._Writer(str(out/(name+'.parquet')),schema,128) for name,schema in [('messages',ms),('requests',rs),('api',aps),('calls',cs),('sessions',ST.SES_SCHEMA)]}
    bodies_hash=hashlib.sha256();logical=0;offset=0;normbytes=0;rolebytes=collections.Counter();reqs=[];dists=[];prefix_violations=0
    content_sessions=collections.Counter();content_sizes={};replay_events=[]
    for r in rows:
        sid=r['sid'];msgs=r['messages'];seqs=r.get('ord_sequences') or [list(range(e)) for e in r['endpoints']]
        mj=[mjson(m) for m in msgs];first={};last_position={};stream_offset=0
        previous=[]
        for ords in seqs:
            prefix_violations+=ords[:len(previous)]!=previous;previous=ords
        session_content=set()
        for m in msgs:
            h=digest(m['content']);session_content.add(h);content_sizes[h]=len((m['content'] or '').encode())
        content_sessions.update(session_content)
        for t,ords in enumerate(seqs):
            for o in ords:first[o]=min(first.get(o,float('inf')),float(ts[offset+t]))
        if set(first)!=set(range(len(msgs))):raise ValueError('Unused normalized source message')
        for o,m in enumerate(msgs):
            role,content,tool,tok,source_ts,user,extra=split_msg(m)
            writers['messages'].add(sid=sid,ord=o,parent=o-1,role=role,content=content,tool_name=tool,tokens=tok,ts=source_ts,user=user,extra=extra,layout_ts=first[o])
            normbytes+=len(mj[o].encode());rolebytes[role]+=len((content or '').encode())
        for t,ords in enumerate(seqs):
            body='['+','.join(mj[o] for o in ords)+']';encoded=body.encode();logical+=len(encoded)
            bodies_hash.update(json.dumps([sid,t],separators=(',',':')).encode()+b'\0'+encoded+b'\n')
            source_ts=msgs[ords[-1]]['ts'];tokens=sum(msgs[o]['tokens'] for o in ords);layout_ts=float(ts[offset+t])
            replay_events.append((layout_ts,sid,t,[(o,len(mj[o].encode())) for o in ords]))
            writers['requests'].add(sid=sid,turn=t,ts=source_ts,tokens=tokens,ords=ords,layout_ts=layout_ts)
            writers['api'].add(sid=sid,turn=t,tenant=None,ts=source_ts,tokens=tokens,body=body,layout_ts=layout_ts)
            writers['calls'].add(sid=sid,turn=t,ts=layout_ts,source_ts=source_ts);reqs.append([sid,t])
            for o in ords:
                if o in last_position:dists.append(stream_offset-last_position[o])
                last_position[o]=stream_offset;stream_offset+=len(mj[o].encode())+1
        offset+=len(seqs);writers['sessions'].add(sid=sid,tenant=None,n_requests=len(seqs))
    for writer in writers.values():writer.close()
    replay_distances=[];positions={};position=0
    for layout_ts,sid,t,items in sorted(replay_events):
        position+=1
        for o,size in items:
            identity=(sid,o)
            if identity in positions:replay_distances.append(position-positions[identity])
            positions[identity]=position;position+=size+1
        position+=1
    patterns,selector=strict_patterns(rows)
    q1=sorted(reqs,key=lambda p:digest(f'{SEED}\0Q1\0{digest(p)}'))[:20]
    params={'q1_probes':q1,'q1_repetitions':5,'cold_probes':q1[:5],'q2_patterns':patterns,'q2_selector':selector}
    jsonwrite(out/'params.json',params)
    actual=sum(r['logical_request_bytes'] for r in rows);assert actual==logical
    def pcts(a):return {str(q):float(np.percentile(a,q)) for q in (0,50,90,95,99,100)} if a else {}
    manifest={'status':'FROZEN_BEFORE_DATABASE_COMPRESSION_OR_TIMING','cohort':label,'selection_seed':SEED,
              'budget_bytes':budget,'logical_request_bytes':logical,'complete_session_overshoot_bytes':max(0,logical-budget),
              'sessions':len(rows),'requests':len(reqs),'messages':sum(len(r['messages']) for r in rows),
              'selected_groups_sha256':digest(sorted(r['group_sha256'] for r in rows)),
              'sample_metadata':list(map(metadata,rows)),'canonical_api_stream_sha256':bodies_hash.hexdigest(),
              'normalized_message_json_bytes':normbytes,'F_logical_api_over_message_json':logical/normbytes,
              'source_timestamp_missing':sum(r.get('source_timestamp_missing',0) for r in rows),
              'content_bytes_by_role':dict(rolebytes),'request_count_per_session_percentiles':pcts([r['requests'] for r in rows]),
              'within_session_message_copy_distance_bytes_percentiles':pcts(dists),
              'copy_distance_scope':'logical same-session request stream, excludes cross-session replay gaps',
              'replay_copy_distance_bytes_percentiles':pcts(replay_distances),
              'replay_copy_distance_scope':'same-session ordinal repeated occurrence starts in global canonical-request replay byte stream',
              'shared_content_across_sessions':{'distinct_content_values':len(content_sessions),'values_in_multiple_sessions':sum(n>1 for n in content_sessions.values()),'cross_session_extra_content_bytes':sum(content_sizes[h]*(n-1) for h,n in content_sessions.items())},
              'prefix_reconstructed':True,'A0_by_construction':prefix_violations==0,'constructed_prefix_violations':prefix_violations,'native_provider_requests':False,
              'native_input_mutation_frequency_observed':False,'replay':replay,
              'Q2_classes':{k:{x:y for x,y in v.items() if x!='pattern'} for k,v in patterns.items()},
              'query_protocol':{'Q1_probes':len(q1),'repetitions':5,'cold_probes':min(5,len(q1))},
              'files':{p.name:{'bytes':p.stat().st_size,'sha256':sha(p)} for p in out.iterdir() if p.is_file()},
              'code_sha256':{str(p.relative_to(CODE)):sha(p) for p in [Path(__file__),CODE/'eab_rev14/prepare_candidates.py',CODE/'eab/stage.py',CODE/'eab/common.py',CODE/'eab_rev5/replay_ts.py',CODE/'eab_rev4/realorder.py']},
              'ghcp_gap_source':{'path':str(ghcp),'sha256':sha(ghcp)},'raw_records_printed':False,'publicly_released':False}
    jsonwrite(out/'STAGE.json',manifest)
    print(json.dumps({k:manifest[k] for k in ('cohort','sessions','requests','messages','budget_bytes','logical_request_bytes','F_logical_api_over_message_json')}))
    return manifest

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--root',type=Path,default=CODE.parent);ap.add_argument('--tag',default='main_v3');ap.add_argument('--candidate-version',default='v4');a=ap.parse_args()
    base=a.root/'processed/eab/rev14';ghcp=a.root/'processed/eab_rev5/ghcp_0601.npz'
    pool={};pilots={};exclude={};candidate_paths={}
    for label,relative in [('general_chat','wildchat_'+a.candidate_version),('tool_trajectories','tool_train_'+a.candidate_version)]:
        candidate_path=base/'candidates'/relative/'sessions.jsonl';candidate_paths[label]=candidate_path
        allrows=[metadata(r) for r in load_candidates(candidate_path)]
        pool[label]=[r for r in allrows if r['requests']>1]
        if label=='general_chat':
            pool['one_turn_negative']=[r for r in allrows if r['requests']==1]
            candidate_paths['one_turn_negative']=candidate_path
    evalpath=base/'downloads_retry/toolbench_eval/d85025b41bba280e7b3d7edb5edeb4982c71cc32/toolllama_G123_dfs_eval.json'
    evalgroups=set()
    for r in array_objects(evalpath):
        user=next((m.get('value') for m in r.get('conversations',[]) if m.get('from')=='user'),None)
        if isinstance(user,str):evalgroups.add(digest(digest(user)))
    pool['oh_anchor']=list(oh_candidates(a.root/'processed/eab/openhands/ohs21'))
    frozen={'status':'SELECTED_BEFORE_DATABASE_COMPRESSION_OR_TIMING','screen_version':'rev14_noncode_v1_final_design',
            'earlier_profiles':'v1 diagnostic metadata retained; final screen and role-aware WildChat identity corrected before compression',
            'fallback_trigger':'OASST eligible multi-turn logical bytes <128MiB, before compression','eval_task_groups_excluded':len(evalgroups),
            'negative_not_in_main_minimum':True,'pilot_structure_only':True,'cohorts':{}}
    for label,rows in pool.items():
        pilot,vol=hash_select(rows,16<<20,32);pilots[label]=pilot;bad={r['group_sha256'] for r in pilot}
        if label=='tool_trajectories':bad|=evalgroups
        exclude[label]=bad;pool[label]=[r for r in rows if r['group_sha256'] not in bad]
        frozen['cohorts'][label]={'available_after_exclusion_logical_bytes':sum(r['logical_request_bytes'] for r in pool[label]),
                                  'available_after_exclusion_sessions':len(pool[label]),'pilot_sessions':len(pilot),'pilot_bytes':vol,
                                  'pilot_groups_sha256':digest(sorted(bad))}
    budget=min(256<<20,2**int(math.log2(min(sum(r['logical_request_bytes'] for r in pool[k]) for k in ('general_chat','tool_trajectories','oh_anchor')))))
    frozen['common_main_budget_bytes']=budget
    parentout=base/'staged'/a.tag
    if parentout.exists():raise ValueError('Fresh stage tag required')
    parentout.mkdir(parents=True);jsonwrite(parentout/'SELECTION.json',frozen)
    for label,rows in pool.items():
        selected,vol=hash_select(rows,budget)
        if label in candidate_paths:
            wanted={r['sid'] for r in selected};pilot_wanted={r['sid'] for r in pilots[label]}
            selected=[];pilot_records=[]
            for r in load_candidates(candidate_paths[label]):
                if r['sid'] in wanted:selected.append(r)
                if r['sid'] in pilot_wanted:pilot_records.append(r)
        else:pilot_records=pilots[label]
        stage(pilot_records,parentout/(label+'_pilot'),16<<20,ghcp,label+'_pilot')
        stage(selected,parentout/label,budget,ghcp,label)
    frozen['finished_staging']=True;frozen['cohort_stage_manifests']={k:sha(parentout/k/'STAGE.json') for k in pool}
    jsonwrite(parentout/'FROZEN.json',frozen)

if __name__=='__main__':main()
