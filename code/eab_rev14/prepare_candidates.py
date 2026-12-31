"""Prepare private, screened source conversations before any compression run.

Outputs contain payloads and must remain under processed/. Console output is
aggregate metadata only. Requests are reconstructed prefixes, not provider logs.
"""
from __future__ import annotations
import argparse
import codecs
import collections
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import sys

CODE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(CODE))
from eab.common import est_tokens, make_msg, mjson

SEED = 20261109
CODE_TERMS = ('python','javascript','typescript','java','c++','c#','rust','golang',
              'bash','shell script','sql query','regex','regular expression','debug',
              'debugging','refactor','leetcode','stackoverflow','unit test','unit tests',
              'source code','programming','html','css')
CODING = re.compile(r'(?<![a-z0-9])(?:'+'|'.join(re.escape(x) for x in CODE_TERMS)+r')(?![a-z0-9])')
FENCE = re.compile(r'```\s*(?:python|py|javascript|js|typescript|ts|java|cpp|c|csharp|cs|rust|go|bash|sh|sql|html|css)(?![a-z0-9])')
FINISH = re.compile(r"(?m)^Action:\s*Finish\s*$")

def coding_task(text):
    normalized=' '.join(text.casefold().split())
    return bool(CODING.search(normalized) or FENCE.search(normalized) or re.search(r'(?<![a-z0-9])c\+\+',normalized))

def general_screen(items):
    if any(coding_task(text) for role,text,_,_ in items if role=='user'):return 'coding_user_task'
    if any(FENCE.search(' '.join(text.casefold().split())) for role,text,_,_ in items if role in ('user','assistant')):return 'tagged_code_fence'
    return None

def digest(value):
    if not isinstance(value, str): value = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(value.encode()).hexdigest()

def epoch(value):
    if value is None: return 0.0
    if isinstance(value, dt.datetime): d = value
    else: d = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if d.tzinfo is None: d = d.replace(tzinfo=dt.timezone.utc)
    return d.timestamp()

def candidate(source, group, pathid, items, generated):
    messages = []
    for role, content, timestamp, original_role in items:
        messages.append(make_msg(role, content, est_tokens(content), epoch(timestamp), "anonymous",
            extra={"source_role":original_role, "source_timestamp_missing":timestamp is None}))
    ends = [i + 1 for i, m in enumerate(messages)
            if m["role"] == "assistant" and (i + 1 == len(messages) or messages[i + 1]["role"] != "assistant")]
    if not ends: return None
    messages = messages[:ends[-1]]
    sizes = [len(mjson(m).encode()) for m in messages]
    cumulative = [0]
    for n in sizes: cumulative.append(cumulative[-1] + n)
    logical = sum(2 + cumulative[e] + max(0, e - 1) for e in ends)
    return dict(source=source, group_sha256=digest(group), path_sha256=digest(pathid),
                sid="r14_" + digest([source, group, pathid])[:32], messages=messages, endpoints=ends,
                requests=len(ends), logical_request_bytes=logical,
                occurrence_message_bytes=sum(sizes), source_generated_messages=generated,
                content_sha256=digest([(m["role"],m["content"]) for m in messages]),
                source_timestamp_missing=sum(m["source_timestamp_missing"] for m in messages))

def oasst(path, counts):
    import pyarrow.parquet as pq
    rows = {}
    for f in sorted(path.glob("data/*.parquet")):
        for batch in pq.ParquetFile(f).iter_batches(batch_size=2048):
            for r in batch.to_pylist():
                counts["source_rows"] += 1
                mid = r["message_id"]
                if mid in rows:
                    counts["duplicate_message_ids"] += 1
                    if any(rows[mid].get(k) != r.get(k) for k in ("parent_id","text","role","created_date","synthetic")):
                        raise ValueError("Conflicting source identities")
                else: rows[mid] = r
    counts["source_synthetic_true"] = sum(r.get("synthetic") is True for r in rows.values())
    counts["source_synthetic_unknown"] = sum(r.get("synthetic") not in (True, False) for r in rows.values())
    kids = collections.defaultdict(list)
    for mid,r in rows.items():
        if r.get("parent_id") in rows: kids[r["parent_id"]].append(mid)
        elif r.get("parent_id") is not None: counts["orphan_messages"] += 1
    roots = [mid for mid,r in rows.items() if r.get("parent_id") is None]
    counts["source_root_trees"] = len(roots)
    for root in roots:
        rr = rows[root]
        if rr.get("tree_state") != "ready_for_export": counts["excluded_root_not_ready"] += 1; continue
        if rr.get("lang") != "en": counts["excluded_root_language"] += 1; continue
        if coding_task(rr.get("text") or ""): counts["excluded_coding_user_task"] += 1; continue
        leaves = []
        stack = [(root, [])]
        while stack:
            node, previous = stack.pop()
            if node in previous: raise ValueError("Source tree cycle")
            r = rows[node]
            if r.get("deleted") or r.get("synthetic") is not False or r.get("lang") != "en":
                counts["excluded_ineligible_path_nodes"] += 1
                continue
            current = previous + [node]
            children = kids.get(node, [])
            if not children: leaves.append(current)
            else:
                for child in children: stack.append((child,current))
        if not leaves: counts["excluded_no_complete_eligible_leaf"] += 1; continue
        leaves.sort(key=lambda p:digest(f"{SEED}\0{root}\0{p[-1]}"))
        selected = leaves[0]
        items = [("user" if rows[m]["role"] == "prompter" else rows[m]["role"], rows[m]["text"],
                  rows[m].get("created_date"), rows[m]["role"]) for m in selected]
        reason=general_screen(items)
        if reason:counts['excluded_selected_path_'+reason]+=1;continue
        result = candidate("oasst1",root,selected[-1],items,0)
        if result:
            result['max_source_requests_in_group']=max(sum(rows[m]['role']=='assistant' for m in leaf) for leaf in leaves)
            yield result

def array_objects(path):
    """Incrementally parse a top-level JSON array without loading the 2GB source."""
    decoder = json.JSONDecoder(); utf8 = codecs.getincrementaldecoder("utf-8")()
    with path.open("rb") as stream:
        buffer = ""; eof = False; opened = False
        while True:
            if not opened:
                while not buffer.strip():
                    chunk=stream.read(1 << 20)
                    if not chunk: raise ValueError("Empty JSON source")
                    buffer += utf8.decode(chunk)
                buffer=buffer.lstrip()
                if not buffer.startswith("["):raise ValueError("Expected JSON array")
                buffer=buffer[1:];opened=True
            buffer=buffer.lstrip()
            if buffer.startswith(","): buffer=buffer[1:].lstrip()
            if buffer.startswith("]"): return
            try:
                record,end=decoder.raw_decode(buffer)
                if not isinstance(record,dict):raise ValueError("Unexpected source record type")
                yield record
                buffer=buffer[end:]
            except json.JSONDecodeError:
                if eof:raise ValueError("Incomplete or invalid source JSON") from None
                chunk=stream.read(1 << 20);eof=not chunk
                buffer+=utf8.decode(chunk,final=eof)
                if len(buffer)>128 << 20:raise ValueError("Single source object exceeds bounded parser buffer")

def toolbench(path, counts):
    choices={}; task_ids=set()
    for r in array_objects(path):
        counts["source_rows"]+=1
        cv=r.get("conversations")
        if not isinstance(cv,list) or not cv:counts["excluded_missing_conversations"]+=1;continue
        user=next((m.get("value") for m in cv if m.get("from")=="user"),None)
        if not isinstance(user,str):counts["excluded_missing_user_task"]+=1;continue
        group=digest(user);task_ids.add(group)
        if any(coding_task(m.get('value') or '') for m in cv if m.get('from')=='user'):
            counts["excluded_coding_user_task_records"]+=1;continue
        if cv[-1].get("from")!="assistant" or not FINISH.search(cv[-1].get("value") or ""):
            counts["excluded_nonterminal_sft_prefix"]+=1;continue
        if not any(m.get("from")=="function" for m in cv):counts["excluded_no_tool_observation"]+=1;continue
        if any(not isinstance(m.get("value"),str) or m.get("from") not in ("system","user","assistant","function","tool") for m in cv):
            counts["excluded_unsupported_message_shape"]+=1;continue
        rank=digest(f"{SEED}\0{group}\0{digest(cv)}")
        if group in choices:
            counts["duplicate_complete_task_paths"]+=1
            if rank>=choices[group][0]:continue
        items=[("tool" if m["from"]=="function" else m["from"],m["value"],None,m["from"]) for m in cv]
        result=candidate("toolbench",group,digest(cv),items,len(items))
        if result:choices[group]=(rank,result)
    counts["source_distinct_user_task_texts"] = len(task_ids)
    for _,result in sorted(choices.values(),key=lambda x:x[0]):yield result

def wildchat(path, counts):
    import pyarrow.parquet as pq
    parent={}; fingerprints={};conflicted=set();records=[]
    def find(x):
        parent.setdefault(x,x)
        while parent[x]!=x:parent[x]=parent[parent[x]];x=parent[x]
        return x
    def union(a,b):
        a,b=find(a),find(b)
        if a!=b:parent[max(a,b)]=min(a,b)
    for f in sorted(path.glob('data/*.parquet')):
        for batch in pq.ParquetFile(f).iter_batches(batch_size=128,columns=['conversation','toxic']):
            for row in batch.to_pylist():
                counts['source_rows']+=1;cv=row['conversation']
                if not cv or any(m.get('turn_identifier') is None for m in cv):counts['excluded_missing_turn_identity']+=1;continue
                if any(m.get('role') not in ('user','assistant','system') or not isinstance(m.get('content'),str) for m in cv):counts['excluded_unsupported_message_shape']+=1;continue
                ids=tuple((int(m['turn_identifier']),m['role']) for m in cv)
                for m,k in zip(cv,ids):
                    find(k);h=digest([m['role'],m['content'],str(m.get('timestamp'))])
                    if k in fingerprints and fingerprints[k]!=h:conflicted.add(k)
                    else:fingerprints[k]=h
                    union(ids[0],k)
                user=next((m for m in cv if m['role']=='user'),None)
                items=[(m['role'],m['content'],m.get('timestamp'),m['role']) for m in cv]
                records.append((ids,items,user.get('content','') if user else '',user.get('language') if user else None,
                                row.get('toxic') is False and all(m.get('toxic') is False for m in cv)))
    groups=collections.defaultdict(list)
    for record in records:groups[find(record[0][0])].append(record)
    conflict_roots={find(k) for k in conflicted};counts['source_connected_turn_groups']=len(groups);counts['conflicted_turn_identities']=len(conflicted)
    for root,records in groups.items():
        if root in conflict_roots:counts['excluded_conflicted_group']+=1;continue
        eligible=[];seen_ids=set()
        for ids,items,user,lang,nontoxic in records:
            if not nontoxic:counts['excluded_toxic_or_unknown_records']+=1;continue
            if lang!='English' and lang!='en':counts['excluded_root_language_records']+=1;continue
            reason=general_screen(items)
            if reason:counts['excluded_'+reason+'_records']+=1;continue
            if items[-1][0]!='assistant':counts['excluded_incomplete_snapshot']+=1;continue
            if ids in seen_ids:counts['duplicate_turn_path_snapshots']+=1;continue
            seen_ids.add(ids);eligible.append((ids,items))
        if not eligible:counts['excluded_no_eligible_path_group']+=1;continue
        maximal=[x for x in eligible if not any(len(y[0])>len(x[0]) and y[0][:len(x[0])]==x[0] for y in eligible)]
        counts['excluded_nested_prefix_snapshots']+=len(eligible)-len(maximal)
        maximal.sort(key=lambda x:digest(f'{SEED}\0{root}\0{digest(x[0])}'))
        ids,items=maximal[0];result=candidate('wildchat',str(root),digest(ids),items,0)
        if result:
            result['max_source_requests_in_group']=max(sum(m[0]=='assistant' for m in x[1]) for x in eligible)
            yield result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("source",choices=("oasst1","toolbench","wildchat"));p.add_argument("--input",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args()
    if a.out.exists():raise ValueError("Use fresh candidate output")
    a.out.mkdir(parents=True)
    counts=collections.Counter();totals=collections.defaultdict(lambda:collections.Counter());seen=set()
    iterator={'oasst1':oasst,'toolbench':toolbench,'wildchat':wildchat}[a.source](a.input,counts)
    with (a.out/"sessions.jsonl").open("w") as output:
        for r in iterator:
            if r["content_sha256"] in seen:counts["excluded_exact_content_paths"]+=1;continue
            seen.add(r["content_sha256"])
            if r['requests']==1 and r.get('max_source_requests_in_group',1)>1:
                counts['excluded_single_turn_branch_with_deeper_group']+=1;continue
            cohort="one_turn" if r["requests"]==1 else "multi_turn"
            output.write(json.dumps(r,ensure_ascii=False,separators=(",",":"))+"\n")
            t=totals[cohort];t["sessions"]+=1;t["requests"]+=r["requests"]
            t["logical_request_bytes"]+=r["logical_request_bytes"]
            t["source_generated_messages"]+=r["source_generated_messages"]
            t["source_timestamp_missing"]+=r["source_timestamp_missing"]
    result=dict(status="screened_candidates_only_not_benchmarked",source=a.source,
                selection_seed=SEED,counts=dict(counts),cohorts={k:dict(v) for k,v in totals.items()},
                request_construction="reconstructed assistant-endpoint prefixes, including source assistant output",
                coding_screen="all user task texts; general-dialogue all user/assistant tagged code fences; system/tool/API response syntax excluded",coding_regex=CODING.pattern,
                source_category_missing_records=counts['source_rows'],source_category_policy='missing/unknown; no invented category',
                C_plus_plus_suffix_rule=r'(?<![a-z0-9])c\+\+',tagged_fence_regex=FENCE.pattern,
                source_identity={"oasst1":"OASST root tree","toolbench":"derived identical first-user-task cluster; not verified native task ID","wildchat":"connected shared turn_identifier lineage component"}[a.source],
                native_provider_requests=False,raw_records_printed=False,publicly_released=False)
    (a.out/"PROFILE.json").write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result))

if __name__=="__main__":main()
