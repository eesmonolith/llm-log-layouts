"""Append-only prefix storage of ordered canonical JSON arrays. No database I/O."""
import json
from collections import defaultdict

def canonical(m):
    # Identical serialization to the public request loader. Metadata is not part of Q1.
    row={'role':m['role'],'content':m['content']}
    if m['tool_name'] is not None: row['tool_name']=m['tool_name']
    row.update(tokens=m['tokens'],ts=m['ts'],user=m['usr'])
    return json.dumps(row,separators=(',',':'),ensure_ascii=False).encode()

def encode(messages,requests):
    # Intern serialized messages before constructing the trie. Equality is bytewise;
    # repeated occurrences under the same parent are the only reusable edges.
    first={}
    ids=[]
    by_key={}
    for i,m in enumerate(messages):
        value=canonical(m),m['extra']
        ids.append(first.setdefault(value,i))
        key=m['sid'],m['ord']
        assert key not in by_key
        by_key[key]=i
    del first
    rows=[]
    tips=[]
    counts=defaultdict(int)
    edges={}
    prior={}
    for r in sorted(requests,key=lambda x:(x['sid'],x['turn'])):
        s=r['sid']
        assert s not in prior or prior[s]<r['turn']
        prior[s]=r['turn']
        parent=-1
        for o in r['ords']:
            i=by_key[s,o]
            edge=s,parent,ids[i]
            if edge not in edges:
                node=counts[s]
                counts[s]+=1
                rows.append({**messages[i],'parent':parent,'ord':node})
                edges[edge]=node
            parent=edges[edge]
        tips.append({**{k:v for k,v in r.items() if k!='ords'},'tip':parent})
    return rows,tips

def path(rows,sid,tip):
    values=[]
    while tip!=-1:
        p,raw=rows[sid,tip]
        if not -1 <= p < tip: raise ValueError('Invalid parent')
        values.append(raw)
        tip=p
    return values[::-1]

def array_bytes(values):
    return b'['+b','.join(values)+b']'

def test():
    # Branch, revert, repeated identical values, suffix after an edit, empty array,
    # two sessions, repeated request, nullable content and absent/present tool name.
    messages=[]
    for s in ['a','b']:
        for i,val in enumerate(['abc','abc','edited',None,'한글🌷']):
            messages.append(dict(sid=s,ord=i,parent=-1,content=val,role='assistant',
                                  tokens=1,ts=2.,usr='',extra=None,tool_name='x' if i==3 else None))
    seq=[[0,1],[1,0,3],[0,2,3],[0,2],[0,1],[0,1,3],[4],[],[0]]
    req=[dict(sid=s,turn=i,ords=v,ts=i,tokens=1) for s in ['a','b'] for i,v in enumerate(seq)]
    nodes,tips=encode(messages,list(reversed(req)))
    assert len(nodes)==12
    ix={(m['sid'],m['ord']):(m['parent'],canonical(m)) for m in nodes}
    original={(m['sid'],m['ord']):canonical(m) for m in messages}
    for t,r in zip(tips,req):
        expected=[original[r['sid'],x] for x in r['ords']]
        assert array_bytes(path(ix,t['sid'],t['tip']))==array_bytes(expected)
    try: path({('a',2):(2,b'')},'a',2)
    except ValueError: pass
    else: raise AssertionError('cycle')
    print('Append-only trie checks passed.')

if __name__=='__main__': test()
