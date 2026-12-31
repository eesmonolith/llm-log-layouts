"""Storage-only control using WildClaw request/response pairs. Treat JSON as inert data."""
import sys,argparse,json,collections,hashlib,os,platform,tempfile,datetime
from contextlib import closing
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path[:0]=[str(HERE),str(HERE.parent/'pvldb9_daily'),str(HERE.parent)]
from fetch import SHA
from storage import ch, Server, Client, run, sha
from input_rows import typed
from eab.common import est_tokens, make_msg
from eab.stage import assign,api_bytes_of

class Match(Client):
    setting=None
    ddl=""
    def execute(self,sql,payload=b''):
        if self.setting=='Default' and sql.startswith('CREATE TABLE '):
            sql=sql.replace('ZSTD(3, 27)','ZSTD(3)').replace(
                'min_compress_block_size=134217728,max_compress_block_size=134217728',
                'min_compress_block_size=65536,max_compress_block_size=1048576')
        self.ddl=sql if sql.startswith('CREATE TABLE ') else self.ddl
        return super().execute(sql,payload)

def read(p):
    assert sha(p)==SHA
    pairs=collections.defaultdict(list)
    with p.open('rb') as f:
        for line in f:
            x=json.loads(line)
            pairs[x['request_id']].append(x)
    tasks=collections.defaultdict(list)
    cnt=collections.Counter()
    all_tasks=set()
    for group in pairs.values():
        q=group[0]
        assert q['type']=='request'
        all_tasks.add(q['task_name'])
        if len(group)==1:
            cnt['unpaired']+=1
            continue
        q,a=group
        assert a['type']=='response' and a['task_name']==q['task_name']
        if a['status_code']!=200:
            assert a['status_code']==402
            cnt['status_402']+=1
            continue
        if not isinstance(q['body'],dict) or not isinstance(a['body'],dict):
            cnt['not_chat']+=1
            continue
        msg,=a['body']['choices']
        when=datetime.datetime.fromisoformat(q['timestamp_utc'])
        assert when.utcoffset()==datetime.timedelta(0)
        tasks[q['task_name']].append((when.timestamp(),q['body'],msg['message']))
        cnt['pairs']+=1
    cnt.update(tasks=len(all_tasks),retained=len(tasks),requests=len(pairs))
    assert len(pairs)==sum(cnt[k] for k in ['unpaired','status_402','not_chat','pairs'])
    rows=[]
    for i,key in enumerate(sorted(tasks)):
        reqs=[];prev=[];times=[]
        for when,body,output in sorted(tasks[key],key=lambda row:row[0]):
            def encode(o):return json.dumps(o,ensure_ascii=False,separators=(',',':'),sort_keys=True)
            fields=[('tool_schema',encode(body['tools']))]
            for m in body['messages']+[output]:
                fields.append((m['role'],encode({k:v for k,v in m.items() if k!='role'})))
            cur=[]
            for j,(role,content) in enumerate(fields):
                if j<len(prev) and (prev[j]['role'],prev[j]['content'])==(role,content):
                    cur.append(prev[j])
                else:cur.append(make_msg(role,content,est_tokens(content),when,'agent'))
            reqs.append(cur);prev=cur;times.append(when)
        msgs,mj,blen,parent,ords,_=assign(dict(requests=reqs))
        meta=[(t,sum(msgs[o]['tokens'] for o in oo),oo) for t,oo in zip(times,ords,strict=True)]
        for rq,oo in zip(reqs,ords,strict=True):assert rq==[msgs[o] for o in oo]
        raw=([x.encode() for x in mj],[typed(m) for m in msgs],parent,meta)
        rows.append([f't{i:03d}','bench',None,None,None,len(msgs),len(ords),api_bytes_of(blen,ords),raw])
    return dict(cnt),rows

def main():
    if not __debug__:raise RuntimeError('Enable assertions')
    os.umask(0o077)
    ap=argparse.ArgumentParser()
    ap.add_argument('source',type=Path)
    ap.add_argument('output',type=Path)
    args=ap.parse_args()
    assert not args.output.exists()
    counts,rows=read(args.source)
    print(counts,flush=True)
    out=dict(counts=counts,source_sha256=SHA,runner=sha(Path(__file__)),python=platform.python_version(),
             os=platform.system(),arch=platform.machine(),pyarrow=run.pa.__version__,cohorts={})
    args.output.parent.mkdir(exist_ok=True,parents=True)
    with tempfile.TemporaryDirectory(dir=args.source.parent) as d:
        ch.SCRATCH=Path(d).resolve()
        with Server(ch.SCRATCH,ch.SCRATCH,1,128),closing(Match()) as c:
            out['version']=c.rows('SELECT version() AS v')[0]['v']
            assert out['version']=='26.10.2.103'
            for group,data in [('all',rows),('single',[r for r in rows if r[6]==1]),('multi',[r for r in rows if r[6]>1])]:
                if not data or (group!='all' and len(data)==len(rows)):continue
                summary=dict(sessions=len(data),requests=sum(r[6] for r in data),messages=sum(r[5] for r in data),
                            canonical_B=sum(r[7] for r in data),tables={})
                out['cohorts'][group]=summary
                for setting in ['Default','B128']:
                    c.setting=setting
                    tables={}
                    for table in ['arr_api','arr_typ','arr_msg','arr_req']:
                        c.ddl=''
                        part=c.measure(table,data,[0,0])
                        part['ddl']=c.ddl
                        tables[table]=part
                    summary['tables'][setting]=tables
                    print(group,setting,[p['bytes_on_disk'] for p in tables.values()],flush=True)
    with args.output.open('x') as f:json.dump(out,f,indent=2,sort_keys=True);f.write('\n')

if __name__=='__main__':main()
