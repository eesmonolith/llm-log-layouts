"""Perturb repeated spans, load both ClickHouse representations and verify all requests."""
import sys,os,re,hashlib,json,random,argparse,tempfile,platform,time,struct,shutil
from contextlib import closing
from pathlib import Path
from collections import defaultdict
import pyarrow as pa, pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE.parent/'pvldb6_append'))
from b128 import Contiguous,run
from trie import canonical,array_bytes
ch=run.ch
ch.HTTP,ch.TCP=18847,19847
run.Server.config=run.Server.config.replace('17179869184',str(21<<30))
TAGS=['v2r0125','v2r0412']
# Both widths use the same eligible positions. Avoid changes in JSON quoting.
SAFE=re.compile(rb'[\x20-\x21\x23-\x5b\x5d-\x7e]{32,}')
RATES=[0,1,5,10,25,50,75,100]
SEEDS=[20261228,20261229,20261230]
def stage_data(work,tag):
    stage=work/'processed/eab/exgentic'/tag
    ref=json.loads((ROOT/'results/pvldb_source_oracle/20261227'/(tag+'.json')).read_text())
    assert all(run.sha(stage/k)==v for k,v in ref['staged_sha256'].items())
    m=pq.read_table(stage/'messages.parquet')
    m=m.rename_columns(['usr' if k=='user' else k for k in m.column_names])
    messages={(x['sid'],x['ord']):x for x in m.to_pylist()}
    r=pq.read_table(stage/'requests.parquet')
    reqs=sorted(r.to_pylist(),key=lambda x:(x['sid'],x['turn']))
    api=pq.ParquetFile(stage/'api.parquet')
    originals={};h=hashlib.sha256()
    for batch in api.iter_batches(batch_size=64,use_threads=False):
        for a in batch.to_pylist():
            body=a.pop('body').encode()
            h.update(struct.pack('<Q',len(body)));h.update(body)
            originals[a['sid'],a['turn']]=a,hashlib.sha256(body).hexdigest(),len(body)
    assert h.hexdigest()==ref['stream_sha256'] and len(reqs)==len(originals)==ref['requests']
    spans={k:[(s.start(),s.end()) for s in SAFE.finditer((v['content'] or '').encode())] for k,v in messages.items()}
    eligible=[];prev={};aligned=0
    for i,x in enumerate(reqs):
        s=x['sid']
        for j,(o,p) in enumerate(zip(x['ords'],prev.get(s,()))):
            a,b=messages[s,o],messages[s,p]
            if a['content'] and b['content'] and (a['role'],a['tool_name'])==(b['role'],b['tool_name']):
                aligned+=1
                if o==p and spans[s,o]: eligible.append((i,j))
        prev[s]=x['ords']
    return messages,reqs,originals,spans,eligible,aligned,(m.schema,r.schema,api.schema_arrow)

def edit(text,ranges,seed,width):
    rng=random.Random(seed)
    count=sum(b-a-31 for a,b in ranges)
    n=rng.randrange(count)
    for a,b in ranges:
        if n<b-a-31:break
        n-=b-a-31
    start=a+n
    x=bytearray(text.encode())
    for j in range(start,start+width):
        v=x[j]
        while v==x[j]:v=rng.choice(b'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789')
        x[j]=v
    return x.decode()

def generate(data,seed,width,rate):
    messages,reqs,originals,spans,eligible,aligned,schemas=data
    m_schema,r_schema,a_schema=schemas
    order=list(eligible);random.Random(seed).shuffle(order)
    chosen=set(order[:round(len(order)*rate/100)])
    prev={};new=[];ix=[];lookup={};next_id=defaultdict(int);encoded={};ledger={};seen=set()
    # Keep the original row identity where it remains unchanged. Reuse any
    # exact recurrence of the same version within the session.
    for i,x in enumerate(reqs):
        s=x['sid']; prior,versions=prev.get(s,([],[]))
        version=[];ids=[];parent=-1
        for j,o in enumerate(x['ords']):
            v=messages[s,o]
            txt=versions[j] if j<len(prior) and prior[j]==o else v['content']
            if (i,j) in chosen:
                txt=edit(txt,spans[s,o],(seed<<36)+(i<<19)+j,width)
                assert txt!=versions[j]
                seen.add((i,j))
            version.append(txt)
            key=s,o,txt
            if key not in lookup:
                z=lookup[key]=next_id[s];next_id[s]+=1
                row=dict(v,content=txt,ord=z,parent=parent)
                new.append(row)
                encoded[s,z]=canonical(row)
            parent=lookup[key];ids.append(parent)
        prev[s]=x['ords'],version
        ix.append(dict(x,ords=ids))
        key=s,x['turn']
        raw=array_bytes([encoded[s,z] for z in ids])
        _,initial,n=originals[key]
        assert len(raw)==n
        ledger[key]=hashlib.sha256(raw).hexdigest()
        if not rate:assert ledger[key]==initial
    assert seen==chosen
    def api():
        for i in range(0,len(ix),64):
            records=[]
            for x in ix[i:i+64]:
                s=x['sid']
                raw=array_bytes([encoded[s,z] for z in x['ords']])
                records.append(dict(originals[s,x['turn']][0],body=raw.decode()))
            yield pa.RecordBatch.from_pylist(records,schema=a_schema)
    return {'api':api(),'msg_local':pa.Table.from_pylist(new,schema=m_schema).to_batches(max_chunksize=1024),
      'req_idx':pa.Table.from_pylist(ix,schema=r_schema).to_batches(max_chunksize=1024)},ledger,dict(
        seed=seed,width=width,pct=rate,eligible=len(eligible),aligned=aligned,edited=len(seen),
        req_count=len(ledger),message_rows=len(new),input_B=sum(a[2] for a in originals.values()))

def cell(c,data,seed,width,rate):
    streams,ledger,stats=generate(data,seed,width,rate)
    tables={}
    for t in streams:
        tables[t]=run.load(c,t,128,streams[t])
        run.release()
    # Reconstruct every queryable JSON request from the two physical paths.
    words=['EditSweepNegativeControlZXQ']
    for layout in ['json','message']:
        assert run.verify(c,layout,ledger,words,[set()])==[0]
        run.release()
    for t in tables:c.execute('DROP TABLE '+t+' SYNC')
    r=tables['api']['bytes_on_disk']; m=tables['msg_local']['bytes_on_disk']+tables['req_idx']['bytes_on_disk']
    return dict(stats,request_B=r,message_B=m,saved_pct=100*(r-m)/r,parts=tables,verified_both=len(ledger))

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--work',type=Path,default=ROOT)
    p.add_argument('--seed',type=int,choices=SEEDS,default=SEEDS[0])
    p.add_argument('--tags',choices=TAGS,nargs='+',default=TAGS)
    p.add_argument('--rates',nargs='+',type=int,default=RATES)
    args=p.parse_args()
    if not __debug__:raise RuntimeError('Enable assertions')
    assert all(0<=n<=100 for n in args.rates)
    out=args.work/'results/pvldb7_edits/cells'
    out.mkdir(parents=True,exist_ok=True)
    scratch=args.work/'processed/pvldb7_edits'
    scratch.mkdir(exist_ok=True,parents=True)
    pa.set_cpu_count(1)
    with tempfile.TemporaryDirectory(dir=scratch) as d:
        ch.SCRATCH=Path(d).resolve()
        with run.Server(ch.SCRATCH,ch.SCRATCH,1,64), closing(Contiguous()) as c:
            ver=c.rows('SELECT version() AS v')[0]['v']
            assert ver=='26.10.2.103'
            for tag in args.tags:
                data=stage_data(args.work,tag)
                print(tag,len(data[4]),data[5],flush=True)
                for rate in args.rates:
                    for width in ([1,32] if rate else [0]):
                        dst=out/f'{tag}_{args.seed}_{rate:03}_{width}.json'
                        if dst.exists():
                            assert json.loads(dst.read_text())['runner']==run.sha(Path(__file__))
                            continue
                        start=time.time()
                        row=cell(c,data,args.seed,width,rate)
                        row.update(tag=tag,version=ver,python=platform.python_version(),arrow=pa.__version__,
                            platform=platform.system()+'-'+platform.machine(),runner=run.sha(Path(__file__)),
                            started=time.strftime('%FT%TZ',time.gmtime(start)))
                        run.logjson(dst,row)
                        print(tag,rate,width,row['message_rows'],round(row['saved_pct'],3),round(time.time()-start,2),flush=True)
                        run.release()
if __name__=='__main__':main()
