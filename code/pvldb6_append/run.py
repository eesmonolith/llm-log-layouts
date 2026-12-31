"""ClickHouse append-only storage experiment, aggregate outputs only."""
from pathlib import Path
from contextlib import closing
import argparse, gc, struct, hashlib, http.client, json, os, platform, re, shutil, sys, tempfile, time, urllib.parse
import pyarrow as pa, pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path[:0]=[str(HERE),str(HERE.parent/'pvldb_mechanism')]
import native_pilot as ch
from trie import canonical,encode,path,array_bytes

WORK=ROOT
TAGS='v2r0125 v2r0412 ohs21 v2r0421 v2d0503 v2d0423 v2d0224 v2d0128'.split()
BATCH=64<<20
ch.HTTP=18647
ch.TCP=19647
class Server(ch.Server):
    config=ch.Server.config.replace('8589934592','17179869184').replace('<background_pool_size>4','<background_pool_size>2')

def sha(f):
    with f.open('rb') as stream:return hashlib.file_digest(stream,'sha256').hexdigest()

def logjson(target,value):
    tmp=target.with_suffix('.tmp')
    tmp.write_text(json.dumps(value,indent=2,sort_keys=True)+'\n')
    tmp.replace(target)

def release():
    gc.collect()
    pa.default_memory_pool().release_unused()

class Client:
    def __init__(self):
        self.c=http.client.HTTPConnection('127.0.0.1',ch.HTTP,timeout=600)
    def close(self):self.c.close()
    def execute(self,sql,payload=b''):
        if shutil.disk_usage(ch.SCRATCH).free<1280*(1<<20): raise RuntimeError('disk guard')
        args=urllib.parse.urlencode(dict(query=sql,max_threads=1,max_block_size=(64 if sql.startswith('SELECT') else 65409),max_insert_threads=1,input_format_parallel_parsing=0,
                                         max_memory_usage=14_000_000_000))
        self.c.request('POST','/?'+args,body=payload,headers={'Content-Type':'application/octet-stream'})
        x=self.c.getresponse()
        raw=x.read()
        if x.status!=200 or raw.startswith(b'Code:'):
            m=re.search(br'Code: (\d+)',raw)
            if m and m[1]==b'241':
                print('CH memory limit',re.findall(br'[0-9.]+ [KMG]iB', raw[:450]), raw[:330].decode(errors='ignore').split('While')[0] if b'memory' in raw[:100].lower() else 'error',flush=True)
            raise RuntimeError('ClickHouse HTTP %s code %s at %s'%(x.status,m[1].decode() if m else '?',sql.split(' ')[0]))
        return raw
    def rows(self,sql):
        return [json.loads(x) for x in self.execute(sql+' FORMAT JSONEachRow').splitlines()]
    def insert(self,name,t):
        buf=pa.BufferOutputStream()
        with pa.ipc.new_file(buf,t.schema) as writer:writer.write_table(t)
        self.execute('INSERT INTO '+name+' FORMAT Arrow',memoryview(buf.getvalue()))

def batches(table):
    chunks=[]
    size=0
    for batch in table:
        chunks.append(batch)
        size+=batch.nbytes
        if size>=BATCH:
            yield pa.Table.from_batches(chunks)
            size=0;chunks=[]
    if chunks:yield pa.Table.from_batches(chunks)

def load(c,table,mb,stream):
    schema=ch.SCHEMAS['req_idx' if table=='tips' else 'msg_local' if table=='nodes' else table]
    _,second,fields=schema
    if table=='tips':fields=fields[:-1]+[('tip','Int32')]
    spec=', '.join('%s %s CODEC(ZSTD(3, %s))'%(k,t,mb.bit_length()+19) for k,t in fields)
    b=mb<<20
    ddl=(f'CREATE TABLE {table} ({spec}) ENGINE=MergeTree ORDER BY (sid, {second}) SETTINGS '
         f'min_compress_block_size={b},max_compress_block_size={b},old_parts_lifetime=1,cleanup_delay_period=1,'
         'cleanup_delay_period_random_add=0,max_cleanup_delay_period=1')
    c.execute(ddl)
    c.execute('SYSTEM STOP MERGES '+table)
    n=0
    for t in batches(stream):
        c.insert(table,t);n+=len(t)
    where=f"database=currentDatabase() AND table='{table}' AND active"
    initial=int(c.rows('SELECT count() AS n FROM system.parts WHERE '+where)[0]['n'])
    c.execute('SYSTEM START MERGES '+table)
    for _ in range(20):
        c.execute('OPTIMIZE TABLE '+table+' FINAL SETTINGS alter_sync=2,optimize_throw_if_noop=0')
        parts=c.rows('SELECT bytes_on_disk,rows,data_compressed_bytes,data_uncompressed_bytes,level,part_type FROM system.parts WHERE '+where)
        if len(parts)==1:break
        time.sleep(.5)
    part,=parts
    assert int(part['rows'])==n
    return dict(ddl=ddl,initial_parts=initial,parts=len(parts),
                **{k:int(v) if k!='part_type' else v for k,v in part.items()})

def q2(c,table,patterns,truth):
    # Unordered distinct session hits, including a negative control.
    assert all(re.fullmatch('[A-Za-z]+',p) for p in patterns)
    if table=='api':
        source="(SELECT sid, tupleElement(arrayJoin(JSONExtract(body,'Array(Tuple(content Nullable(String)))')),'content') AS txt FROM api)"
    else:
        source='(SELECT sid, content AS txt FROM '+table+')'
    expr=', '.join(f"max(position(ifNull(txt,''),'{p}')>0) AS h{i}" for i,p in enumerate(patterns))
    rows=c.rows('SELECT sid,'+expr+' FROM '+source+' GROUP BY sid')
    for i,expected in enumerate(truth):
        found={x['sid'] for x in rows if int(x[f'h{i}'])}
        assert expected==found
    return list(map(len,truth))

def patterns(tag,reference):
    words=[]
    if 'patterns' in reference:
        f=WORK/'processed/pvldb_review2_storage'/('patterns_'+tag+'.json')
        assert sha(f)==reference['patterns']['mac_file_sha256']
        manifest=json.loads(f.read_text())
        words=[r['pattern'] for group in ('rare','medium','common') for r in manifest[group]]
    return words+['Error','AppendCheckNegativeControlQZX']

def source(stage,ref,words):
    ledger={}
    n=0
    h=hashlib.sha256()
    for b in pq.ParquetFile(stage/'api.parquet').iter_batches(batch_size=128,use_threads=False):
        for r in b.to_pylist():
            key=r['sid'],r['turn']
            assert key not in ledger
            v=r['body'].encode()
            n+=len(v)
            h.update(struct.pack('<Q',len(v)))
            h.update(v)
            ledger[key]=hashlib.sha256(v).hexdigest()
    assert h.hexdigest()==ref['stream_sha256']
    assert n==ref['canonical_B'] and len(ledger)==ref['requests']
    truth=[set() for _ in words]
    for b in pq.ParquetFile(stage/'messages.parquet').iter_batches(batch_size=256,columns=['sid','content'],use_threads=False):
        for r in b.to_pylist():
            text=r['content'] or ''
            for j,w in enumerate(words):
                if w in text:truth[j].add(r['sid'])
    if 'q2' in ref:assert list(map(len,truth[:-2]))==[r['source_hits'] for r in ref['q2']]
    assert not truth[-1]
    return ledger,truth

def node_batches(stage):
    m=pq.read_table(stage/'messages.parquet')
    m=m.rename_columns(['usr' if x=='user' else x for x in m.column_names])
    r=pq.read_table(stage/'requests.parquet')
    nodes,tips=encode(m.to_pylist(),r.to_pylist())
    yield 'nodes',pa.Table.from_pylist(nodes,schema=m.schema)
    yield 'tips',pa.Table.from_pylist(tips,schema=pa.schema(list(r.schema)[:-1]+[('tip',pa.int32())]))

def physical(c,stage,layout,mb):
    if layout=='append':
        result={}
        for name,data in node_batches(stage):
            result[name]=load(c,name,mb,data.to_batches(max_chunksize=2048))
        return result
    if layout=='json':
        return {'api':load(c,'api',mb,pq.ParquetFile(stage/'api.parquet').iter_batches(batch_size=128,use_threads=False))}
    result={}
    for name in ['msg_local','req_idx']:
        t=pq.read_table(stage/ch.SCHEMAS[name][0])
        if name=='msg_local': t=t.rename_columns(['usr' if x=='user' else x for x in t.column_names])
        result[name]=load(c,name,mb,t.to_batches(max_chunksize=2048))
    return result

def verify(c,layout,ledger,words,truth):
    if layout=='json':
        got={(r['sid'],r['turn']):r['h'] for r in c.rows('SELECT sid, turn, lower(hex(SHA256(body))) AS h FROM api')}
        assert got==ledger
        return q2(c,'api',words,truth)
    nodes,tips=('nodes','tips') if layout=='append' else ('msg_local','req_idx')
    # B128 may reserve a large decode workspace per stream. Read disjoint
    # projections of the immutable part and rejoin them on the full primary key.
    index={}
    for fields in ['parent,role,tokens,ts','tool_name,usr','content']:
        seen=set()
        for batch in pa.ipc.open_stream(c.execute('SELECT sid,ord,'+fields+' FROM '+nodes+' FORMAT ArrowStream')):
            for m in batch.to_pylist():
                m={k:v.decode() if isinstance(v,bytes) else v for k,v in m.items()}
                key=m['sid'],m['ord']
                assert key not in seen
                seen.add(key)
                if fields=='content':
                    row=index[key]
                    row.update(m)
                    index[key]=(row['parent'],canonical(row))
                else:
                    index.setdefault(key,{}).update(m)
        assert seen==index.keys()
    seen=set()
    for batch in pa.ipc.open_stream(c.execute('SELECT * FROM '+tips+' FORMAT ArrowStream')):
        for t in batch.to_pylist():
            s=t['sid'].decode() if isinstance(t['sid'],bytes) else t['sid']
            key=s,t['turn']
            assert key not in seen
            seen.add(key)
            vals=path(index,s,t['tip']) if layout=='append' else [index[s,o][1] for o in t['ords']]
            assert hashlib.sha256(array_bytes(vals)).hexdigest()==ledger[key]
    assert seen==ledger.keys()
    return q2(c,nodes,words,truth)

def run(output,tag,blocks,layouts,private):
    ref_file=ROOT/'results/pvldb_source_oracle/20261227'/(tag+'.json')
    ref=json.loads(ref_file.read_text())
    stage=WORK/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    assert all(sha(stage/k)==v for k,v in ref['staged_sha256'].items())
    assert ref['source_stable'] and not ref['mismatched_keys'] and not ref['mismatched_bytes']
    words=patterns(tag,ref)
    ledger,truth=source(stage,ref,words)
    release()
    for mb in blocks:
        for layout in layouts:
            target=output/f'{tag}_{mb}_{layout}.json'
            if target.exists():raise FileExistsError(target)
            print(tag,mb,layout,'start',time.strftime('%H:%M:%S'),flush=True)
            with tempfile.TemporaryDirectory(dir=private) as work:
                ch.SCRATCH=Path(work).resolve()
                with Server(ch.SCRATCH,ch.SCRATCH,1,64),closing(Client()) as c:
                    version=c.rows('SELECT version() AS v')[0]['v']
                    assert version=='26.10.2.103'
                    tables=physical(c,stage,layout,mb)
                    release()
                    counts=verify(c,layout,ledger,words,truth)
                    total=sum(t['bytes_on_disk'] for t in tables.values())
                    outcome=dict(tag=tag,layout=layout,setting=f'B{mb}',version=version,storage_B=total,
                           q1_verified=len(ledger),q2_hits=counts,canonical_B=ref['canonical_B'],
                           source_receipt_sha256=sha(ref_file),tables=tables)
                logjson(target,outcome)
                print(tag,mb,layout,total,'ok',time.strftime('%H:%M:%S'),flush=True)
                release()

def main():
    global WORK
    ap=argparse.ArgumentParser()
    ap.add_argument('id',type=str)
    ap.add_argument('--work',type=str,default=None)
    ap.add_argument('--samples',nargs='+',choices=TAGS,default=TAGS)
    ap.add_argument('--blocks',nargs='+',type=int,choices=(16,128),default=[16,128])
    ap.add_argument('--layouts',nargs='+',choices=('json','message','append'),default=['message','append','json'])
    a=ap.parse_args()
    if not __debug__ or not re.fullmatch('[a-zA-Z0-9_]+',a.id):raise ValueError('invalid invocation')
    if a.work:
        WORK=Path(a.work).resolve()
        a.work='<private-workdir>'
    private=WORK/'processed/pvldb6_append'
    private.mkdir(exist_ok=True,parents=True)
    output=WORK/'results/pvldb6_append'/a.id
    output.mkdir(exist_ok=False,parents=True)
    logjson(output/'run.json',dict(args=vars(a),python=sys.version,platform=platform.platform(),arrow=pa.__version__,
           sources={f.name:sha(f) for f in [Path(__file__),HERE/'trie.py',Path(ch.__file__)]},
           batch_bytes=BATCH,seed=None,repetitions=1,utc_start=time.strftime('%FT%TZ',time.gmtime())))
    pa.set_cpu_count(1)
    for tag in a.samples:run(output,tag,a.blocks,a.layouts,private)
    logjson(output/'complete.json',dict(cells=len(a.samples)*len(a.blocks)*len(a.layouts),utc_end=time.strftime('%FT%TZ',time.gmtime())))

if __name__=='__main__':main()
