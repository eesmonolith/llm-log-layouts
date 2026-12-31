"""Replay the S1 timestamps with a Wide payload. Save only aggregate receipts."""
from pathlib import Path
from contextlib import closing
import argparse,sys,json,time,tempfile,platform,shutil,re
HERE=Path(__file__).resolve().parent
sys.path[:0]=[str(HERE),str(HERE.parent)]
from edits import ROOT,run,ch,pa,TAG,sweep,WideClient
from eab_arrival import core
from eab_rev4.realorder import real_order
import numpy as np
import pyarrow.parquet as pq

class Client(WideClient):
    def execute(self,sql,payload=b''):
        if sql.startswith('CREATE TABLE '):
            if self.order=='time':
                sql=sql.replace(') ENGINE=',', seq UInt64 CODEC(ZSTD(3, 27))) ENGINE=')
                sql=re.sub(r'ORDER BY \(sid, \w+\)','ORDER BY (seq)',sql)
            if self.default:
                sql=sql.replace('ZSTD(3, 27)','ZSTD(3)').replace('min_compress_block_size=134217728','min_compress_block_size=65536').replace('max_compress_block_size=134217728','max_compress_block_size=1048576')
        return super().execute(sql,payload)

def streams(work,key):
    core.PROCESSED=str(work/'processed/eab')
    w=core.WS('exgentic',TAG)
    ts=pq.read_table(Path(w.d)/'calls.parquet',columns=['ts'])['ts'].to_numpy()
    perm=real_order(w,ts)[0]
    mo,n=w.message_order(perm)
    first=np.concatenate([[0],np.cumsum(n)])
    seq=np.arange(len(perm),dtype=np.uint64)
    bounds=w.batches(perm)
    assert len(bounds)==16
    m=w.msg.rename_columns(['usr' if x=='user' else x for x in w.msg.column_names])
    def tables(name,table,order,sequences,limits):
        for a,b in limits:
            if a==b:continue
            t=table.take(pa.array(order[a:b]))
            if key=='time':
                t=t.append_column('seq',pa.array(sequences[a:b]))
            yield t
    return dict(api=tables('api',w.api,perm,seq,bounds),
        msg_local=tables('msg_local',m,mo,np.repeat(seq,n),[(first[a],first[b]) for a,b in bounds]),
        req_idx=tables('req_idx',w.req,perm,seq,bounds))

def cell(c,work,stage,setting,key,index,tree,oracle,copy):
    mb={'Default':128,'B128':128,'B16':16}[setting]
    c.default=setting=='Default'
    c.order=key
    c.full=index=='Wide'
    parts={}
    if tree:
        data={k:[t] for k,t in run.node_batches(stage)}
    else:
        data=streams(work,key)
    run.batches=lambda s:s
    for name,batches in data.items():
        part=parts[name]=run.load(c,name,mb,batches)
        q,=c.rows("SELECT path FROM system.parts WHERE active AND database=currentDatabase() AND table='"+name+"'")
        src=Path(q['path']).resolve()
        assert src.is_relative_to(ch.SCRATCH)
        part['streams']=[]
        for i,f in enumerate(sorted(src.glob('*.bin'))):
            part['streams'].append(dict(size_B=f.stat().st_size,sha256=run.sha(f)))
            if copy:
                dest=copy/name
                dest.mkdir(exist_ok=True,parents=True)
                shutil.copyfile(f,dest/(str(i)+'.bin'))
        assert sum(x['size_B'] for x in part['streams'])==part['data_compressed_bytes']
    checks={}
    for layout in (['append'] if tree else ['json','message']):
        checks[layout]=run.verify(c,layout,*oracle)
    for name in parts:
        c.execute('DROP TABLE '+name+' SYNC')
    return dict(parts=parts,request_B=parts.get('api',{}).get('bytes_on_disk'),
        message_B=sum(p['bytes_on_disk'] for k,p in parts.items() if k!='api'),
        lookup_checks_per_layout=len(oracle[0]),search_checks=checks)

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--work',type=Path,default=ROOT)
    a=p.parse_args()
    assert __debug__
    pa.set_cpu_count(1)
    work=a.work.resolve()
    stage=work/'processed/eab/exgentic'/TAG
    ref=json.loads((ROOT/'results/pvldb_source_oracle/20261227'/f'{TAG}.json').read_text())
    assert all(run.sha(stage/k)==v for k,v in ref['staged_sha256'].items())
    assert run.sha(stage/'calls.parquet')=='ece1befc2aaa346c74646fbf6cf679253bcbc29c7e48eb1bbc6cd987ef7551d8'
    words=['Error','AppendCheckNegativeControlQZX']
    ledger,truth=run.source(stage,ref,words)
    oracle=(ledger,words,truth)
    out=work/'results/pvldb8_wide/builds'
    scratch=work/'processed/pvldb8_wide'
    for d in [out,scratch]:d.mkdir(parents=True,exist_ok=True)
    tests=[('B128','sess','Compact',False),('B128','time','Compact',False),
           ('Default','sess','Compact',False),('B128','sess','Wide',False),
           ('B16','sess','Compact',False),('B128','sess','Compact',True),
           ('B16','sess','Compact',True)]
    for rep in range(4):
        for setting,key,index,tree in tests:
            slug=f"{setting}_{key}_{index}_{'tree' if tree else 'pair'}_{rep}"
            path=out/(slug+'.json')
            if path.exists():
                assert json.loads(path.read_text())['runner']==run.sha(Path(__file__))
                continue
            with tempfile.TemporaryDirectory(dir=scratch) as d:
                ch.SCRATCH=Path(d).resolve()
                backup=ch.SCRATCH/'private' if slug=='B128_sess_Compact_pair_1' else None
                with run.Server(ch.SCRATCH,ch.SCRATCH,1,64),closing(Client()) as c:
                    ver=c.rows('SELECT version() AS v')[0]['v']
                    assert ver=='26.10.2.103'
                    start=time.strftime('%FT%TZ',time.gmtime())
                    row=cell(c,work,stage,setting,key,index,tree,oracle,backup)
                row.update(started=start,tag=TAG,setting=setting,key=key,index=index,tree=tree,
                    version=ver,platform=platform.system()+'-'+platform.machine(),python=platform.python_version(),
                    arrow=pa.__version__,runner=run.sha(Path(__file__)),rep=rep,stream_sha256=ref['stream_sha256'])
                if backup:backup.rename(scratch/'private')
                run.logjson(path,row)
                print(slug,row['request_B'],row['message_B'],flush=True)
                run.release()
if __name__=='__main__':main()
