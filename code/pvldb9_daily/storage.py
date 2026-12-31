"""S15 session order split by date with matched Wide body columns at B128."""
import threading, subprocess, argparse, json, hashlib, http.client, os, platform, re, shutil, sys, tempfile, time, urllib.parse
from pathlib import Path
from contextlib import closing
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from input_rows import Z,ROOT,SAMPLES,run,daily,sha,index,payload
ch=run.ch
ch.HTTP,ch.TCP=18848,19848
MIB=1<<20
class Server(run.Server):
    config=run.Server.config.replace('17179869184',str(21<<30)).replace('<background_pool_size>2','<background_pool_size>1')
    def __enter__(self):
        super().__enter__()
        self.done=threading.Event()
        def watch():
            while not self.done.wait(.25):
                p=subprocess.run(['ps','-o','rss=','-p',f'{os.getpid()},{self.process.pid}'],capture_output=True)
                if sum(map(int,p.stdout.split()))>(4096<<10):
                    print('Stopped for RSS limit',flush=True)
                    self.process.terminate()
                    return
        self.guard=threading.Thread(target=watch,daemon=True)
        self.guard.start()
        return self
    def __exit__(self,*a):
        self.done.set()
        self.guard.join()
        super().__exit__(*a)
class Client(run.Client):
    def request(self,sql,body=b''):
        if shutil.disk_usage(ch.SCRATCH).free<320*MIB:raise RuntimeError('Low disk space')
        args=urllib.parse.urlencode(dict(query=sql,max_threads=1,max_insert_threads=1,input_format_parallel_parsing=0,
            min_insert_block_size_bytes=256*MIB,max_insert_block_size=1024,max_block_size=128,
            max_memory_usage=16<<30,optimize_read_in_order=1,use_query_cache=0))
        self.c.request('POST','/?'+args,body=body,headers={'Content-Type':'application/octet-stream'})
        x=self.c.getresponse()
        if x.status!=200:
            m=re.search(br'Code: (\d+)',x.read())
            raise RuntimeError('HTTP %s code %s at %s'%(x.status,m[1].decode() if m else '?',sql.split(' ')[0]))
        return x
    def execute(self,sql,payload=b''):
        b=self.request(sql,payload).read()
        if b.startswith(b'Code:'):raise RuntimeError('ClickHouse stream error')
        return b
    def measure(self,table,data,counters):
        schema={'arr_api':'api','arr_typ':'api','arr_msg':'msg_local','arr_req':'req_idx'}
        _,second,fields=ch.SCHEMAS[schema[table]]
        if table=='arr_typ':
            fields=fields[:-1]+[('msgs','Array(Tuple(role String, content Nullable(String), tool_name Nullable(String), tokens Int64, ts Float64, usr String))')]
        spec=', '.join('%s %s CODEC(ZSTD(3, 27))'%(k,t) for k,t in fields)
        ddl=(f'CREATE TABLE {table} ({spec}) ENGINE=MergeTree ORDER BY (sid, {second}) SETTINGS '
             'min_compress_block_size=134217728,max_compress_block_size=134217728,old_parts_lifetime=1,cleanup_delay_period=1,'
             'cleanup_delay_period_random_add=0,max_cleanup_delay_period=1,index_granularity=8192')
        if table!='arr_req':ddl+=',min_bytes_for_wide_part=0,min_rows_for_wide_part=0'
        self.execute(ddl)
        self.execute('SYSTEM STOP MERGES '+table)
        if table!='arr_req':
            self.execute('ALTER TABLE '+table+' MODIFY SETTING min_bytes_for_wide_part=2147483648,min_rows_for_wide_part=2000000')
        sent=hashlib.sha256()
        def stream():
            for part in payload(data,table,counters):
                sent.update(part)
                yield part
        self.execute('INSERT INTO '+table+' FORMAT RowBinary',stream())
        where=f"database=currentDatabase() AND table='{table}' AND active"
        initial=int(self.rows('SELECT count() AS n FROM system.parts WHERE '+where)[0]['n'])
        if table!='arr_req':
            self.execute('ALTER TABLE '+table+' MODIFY SETTING min_bytes_for_wide_part=0,min_rows_for_wide_part=0')
        self.execute('SYSTEM START MERGES '+table)
        for _ in range(20):
            self.execute('OPTIMIZE TABLE '+table+' FINAL SETTINGS alter_sync=2,optimize_throw_if_noop=0')
            parts=self.rows('SELECT bytes_on_disk,rows,data_compressed_bytes,data_uncompressed_bytes,level,part_type FROM system.parts WHERE '+where)
            if len(parts)==1:break
            time.sleep(.25)
        part,=parts
        assert int(part['rows'])==counters[0]==sum(r[5 if table=='arr_msg' else 6] for r in data)
        if table=='arr_api':assert counters[1]==sum(r[7] for r in data)
        if table!='arr_req':assert part['part_type']=='Wide'
        received=hashlib.sha256()
        stream=self.request(f'SELECT * FROM {table} ORDER BY sid,{second} FORMAT RowBinary')
        while chunk:=stream.read(2*MIB):received.update(chunk)
        assert sent.digest()==received.digest()
        src=self.rows('SELECT path FROM system.parts WHERE '+where)[0]['path']
        base=Path(src).resolve()
        assert base.is_relative_to(ch.SCRATCH)
        blocks=[]
        for binfile in base.glob('*.bin'):
            with binfile.open('rb') as f:
                while head:=f.read(25):
                    assert len(head)==25
                    n=int.from_bytes(head[17:21],'little')
                    assert n>=9
                    blocks.append(int.from_bytes(head[21:25],'little'))
                    f.seek(n-9,1)
                assert f.tell()==binfile.stat().st_size
        assert sum(blocks)==int(part['data_uncompressed_bytes'])
        self.execute('DROP TABLE '+table+' SYNC')
        return dict(ddl=ddl,initial_parts=initial,parts=1,stream_sha256=sent.hexdigest(),verified=True,
                    max_frame_input_B=max(blocks),**{k:int(v) if k!='part_type' else v for k,v in part.items()})

def main():
    if not __debug__:raise RuntimeError('Enable assertions')
    ap=argparse.ArgumentParser()
    ap.add_argument('--work',type=Path,default=ROOT)
    ap.add_argument('--days',nargs='+')
    ap.add_argument('--scratch',type=Path)
    args=ap.parse_args()
    work=args.work.resolve()
    os.umask(0o077)
    groups=index(work)
    reps=['2026-01-25','2026-04-21']
    order=['2026-01-25','2026-04-21','ohs21']+[d for d in SAMPLES if d not in reps+['ohs21']]
    order+=sorted(set(groups)-set(order),key=lambda d:sum(r[7] for r in groups[d]))
    out=work/'results/pvldb9_daily/builds'
    temp=args.scratch.resolve() if args.scratch else work/'processed/pvldb9_daily'
    for d in [out,temp]:d.mkdir(exist_ok=True,parents=True)
    for day in (args.days or order):
        assert day in order
        data=None
        for rep in (range(3) if day in reps else [0]):
            path=out/(day+'_'+str(rep)+'.json')
            if path.exists():
                previous=json.loads(path.read_text())
                assert previous['runner']==sha(Path(__file__)) and previous['inputs']==sha(HERE/'input_rows.py')
                continue
            if data is None:data=daily(work,groups,day)
            receipt=dict(day=day,rep=rep,tag=SAMPLES.get(day),started=time.strftime('%FT%TZ',time.gmtime()),
                sessions=len(data),requests=sum(r[6] for r in data),canonical_B=sum(r[7] for r in data),
                messages=sum(r[5] for r in data),index_sha256=sha(work/'processed/pvldb3_scale/index.json'),
                runner=sha(Path(__file__)),inputs=sha(HERE/'input_rows.py'),tables={})
            with tempfile.TemporaryDirectory(dir=temp) as d:
                ch.SCRATCH=Path(d).resolve()
                with Server(ch.SCRATCH,ch.SCRATCH,1,128),closing(Client()) as c:
                    receipt['env']=dict(python=platform.python_version(),pyarrow=run.pa.__version__,
                        zstd=Z.ZSTD_versionNumber(),system=platform.system(),machine=platform.machine(),
                        os_version=platform.mac_ver()[0] or platform.release(),cpu_count=os.cpu_count(),
                        memory_B=os.sysconf('SC_PHYS_PAGES')*os.sysconf('SC_PAGE_SIZE'))
                    receipt['version']=c.rows('SELECT version() AS v')[0]['v']
                    assert receipt['version']=='26.10.2.103'
                    for table in ['arr_msg','arr_req','arr_api']+(['arr_typ'] if day in SAMPLES else []):
                        print(time.strftime('%H:%M:%S'),day,rep,table,flush=True)
                        receipt['tables'][table]=c.measure(table,data,[0,0])
                run.logjson(path,receipt)
        del data
        run.release()
if __name__=='__main__':main()
