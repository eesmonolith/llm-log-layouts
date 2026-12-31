#!/usr/bin/env python3
"""Rebuild session-keyed B128 FINAL tables, retain only aggregate receipts and private parts.

Use python3.11 -I code/pvldb_mechanism/rebuild_eight.py --scratch $(mktemp -d) ...
One table group at a time using the rev9 schemas, timestamp permutation, first-occurrence
message order and Arrow data. Multiple adjacent rev9 batches can be coalesced to bound
the number of small parts. This is a physical rebuild, not a recovered historical part.
"""
from contextlib import closing, ExitStack
import argparse, collections, hashlib, http.client, json, os, platform, re, shutil
import struct, subprocess, sys, tempfile, time, urllib.parse
from pathlib import Path
import numpy as np
import pyarrow as pa
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(HERE),str(HERE.parent/'eab_rev9')]
import native_pilot as npilot
import common9 as C
BASE = ROOT/'results/pvldb_mechanism/20261227'
DEST = BASE/'native_eight/receipts'
# eab_arrival/layouts.py CH_SET without bringing in unrelated DB drivers
CH_SET = ('old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, '
          'max_cleanup_delay_period = 1')
DB='eab9'
KEYS={'arr_api':'api','arr_msg':'msg_local','arr_req':'req_idx'}

def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream,'sha256').hexdigest()

class Server(npilot.Server):
    config = npilot.Server.config.replace('<background_pool_size>4','<background_pool_size>2')

class Client:
    def __init__(self):
        self.c = http.client.HTTPConnection('127.0.0.1', npilot.HTTP, timeout=300)
    def close(self):
        self.c.close()
    def command(self, sql, data=b''):
        if shutil.disk_usage(npilot.SCRATCH).free < 1536 * (1<<20):
            raise RuntimeError('Private scratch has less than 1.5 GiB free')
        settings=dict(query=sql,max_memory_usage=6000000000)
        if sql.startswith('SELECT'):settings['max_threads']=1
        args=urllib.parse.urlencode(settings)
        self.c.request('POST','/?'+args,body=data,headers={'Content-Type':'application/octet-stream'})
        x=self.c.getresponse()
        body=x.read()
        if x.status!=200 or body.startswith(b'Code:'):
            code=re.search(br'Code: (\d+)',body)
            raise RuntimeError('HTTP %s engine %s' % (x.status,code[1].decode() if code else '?'))
        return body
    def rows(self,sql):
        return [json.loads(x) for x in self.command(sql+' FORMAT JSONEachRow').splitlines()]
    def arrow(self,table,t):
        if t.num_rows==0:return
        buf=pa.BufferOutputStream()
        with pa.ipc.new_file(buf,t.schema) as writer:writer.write_table(t)
        self.command('INSERT INTO '+DB+'.'+table+' FORMAT Arrow', memoryview(buf.getvalue()))

def blocks(path):
    codecs=collections.Counter()
    raw, compressed=[],[]
    with path.open('rb') as f:
        while header:=f.read(25):
            method,n,l=struct.unpack_from('<BII',header,16)
            assert n>=9 and l>0
            codecs[f'{method:02x}']+=1
            raw.append(l)
            compressed.append(n)
            f.seek(n-9,1)
        assert f.tell()==path.stat().st_size==sum(compressed)+16*len(compressed)
    return dict(file=path.name,stored_bytes=path.stat().st_size,raw_bytes=sum(raw),codecs=dict(codecs),
                blocks=raw,compressed=compressed,sha256=digest(path))

def inspect(c,name,dest,count):
    where=f"database='{DB}' AND table='{name}' AND active"
    part,=c.rows('SELECT path,part_type,bytes_on_disk,rows,data_compressed_bytes,data_uncompressed_bytes,level,marks FROM system.parts WHERE '+where)
    source=Path(part.pop('path')).resolve()
    assert source.is_relative_to(npilot.SCRATCH)
    assert int(part['rows'])==count
    cols=c.rows('SELECT column, column_data_compressed_bytes AS compressed, column_data_uncompressed_bytes AS uncompressed FROM system.parts_columns WHERE '+where+' ORDER BY column')
    files=[blocks(p) for p in sorted(source.glob('*.bin'))]
    assert sum(x['stored_bytes'] for x in files)==int(part['data_compressed_bytes'])
    assert sum(x['raw_bytes'] for x in files)==int(part['data_uncompressed_bytes'])
    anc={p.name:p.stat().st_size for p in sorted(source.iterdir()) if p.is_file() and p.suffix!='.bin'}
    shutil.copytree(source,dest)
    return dict(part=part,part_path=str(dest),columns=cols,files=files,ancillary_files=anc)

def run(c,tag,ws,real,view,group,scratch):
    perm, mo, newc, batches = real
    m = np.concatenate([[0],np.cumsum(newc)])
    names=C.make_tables(c,DB,view,'sess','ZSTD(3, 27)',128,'none',None,CH_SET)
    for name in names:c.command(f'SYSTEM STOP MERGES {DB}.{name}')
    chunks=[(batches[j][0],batches[min(j+group,len(batches))-1][1]) for j in range(0,len(batches),group)]
    for a,b in chunks:
        idx=pa.array(perm[a:b])
        if view=='req':
            c.arrow('arr_api',ws.api.take(idx))
        else:
            t=ws.msg.take(pa.array(mo[int(m[a]):int(m[b])]))
            c.arrow('arr_msg',t.rename_columns(['usr' if n=='user' else n for n in t.column_names]))
            c.arrow('arr_req',ws.req.take(idx))
    if view=='req':
        # The immutable input has already been submitted; release its read buffers before merge.
        ws.api=None
        pa.default_memory_pool().release_unused()
    initial=c.rows(f"SELECT table,count() AS n, sum(bytes_on_disk) AS bytes FROM system.parts WHERE database='{DB}' AND active GROUP BY table")
    print(tag,view,'premerge',initial,flush=True)
    if (scratch.parent/'keep-merge-inputs').exists():
        # Optional temporary inputs for reproducing a different historical merge schedule.
        inputs=c.rows(f"SELECT table,name,path,data_uncompressed_bytes,rows FROM system.parts WHERE database='{DB}' AND active ORDER BY table,min_block_number")
        for row in inputs:
            source=Path(row.pop('path')).resolve()
            assert source.is_relative_to(npilot.SCRATCH)
            shutil.copytree(source,scratch/'inputs'/row['table']/row['name'],copy_function=os.link)
        (scratch/'inputs'/(view+'.json')).write_text(json.dumps(inputs))
    for name in names:c.command(f'SYSTEM START MERGES {DB}.{name}')
    # Settle until stable; a transient background merge may otherwise race OPTIMIZE.
    end=time.monotonic()+150
    last,stable=None,0
    while time.monotonic()<end:
        time.sleep(2.)
        status=c.rows(f"SELECT table,count() AS n,sum(bytes_on_disk) AS bytes FROM system.parts WHERE database='{DB}' AND active GROUP BY table ORDER BY table")
        busy=c.rows(f"SELECT count() n FROM system.merges WHERE database='{DB}'")[0]
        stable=stable+1 if last==status and int(busy['n'])==0 else 0
        last=status
        if stable>=3:break
    print(tag,view,'merged',status,flush=True)
    out={}
    for n in names:
        c.command(f'OPTIMIZE TABLE {DB}.{n} FINAL SETTINGS alter_sync=2,optimize_throw_if_noop=0')
        key=KEYS[n]
        count=ws.msg.num_rows if key=='msg_local' else ws.req.num_rows
        v=inspect(c,n,scratch/key,count)
        v['initial_parts']=int(next(x['n'] for x in initial if x['table']==n))
        v['premerge_bytes']=int(next(x['bytes'] for x in initial if x['table']==n))
        v['adjacent_batches_per_insert']=group
        out[key]=v
        print(tag,key,v['part'],flush=True)
    return out

def load_window(tag, stage, prior):
    """Use one contiguous Arrow buffer on the 3.3 GB sample to avoid double buffering."""
    if tag!='v2d0128':
        return C.Win(tag)
    import pyarrow.parquet as pq
    from unittest.mock import patch
    original=pq.read_table
    def read_table(path,*args,**kw):
        if Path(path)!=(stage/'api.parquet'):
            return original(path,*args,**kw)
        assert not args and not kw
        src=pq.ParquetFile(path)
        n=src.metadata.num_rows
        raw=pa.allocate_buffer(prior['body_B_without_framing'])
        dst=memoryview(raw).cast('B')
        off=np.zeros(n+1,dtype=np.int64)
        k=pos=0
        tables=[]
        for b in src.iter_batches(batch_size=256,use_threads=False):
            a=b.column('body')
            assert a.type==pa.large_string() and not a.null_count
            x=np.frombuffer(a.buffers()[1],dtype=np.int64,count=len(a)+1,offset=8*a.offset)
            length=int(x[-1]-x[0])
            dst[pos:pos+length]=memoryview(a.buffers()[2]).cast('B')[int(x[0]):int(x[-1])]
            off[k:k+len(a)+1]=pos+x-x[0]
            pos+=length
            k+=len(a)
            tables.append(b.select([name for name in b.schema.names if name!='body']))
        assert k==n and pos==raw.size
        body=pa.Array.from_buffers(pa.large_string(),n,[None,pa.py_buffer(off),raw])
        return pa.Table.from_batches(tables).combine_chunks().append_column('body',body)
    with patch.object(pq,'read_table',read_table):
        return C.Win(tag)


# Replays selected from historical i1 merge receipts (see design notes). Each
# (lo,hi) is an inclusive span of 1-based premerge part indices. Reusing a span
# means another pass over the single previously merged part. Only the first
# level is inserted directly; each subsequent level reuses these physical parts.
REPLAY={
    ('v2r0421','arr_req'):('9ce357af',[(1,99),(100,171),(1,172)]),
    ('v2d0128','arr_req'):('b9907667',[(1,99),(100,141),(142,240),(244,342),(343,381),(382,480),(481,523),(524,622),(623,721),(722,808),(1,808),(1,809)]),
    ('ohs21','arr_msg'):('8d81a734',[(5,60),(61,85),(86,159),(160,190),(191,289),(290,318),(319,389),(390,446),(447,545),(1,545),(1,545)]),
    ('ohs21','arr_req'):('ffea39b0',[(2,100),(101,199),(200,298),(299,397),(398,442),(443,541),(1,545),(1,545)]),
    ('v2d0128','arr_msg'):('08f29094',[(1,67),(68,138),(139,165),(166,176),(177,238),(239,266),(267,296),(297,365),
      (366,370),(366,389),(390,414),(366,430),(431,463),(470,478),(464,521),(522,543),(544,564),(544,579),(580,590),(591,642),
      (643,650),(651,749),(750,808),(68,808),(1,809)]),
    ('ohs21','arr_api'):('c24aade8',[(1,99),(100,142),(143,241),(242,340),(341,439),(440,477),(478,544),(1,544),(1,545)]),
    ('v2d0128','arr_api'):('31a167f7',[(1,43),(44,142),(143,176),(177,275),(276,373),(374,469),(470,480),(481,579),(582,657),(658,664),(665,763),(764,809),(1,809),(1,809)]),
    ('v2r0421','arr_api'):('09557e2e',[(3,99),(100,109),(110,170),(1,172)]),
    ('v2r0421','arr_msg'):('d2bc8d93',[(1,69),(73,171),(1,172)]),
    ('v2d0423','arr_api'):('a156ee4a',[(1,42),(43,141),(142,239),(240,338),(339,386),(387,435),(1,436),(1,436)]),
    ('v2d0224','arr_msg'):('a6f6fd59',[(2,10),(11,55),(56,64),(65,93),(94,101),(102,200),(201,257),(258,356),(357,429),(430,458),(1,458),(1,459)]),
}

def manual(c,tag,table,scratch,source,receipt,refresh=None):
    import csv
    key=KEYS[table]
    view='req' if table=='arr_api' else 'msg'
    uuid,spans=REPLAY[tag,table]
    merge_log=ROOT/'results/eab/rev10/e0/draft9_out/rev9_partlog_merges.csv'
    with merge_log.open() as f:
        historical=[x for x in csv.DictReader(f) if x['uuid'].startswith(uuid) and x['error']=='0']
    assert tag=='v2d0128' or len(historical)==len(spans)
    # Source parts are rebuilt with the rev9 4 MiB / 1000-request batch protocol.
    full=receipt['layout'].get(key) or receipt['premerge_only'][key]
    parts=[a for a in json.loads((source/(view+'.json')).read_text()) if a['table']==table]
    assert full['adjacent_batches_per_insert']==1
    assert len(parts)==full['initial_parts']
    active=[dict(lo=k,hi=k,path=source/table/a['name'],rows=a['rows'],
                 raw=a['data_uncompressed_bytes'],level=0) for k,a in enumerate(parts,1)]
    # Setting both limits below one part prevents automatic background merges.
    # OPTIMIZE FINAL merges the attached operands without this soft limit.
    chset=CH_SET+', max_bytes_to_merge_at_min_space_in_pool=1, max_bytes_to_merge_at_max_space_in_pool=1'
    audit=[]
    for step,(lo,hi) in enumerate(spans):
        if refresh and step:c=refresh()
        src=[a for a in active if lo<=a['lo'] and a['hi']<=hi]
        assert src[0]['lo']==lo and src[-1]['hi']==hi
        assert all(b['lo']==a['hi']+1 for a,b in zip(src,src[1:]))
        C.make_tables(c,DB,view,'sess','ZSTD(3, 27)',128,'none',None,chset)
        tbl=DB+'.'+table
        data=Path(c.rows(f"SELECT data_paths[1] AS base FROM system.tables WHERE database='{DB}' AND name='{table}'")[0]['base']).resolve()
        assert data.is_relative_to(npilot.SCRATCH)
        for a in src:
            pname=f"all_{a['lo']}_{a['hi']}_{a['level']}"
            shutil.copytree(a['path'],data/'detached'/pname,copy_function=os.link)
        c.command(f"ALTER TABLE {tbl} ATTACH PARTITION tuple()")
        q=f"FROM system.parts WHERE active AND database='{DB}' AND table='{table}'"
        attached=c.rows(f"SELECT rows,data_uncompressed_bytes {q} ORDER BY min_block_number")
        assert len(attached)==len(src)
        assert collections.Counter((x['rows'],x['data_uncompressed_bytes']) for x in attached)==collections.Counter((a['rows'],a['raw']) for a in src)
        c.command(f'OPTIMIZE TABLE {tbl} FINAL SETTINGS alter_sync=2,optimize_throw_if_noop=0')
        if hasattr(c,'reset_for_inspection'):c=c.reset_for_inspection()
        part,=c.rows(f'SELECT rows,data_uncompressed_bytes,bytes_on_disk,level,path {q}')
        assert part['rows']==sum(a['rows'] for a in src)
        target=scratch/f'merge_{step}'
        srcpath=Path(part['path']).resolve()
        assert srcpath.is_relative_to(npilot.SCRATCH)
        shutil.copytree(srcpath,target,copy_function=os.link)
        active=[a for a in active if a not in src]+[dict(lo=lo,hi=hi,path=target,rows=part['rows'],raw=part['data_uncompressed_bytes'],level=part['level'])]
        active.sort(key=lambda x:x['lo'])
        marks=sum(blocks(p)['raw_bytes'] for p in target.iterdir() if p.suffix.startswith('.cmrk') or p.suffix=='.cidx')
        obs=dict(fanin=len(src),input_data_uncompressed_B=sum(a['raw'] for a in src),out_B=part['bytes_on_disk'],out_unc_B=part['data_uncompressed_bytes']+marks)
        # Read the actual merge events too. LowCardinality dictionaries can
        # make the logical read size differ from the serialized input lengths.
        new_uuid=c.rows(f"SELECT uuid FROM system.tables WHERE database='{DB}' AND name='{table}'")[0]['uuid']
        for attempt in range(8):
            c.command("SYSTEM FLUSH LOGS")
            events=c.rows(f"SELECT read_bytes,size_in_bytes,bytes_uncompressed,length(merged_from) AS n FROM system.part_log WHERE table_uuid='{new_uuid}' AND event_type='MergeParts' AND error=0")
            if events:break
            time.sleep(.1)
        if events:
            event,=events
            assert (event['size_in_bytes'],event['bytes_uncompressed'],event['n'])==(obs['out_B'],obs['out_unc_B'],obs['fanin']),(event,obs)
            obs['read_unc_B']=event['read_bytes']
        else:
            # Keep a missing engine log distinguishable from observed sizes.
            obs['read_unc_B']=None
        ok=next((x for x in historical if all(int(x[k])==obs[k] for k in ['fanin','out_B','out_unc_B','read_unc_B'])),None)
        if ok: historical.remove(ok)
        audit.append(dict(lo=lo,hi=hi,exact_log_match=bool(ok),historical_read_unc_B=int(ok['read_unc_B']) if ok else None,**obs))
        print(tag,table,'replay',audit[-1],flush=True)
        (scratch/'step_log.json').write_text(json.dumps(audit,indent=2)+'\n')
    assert len(active)==1
    output=inspect(c,table,scratch/key,full.get('part',full)['rows'])
    for k in ['initial_parts','premerge_bytes','adjacent_batches_per_insert']:output[k]=full[k]
    return dict(receipt,state='final',status='Replayed selected table',layout={key:output},replay=dict(uuid_prefix=uuid,steps=audit,all_successful_events_match=not historical and all(x["exact_log_match"] for x in audit),
                     automatic_merge_byte_limits=[1,1],source_input=str(source)))

def make_inputs(c,tag,table,stage,prior,folder,receipt):
    """Rematerialize a missing temporary part sequence for one table only."""
    key=KEYS[table]
    view='req' if table=='arr_api' else 'msg'
    w=load_window(tag,stage,prior)
    if view=='msg':
        w.ws.api=None
        pa.default_memory_pool().release_unused()
    perm,mo,newc,batches=w.orders['real']
    m=np.concatenate([[0],np.cumsum(newc)])
    C.make_tables(c,DB,view,'sess','ZSTD(3, 27)',128,'none',None,CH_SET)
    c.command(f'SYSTEM STOP MERGES {DB}.{table}')
    for a,b in batches:
        if table=='arr_api':t=w.ws.api.take(pa.array(perm[a:b]))
        elif table=='arr_req':t=w.ws.req.take(pa.array(perm[a:b]))
        else:
            t=w.ws.msg.take(pa.array(mo[int(m[a]):int(m[b])]))
            t=t.rename_columns(['usr' if n=='user' else n for n in t.column_names])
        c.arrow(table,t)
    del w
    pa.default_memory_pool().release_unused()
    rows=c.rows(f"SELECT table,name,path,data_uncompressed_bytes,bytes_on_disk,rows FROM system.parts WHERE database='{DB}' AND active AND table='{table}' ORDER BY min_block_number")
    full=receipt['layout'].get(key) or receipt['premerge_only'][key]
    assert len(rows)==full['initial_parts']
    assert sum(a['bytes_on_disk'] for a in rows)==full['premerge_bytes']
    for row in rows:
        path=Path(row.pop('path')).resolve()
        assert path.is_relative_to(npilot.SCRATCH)
        shutil.copytree(path,folder/table/row['name'],copy_function=os.link)
    (folder/(view+'.json')).write_text(json.dumps(rows))
    print('Original input parts ready',folder,flush=True)

def replay_one(args,tag,stage,prior,scratch,dest,hashes):
    Server.config=Server.config.replace('<timezone>UTC</timezone>','<timezone>UTC</timezone><part_log><database>system</database><table>part_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></part_log>')
    table=args.replay
    path=dest/(tag+'.json')
    if not path.exists():path=dest/'partial'/(tag+'.json')
    receipt=json.loads(path.read_text())
    assert receipt['staged_inputs_sha256']==hashes
    replay=dest/args.replay_dir
    replay.mkdir(exist_ok=True)
    path=replay/(tag+'_'+KEYS[table]+'.json')
    if path.exists():raise FileExistsError(path)
    saved=Path(receipt['layout'].get('api',{}).get('part_path','/missing')).parent/'inputs'
    if not args.inputs and saved.is_relative_to(npilot.SCRATCH) and (saved/table).is_dir():args.inputs=saved
    source=args.inputs or scratch/'inputs'
    with ExitStack() as stack:
        def refresh():
            stack.close()
            tmp=stack.enter_context(tempfile.TemporaryDirectory(dir=scratch))
            service=stack.enter_context(Server(Path(tmp),stage,1,0))
            c=stack.enter_context(closing(Client()))
            assert c.rows('SELECT version() v')[0]['v']==receipt['clickhouse']
            c.command(f'CREATE DATABASE {DB}')
            if args.restart_inspect:
                def restart():
                    c.close()
                    service.stop()
                    service.__enter__()
                    return stack.enter_context(closing(Client()))
                c.reset_for_inspection=restart
            return c
        c=refresh()
        if not args.inputs:
            make_inputs(c,tag,table,stage,prior,source,receipt)
            if args.fresh_steps:c=refresh()
        rec=manual(c,tag,table,scratch,source,receipt,refresh if args.fresh_steps else None)
        rec['server_memory_B']=args.server_gib<<30
        rec['replay']['fresh_step_servers']=args.fresh_steps
        rec['replay']['restart_for_inspection']=args.restart_inspect
    path.write_text(json.dumps(rec,indent=2)+'\n')
    print('COMPLETE REPLAY',tag,table,scratch,flush=True)

def audit_schedules(dest):
    """Check every forced operation against a distinct archived event, by UUID."""
    import csv
    with (ROOT/'results/eab/rev10/e0/draft9_out/rev9_partlog_merges.csv').open() as f:
        archive=list(csv.DictReader(f))
    fields=('fanin','read_unc_B','out_B','out_unc_B')
    donors={('v2d0128','arr_msg'):'a7a49d71',('v2d0128','arr_req'):'c9a23296'}
    total=matches=inferred=0
    for (tag,table),(prefix,_) in REPLAY.items():
        receipt=dest/'replay'/(tag+'_'+KEYS[table]+'.json')
        if not receipt.exists():continue
        doc=json.loads(receipt.read_text())
        assert doc['replay']['uuid_prefix']==prefix
        donor=donors.get((tag,table))
        def events(u):
            return collections.Counter(tuple(int(row[k]) for k in fields) for row in archive
                                       if row['uuid'].startswith(u) and row['error']=='0' and row['tbl']==table)
        own=events(prefix)
        other=events(donor) if donor else collections.Counter()
        n=m=0
        steps=doc['replay']['steps']
        for obs in steps:
            t=tuple(obs[k] for k in fields)
            if own[t]:
                n+=1
                own[t]-=1
            elif other[t]:
                m+=1
                other[t]-=1
        print(tag,table,'replay_steps',len(steps),'direct_four_field_matches',n,prefix,
              'other_run_four_field_matches',m,donor,'unmatched_original_events',sum(own.values()))
        total+=len(steps)
        matches+=n
        inferred+=m
    print('Totals',total,'original',matches,'other run',inferred,'unmatched',total-matches-inferred)

def main():
    if len(sys.argv)==3 and sys.argv[1]=='--audit-schedules':
        return audit_schedules(Path(sys.argv[2]))
    ap=argparse.ArgumentParser()
    ap.add_argument('sample',choices=C.INDEP)
    ap.add_argument('--scratch',type=Path,required=True)
    ap.add_argument('--dest',type=Path,default=DEST)
    ap.add_argument('--group',type=int,default=1)
    ap.add_argument("--server-gib",type=int,default=8)
    ap.add_argument('--fresh-steps',action='store_true')
    ap.add_argument('--restart-inspect',action='store_true')
    ap.add_argument('--replay',choices=KEYS)
    ap.add_argument('--inputs',type=Path)
    ap.add_argument('--replay-dir',default='replay')
    args=ap.parse_args()
    if args.group<1 or not (1<=args.server_gib<=24):ap.error('Invalid group or memory cap')
    if args.restart_inspect and not args.fresh_steps:ap.error('Use --restart-inspect with --fresh-steps')
    if args.replay and (args.sample,args.replay) not in REPLAY:ap.error('No schedule for that sample and table')
    if args.inputs and not args.inputs.resolve().is_relative_to(args.scratch.resolve()):
        ap.error('Inputs must be inside the private scratch directory')
    Server.config=Server.config.replace("8589934592",str(args.server_gib<<30))
    tag=args.sample
    npilot.SCRATCH=args.scratch.resolve()
    assert (npilot.SCRATCH.stat().st_mode & 0o077)==0
    dest=args.dest.resolve()
    dest.mkdir(exist_ok=True,parents=True)
    receipt=dest/(tag+'.json')
    if not args.replay and receipt.exists():raise FileExistsError(receipt)
    scratch=Path(tempfile.mkdtemp(prefix=tag+'-',dir=npilot.SCRATCH))
    stage=ROOT/'processed/eab'/C.WINDOWS[tag]/tag
    prior=json.loads((BASE/'serializations'/(tag+'.json')).read_text())
    hashes={name:digest(stage/name) for name in set(prior['staged_inputs_sha256'])|{'calls.parquet','sessions.parquet'}}
    assert all(hashes[k]==v for k,v in prior['staged_inputs_sha256'].items())
    if args.replay:
        return replay_one(args,tag,stage,prior,scratch,dest,hashes)
    w=load_window(tag,stage,prior)
    pa.default_memory_pool().release_unused()
    assert w.ws.api.num_rows==prior['canonical_requests_verified']
    assert int(w.ws.body_len.sum())==prior['body_B_without_framing']
    versions=dict(os=platform.platform(),cpu=subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'],text=True).strip(),
                  ram_B=int(subprocess.check_output(['sysctl','-n','hw.memsize'])),python=platform.python_version(),pyarrow=pa.__version__,numpy=np.__version__)
    rec=dict(tag=tag,staged_inputs_sha256=hashes,block_mib=128,codec='ZSTD(3, 27)',key='sess',order='real',state='final',layout={},
             environment=versions,original_batches=len(w.orders['real'][-1]),server_memory_B=args.server_gib<<30,background_pool_size=2)
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        with Server(Path(tmp),stage,1,0), closing(Client()) as c:
            rec['clickhouse']=c.rows('SELECT version() v')[0]['v']
            c.command(f'CREATE DATABASE {DB}')
            for view in ['req','msg']:
                rec['layout'].update(run(c,tag,w.ws,w.orders['real'],view,args.group,scratch))
                (scratch/'partial.json').write_text(json.dumps(rec,indent=2)+'\n')
    receipt.write_text(json.dumps(rec,indent=2)+'\n')
    print('COMPLETE',tag,scratch,flush=True)
if __name__=='__main__':main()
