"""Check aggregate receipts and regenerate daily storage and prefix tables."""
import argparse, collections, csv, hashlib, io, json, statistics
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
TAGS='v2d0224 v2d0128 v2d0503 v2d0423 v2r0125 v2r0412 v2r0421 ohs21'.split()
SAMPLES={('2026-'+s[-4:-2]+'-'+s[-2:]) if s!='ohs21' else s:s for s in TAGS}
REPEATS={'2026-01-25','2026-04-21'}
def read(path):
    return json.loads(path.read_text())
def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
def output(path,rows):
    stream=io.StringIO()
    writer=csv.DictWriter(stream,list(rows[0]),lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    if path.exists():
        assert path.read_bytes()==stream.getvalue().encode(),path
    else:
        with path.open('xb') as f:f.write(stream.getvalue().encode())
def rate(a,b):
    return f'{100*a/b:.8f}'

def prefix(root):
    data=read(root/'prefix.json')
    assert data['script']==sha(HERE/'prefix.py')
    samples=data['samples']
    assert set(samples)==set(TAGS)
    rows=[]
    for tag in TAGS+['all']:
        r=samples[tag] if tag!='all' else {k:sum(l[k] for l in samples.values()) for k in samples[TAGS[0]]}
        n=r['requests']-r['sessions']
        for test in ['canonical','role_content']:
            t=r[test+'_transitions']
            assert t==r[test+'_mismatch']+r[test+'_shorter']
            assert 0<=r[test+'_sessions']<=min(t,r['multicall'])<=n
        row=dict(sample=tag,adjacent_pairs=n,**r,
            changed_sessions_pct=rate(r['canonical_sessions'],r['sessions']),
            changed_multicall_pct=rate(r['canonical_sessions'],r['multicall']),
            changed_transitions_pct=rate(r['canonical_transitions'],n))
        rows.append(row)
    output(root/'prefix.csv',rows)
    print('Prefix changes',rows[-1])
    return samples

def storage(root,samples):
    stage=read(ROOT/'results/pvldb3_scale/stage.json')
    builds={}
    runner=sha(HERE/'storage.py')
    inputs=sha(HERE/'input_rows.py')
    for p in sorted((root/'builds').glob('*.json')):
        x=read(p)
        d=x['day']
        rep=x['rep']
        assert p.stem==d+'_'+str(rep) and x['tag']==SAMPLES.get(d)
        assert x['runner']==runner and x['inputs']==inputs
        assert x['index_sha256']==stage['index'] and x['version']=='26.10.2.103'
        assert x['env']['zstd']==10507
        if d in SAMPLES:
            ref=samples[SAMPLES[d]]
            assert x['requests']==ref['requests'] and x['sessions']==ref['sessions']
            assert x['canonical_B']==read(ROOT/'results/pvldb_source_oracle/20261227'/(SAMPLES[d]+'.json'))['canonical_B']
        t=x['tables']
        assert set(t)=={'arr_api','arr_msg','arr_req'}|({'arr_typ'} if d in SAMPLES else set())
        for table,part in t.items():
            assert part['parts']==1 and part['verified'] and part['initial_parts']>=1
            assert part['rows']==x['messages' if table=='arr_msg' else 'requests']
            assert 0<part['max_frame_input_B']<=128<<20
            assert 0<part['data_compressed_bytes']<=part['bytes_on_disk']
            assert 'CODEC(ZSTD(3, 27))' in part['ddl']
            assert 'min_compress_block_size=134217728,max_compress_block_size=134217728' in part['ddl']
            if table!='arr_req':
                assert part['part_type']=='Wide' and 'min_bytes_for_wide_part=0,min_rows_for_wide_part=0' in part['ddl']
        builds.setdefault(d,[]).append(x)
    assert len(builds)==22 and set(SAMPLES)<=set(builds)
    rows=[]
    for d,r in sorted(builds.items()):
        assert [x['rep'] for x in r]==([0,1,2] if d in REPEATS else [0])
        x=r[0]
        t=x['tables']
        for table in t:
            for other in r[1:]:
                assert other['tables'][table]['stream_sha256']==t[table]['stream_sha256']
                assert other['tables'][table]['ddl']==t[table]['ddl']
        def size(y,k):return y['tables'][k]['bytes_on_disk']
        a=size(x,'arr_api')
        m=size(x,'arr_msg')
        i=size(x,'arr_req')
        b=m+i
        u=size(x,'arr_typ') if d in SAMPLES else None
        compressed=t['arr_api']['data_compressed_bytes']-sum(t[k]['data_compressed_bytes'] for k in ('arr_msg','arr_req'))
        overhead=a-b-compressed
        if len(r)>1:
            print(d,'max - min bytes by table',{k:max(size(y,k) for y in r)-min(size(y,k) for y in r) for k in t})
        rows.append(dict(day=d,sample=SAMPLES.get(d,''),builds=len(r),sessions=x['sessions'],
            requests=x['requests'],canonical_B=x['canonical_B'],messages=x['messages'],
            json_B=a,typed_B=u,msg_table_B=m,request_index_B=i,message_B=b,
            json_minus_message_compressed_B=compressed,json_minus_message_remaining_B=overhead,
            vs_json_pct=rate(a-b,a),vs_typed_pct=rate(u-b,u) if u else ''))
    days=[r for r in rows if r['day']!='ohs21']
    assert [sum(r[k] for r in days) for k in ['sessions','requests','canonical_B','messages']]==[*stage['counts'],stage['messages']]
    output(root/'storage.csv',rows)
    original=[r for r in rows if r['sample']]
    for k,focus in [('json',days),('json',[r for r in days if not r['sample']]),('json',original),('typed',original)]:
        totals=[float(r[f'vs_{k}_pct']) for r in focus]
        print(k,len(focus),'min, median, max',min(totals),statistics.median(totals),max(totals),'nonpositive',[r['day'] for r,s in zip(focus,totals) if s<=0])
def main():
    if not __debug__:raise RuntimeError('Enable assertions')
    parser=argparse.ArgumentParser()
    parser.add_argument('root',nargs='?',type=Path,default=ROOT/'results/pvldb9_daily')
    parser.add_argument('--prefix-only',action='store_true')
    args=parser.parse_args()
    samples=prefix(args.root)
    if not args.prefix_only:storage(args.root,samples)
if __name__=='__main__':main()
