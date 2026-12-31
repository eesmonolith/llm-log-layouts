"""Validate Jan 25 from receipts alone. No network, database or source data required."""
from pathlib import Path
from collections import defaultdict
import statistics as st,csv,json,sys,hashlib
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def read(p):return json.loads(p.read_text())
def emit(p,rows):
    import io
    out=io.StringIO()
    w=csv.DictWriter(out,fieldnames=list(rows[0]),lineterminator='\n')
    w.writeheader();w.writerows(rows)
    if p.exists():assert p.read_text()==out.getvalue(),p.name
    else:
        with p.open('x') as f:f.write(out.getvalue())

def verify(p,setting='B128',index='Compact'):
    assert p['part_type']==index and p['parts']==1 and p['rows']>0
    ddl=p['ddl']
    if index=='Wide':
        assert 'min_bytes_for_wide_part=0,min_rows_for_wide_part=0' in ddl
    size={'Default':1,'B16':16,'B128':128}[setting]<<20
    assert f'max_compress_block_size={size}' in ddl
    codec={'Default':'ZSTD(3)','B16':'ZSTD(3, 24)','B128':'ZSTD(3, 27)'}[setting]
    assert 'CODEC('+codec+')' in ddl
    if 'payload' in p:
        frames=p['payload']
        assert sum(frames['stored_B'])<=p['data_compressed_bytes']
        assert sum(frames['original_B'])<=p['data_uncompressed_bytes']
        if setting=='B128':
            assert min(frames['original_B'])>1048576 and len(frames['original_B'])==1
    if 'streams' in p:
        assert sum(x['size_B'] for x in p['streams'])==p['data_compressed_bytes']

def edits(root):
    groups=defaultdict(dict)
    for f in (root/'cells').glob('*.json'):
        d=read(f)
        assert d['runner']==digest(HERE/'edits.py') and d['tag']=='v2r0125'
        assert d['verified_both']==d['req_count']==1472 and d['input_B']==63034794
        assert d['version']=='26.10.2.103'
        assert d['source']==digest(HERE.parent/'pvldb7_edits'/'sweep.py')
        rate,width,seed=d['pct'],d['width'],d['seed']
        t=d['parts']
        assert set(t)=={'api','msg_local','req_idx'}
        for k,p in t.items():verify(p,index='Compact' if k=='req_idx' else 'Wide')
        r,m=d['request_B'],d['message_B']
        assert t['api']['bytes_on_disk']==r and t['msg_local']['bytes_on_disk']+t['req_idx']['bytes_on_disk']==m
        assert 100*(r-m)/r==d['saved_pct']
        assert d['eligible']==40630 and d['aligned']==42649 and d['edited']==round(40630*rate/100)
        assert seed not in groups[rate,width]
        groups[rate,width][seed]=d['saved_pct']
    assert set(groups)>={(0,0)}|{(r,w) for w in (1,32) for r in [.1,*range(1,18),20,25,50,75,100]}
    rows=[]
    for (rate,width),g in sorted(groups.items()):
        assert sorted(g)==([20261228,20261229,20261230] if rate else [20261228])
        v=list(g.values()); count=round(40630*rate/100)
        rows.append(dict(sample='v2r0125',target_pct=f'{rate:g}',width_B=width,aligned=42649,edits=count,
            added_pct=f'{100*count/42649:.8f}',n=len(v),median_saving_pct=f'{st.median(v):.8f}',
            min_pct=f'{min(v):.8f}',max_pct=f'{max(v):.8f}'))
    emit(root/'sweep.csv',rows)
    for w in (1,32):
        a=[d for d in rows if d['width_B']==w]
        cross=[(x['added_pct'],y['added_pct']) for x,y in zip(a,a[1:]) if float(x['median_saving_pct'])*float(y['median_saving_pct'])<0]
        print('width, sign changes',w,cross)
    print('edit cells',sum(x['n'] for x in rows))

def builds(root):
    by=defaultdict(dict)
    for p in (root/'builds').glob('*.json'):
        d=read(p)
        assert d['runner']==digest(HERE/'original.py')
        assert d['version']=='26.10.2.103' and d['lookup_checks_per_layout']==1472
        key=d['setting'],d['key'],d['index'],d['tree']
        parts=d['parts']
        for k,t in parts.items():
            verify(t,d['setting'],d['index'] if k in ['tips','req_idx'] else 'Wide')
            assert ('ORDER BY (seq)' in t['ddl'])==(d['key']=='time')
        assert set(map(tuple,d['search_checks'].values()))=={(48,0)}
        assert set(d['search_checks'])==({'append'} if d['tree'] else {'json','message'})
        if not d['tree']:
            assert d['request_B']==parts['api']['bytes_on_disk']
            assert sum(parts['api']['payload']['original_B'])==63034794
            assert sum(parts['msg_local']['payload']['original_B'])==3021446
        assert d['message_B']==sum(v['bytes_on_disk'] for k,v in parts.items() if k!='api')
        assert d['rep'] not in by[key]
        by[key][d['rep']]=d
    assert len(by)==7
    rows=[]
    for key,group in sorted(by.items()):
        setting,order,idx,tree=key
        assert sorted(group)==[0,1,2,3]
        valid=[group[i] for i in (1,2,3)]
        size=[x['message_B'] for x in valid]
        ix=[x['parts']['tips' if tree else 'req_idx']['bytes_on_disk'] for x in valid]
        r=[x['request_B'] or 0 for x in valid]
        assert len(set(zip(size,r,ix)))==1
        rows.append(dict(setting=setting,order=order,index=idx,layout='tree' if tree else 'pair',reps=len(size),
            request_B=r[0] or '',message_B=size[0],index_B=ix[0],saving_pct=f'{100*(r[0]-size[0])/r[0]:.8f}' if r[0] else ''))
    emit(root/'builds.csv',rows)

def grid_receipts(root):
    sys.path.insert(0,str(HERE.parent/'pvldb_symmetric'))
    import summarize_grid as grid
    base=root/'builds/B128_sess_Compact_pair_1.json'
    parts=read(base)['parts']
    r,d,i=(parts[k]['bytes_on_disk'] for k in grid.TABLES)
    out=[];series=[];seq=[]
    for level in (3,9,19):
        result=read(root/f'grid_{level}.json')
        assert result['level']==level and result['build_sha256']==digest(base)
        assert result['sample']=='v2r0125'
        before=next(x for x in grid.csvrows(grid.DEFAULT/'SYMMETRIC.csv') if x['sample']==result['sample'] and x['level']==str(level))
        reference=dict(before,request_B=r,message_B=d,request_index_B=i,net_B=r-d-i)
        baseline=dict(requests=1472,native_requests_B=r,native_normalized_B=d+i)
        row,st,sq=grid.compare(result,reference,baseline)
        for k in ('repeats_B','repeat_seq_B','repeat_lit_B'):
            assert row[k]==int(before[k])
        out.append(row);series.extend(st);seq.extend(sq)
    emit(root/'SYMMETRIC.csv',out)
    emit(root/'STAGES.csv',series)
    emit(root/'SEQUENCES.csv',seq)

if __name__=='__main__':
    assert __debug__
    folder=Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'results/pvldb8_wide'
    edits(folder)
    if '--edits-only' not in sys.argv:
        grid_receipts(folder)
        builds(folder)
        print('7 configurations, 1 warm-up and 3 builds each, 3 compression levels verified')
