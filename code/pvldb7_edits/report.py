"""Recompute controlled changes in storage from paired ClickHouse receipts."""
import argparse,csv,hashlib,io,json,math
from pathlib import Path
from statistics import median
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
FIRST=20261228
EXTRA={'v2r0125':[1,2,3,4,5],'v2r0412':[40,50,60,75]}
def samples():
    for tag,extra in EXTRA.items():
        for target in sorted(set([0,0.1,1,5,10,25,50,75,100]+extra)):
            for width in ([1,32] if target else [0]):
                for seed in range(FIRST,FIRST+(3 if target else 1)):
                    yield tag,target,width,seed

def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def main():
    if not __debug__:raise RuntimeError('Assertions required')
    p=argparse.ArgumentParser()
    p.add_argument('--base',type=Path,default=ROOT/'results/pvldb7_edits')
    p.add_argument('--write',action='store_true')
    args=p.parse_args()
    root=args.base
    profiles={x['sample']:x for x in csv.DictReader((root/'profile.csv').open())}
    assert sum(int(x['comparable']) for x in profiles.values())==3016264
    assert sum(int(x['span_le32B']) for x in profiles.values())==1385
    assert len(profiles)==8
    cells=list(samples())
    assert len(list((root/'cells').glob('*.json')))==len(cells)
    values={}; counts={}; raw={};checks=0
    for tag,target,width,seed in cells:
        x=json.loads((root/'cells'/f'{tag}_{seed}_{target:03g}_{width}.json').read_text())
        assert (tag,target,width,seed)==(x['tag'],x['pct'],x['width'],x['seed'])
        assert x['version']=='26.10.2.103' and x['runner']==sha(HERE/'sweep.py')
        if 'wrapper' in x:assert x['wrapper']==sha(HERE/('low.py' if target==0.1 else 'fresh.py'))
        assert x['verified_both']==x['req_count']==int(profiles[tag]['requests'])
        checks+=x['verified_both']
        assert x['aligned']==int(profiles[tag]['comparable'])
        assert x['edited']==round(x['eligible']*target/100)
        assert x['eligible']==counts.setdefault(tag,x['eligible'])<=int(profiles[tag]['unchanged'])
        assert x['input_B']==raw.setdefault(tag,x['input_B'])
        parts=x['parts']
        for table,receipt in parts.items():
            assert receipt['parts']==1 and receipt['rows']==(x['message_rows'] if table=='msg_local' else x['req_count'])
            assert 'ZSTD(3, 27)' in receipt['ddl'] and 'min_compress_block_size=134217728,max_compress_block_size=134217728' in receipt['ddl']
        r=parts['api']['bytes_on_disk'];m=parts['msg_local']['bytes_on_disk']+parts['req_idx']['bytes_on_disk']
        assert (r,m)==(x['request_B'],x['message_B'])
        assert math.isclose(100*(r-m)/r,x['saved_pct'])
        values.setdefault((tag,target,width),[]).append(x)
    out=io.StringIO()
    writer=csv.writer(out,lineterminator='\n')
    writer.writerow('sample target_pct width_B aligned edits added_pct n median_saving_pct min_pct max_pct'.split())
    for (tag,target,width),group in values.items():
        d=group[0];pr=[x['saved_pct'] for x in group]
        a=100*d['edited']/d['aligned']
        writer.writerow([tag,target,width,d['aligned'],d['edited'],f'{a:.8f}',len(pr)]+[f'{v:.8f}' for v in [median(pr),min(pr),max(pr)]])
    path=root/'sweep.csv'
    if args.write:path.write_bytes(out.getvalue().encode())
    assert path.read_bytes()==out.getvalue().encode()
    print('Checked',len(cells),'paired builds,',checks,'request comparisons per layout and',len(values),'plotted conditions.')
if __name__=='__main__':main()
