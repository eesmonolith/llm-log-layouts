"""Compare paired frames with original storage receipts. Report signed savings."""
from pathlib import Path
import csv, json, sys, hashlib
from statistics import median
ROOT=Path(__file__).resolve().parents[2]
OLD=ROOT/'results/pvldb_mechanism/20261227/native_eight/matched'
MATCH=ROOT/'results/pvldb_symmetric/20261227/SYMMETRIC.csv'
SLOTS=('api','msg_local','req_idx')
CONFIGS={'W128_on':[27,1],'W128_off':[27,2],'W2_on':[21,1],'W2_off':[21,2]}
def read(path):return json.loads(path.read_text())
def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def write(path,rows):
    with path.open('x') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

def compare(tag,axis,fixed,before,after):
    keys=('request_B','message_B','request_index_B','normalized_B','net_B','net_pct')
    diff={k:before[k]-after[k] for k in keys}
    assert diff['request_B']-diff['normalized_B']==diff['net_B']
    return dict(sample=tag,axis=axis,fixed=fixed,request_saved_B=diff['request_B'],
                messages_saved_B=diff['message_B'],index_saved_B=diff['request_index_B'],
                normalized_saved_B=diff['normalized_B'],net_reduction_B=diff['net_B'],
                net_reduction_pp=diff['net_pct'],request_saved_pct=100*diff['request_B']/before['request_B'],
                normalized_saved_pct=100*diff['normalized_B']/before['normalized_B'],
                net_reduction_pct=100*diff['net_B']/before['net_B'] if before['net_B'] else None)

def main(data,out):
    if not __debug__:raise RuntimeError()
    before={r['sample']:r for r in csv.DictReader(MATCH.open()) if r['level']=='3'}
    env=read(data/'env.json')
    assert env['code_sha256']['measure_grid.py']==digest(Path(__file__).with_name('measure_grid.py'))
    assert env['grid']==CONFIGS and env['level']==3 and env['zstd']=='1.5.7'
    assert len(before)==8 and list(before)==env['tags']
    frames=n=files=raw=max_frame=0
    rows=[]
    pairs=[]
    interactions=[]
    for tag,ref in before.items():
        x=read(data/(tag+'.json'))
        assert tag==x['sample'] and x['requests']==int(ref['requests'])
        n+=x['requests']
        for key,d in x['source_sha256'].items():
            assert digest(OLD/key/(tag+'.json'))==d
        old=read(OLD/'sections'/(tag+'.json'))
        for k in SLOTS:
            v=x['layout'][k]
            assert v['native_part_B']==int(old['layout'][k]['part']['bytes_on_disk'])
            assert v['native_part_B']==v['fixed_B']+v['grid']['W128_on']['zstd_B']
            files+=v['files']
            max_frame=max(max_frame,v['max_frame_B'])
            raw+=v['raw_B']
            for c in v['grid'].values():
                assert c['frames']==v['grid']['W128_on']['frames']
                assert c.get('decoded_raw_rle_B',0)+c['decoded_matches_B']+c.get('decoded_literals_B',0)==v['raw_B']
            frames+=v['grid']['W128_on']['frames']
        cells={}
        for label,(w,switch) in CONFIGS.items():
            r,m,i=(x['layout'][k]['fixed_B']+x['layout'][k]['grid'][label]['zstd_B'] for k in SLOTS)
            s=r-m-i
            cell=dict(sample=tag,requests=x['requests'],condition=label,window_MiB=1<<(w-20),ldm=int(switch==1),
                      request_B=r,message_B=m,request_index_B=i,normalized_B=m+i,net_B=s,net_pct=100*s/r)
            if label=='W128_on':
                assert all(cell[k]==int(ref[k]) for k in ('request_B','message_B','request_index_B','net_B'))
            cells[label]=cell
            rows.append(cell)
        for w in ('W2','W128'):
            pairs.append(compare(tag,'ldm_off_to_on',w,cells[w+'_off'],cells[w+'_on']))
        for l in ('off','on'):
            pairs.append(compare(tag,'window_2_to_128',l,cells['W2_'+l],cells['W128_'+l]))
        small,large,off,on=pairs[-4:]
        interaction=large['net_reduction_B']-small['net_reduction_B']
        assert interaction==on['net_reduction_B']-off['net_reduction_B']
        interactions.append(dict(sample=tag,extra_ldm_net_reduction_at_W128_B=interaction,
            extra_ldm_net_reduction_at_W128_pp=large['net_reduction_pp']-small['net_reduction_pp']))
    assert n==83279 and len(rows)==len(pairs)==32
    out.mkdir()
    write(out/'GRID.csv',rows)
    write(out/'EFFECTS.csv',pairs)
    write(out/'INTERACTION.csv',interactions)
    ranges=[]
    for axis,fixed in dict.fromkeys((v['axis'],v['fixed']) for v in pairs):
        p=[v for v in pairs if (v['axis'],v['fixed'])==(axis,fixed)]
        for k in list(p[0])[3:]:
            vals=[v[k] for v in p if v[k] is not None]
            ranges.append(dict(axis=axis,fixed=fixed,measure=k,n=len(vals),minimum=min(vals),median=median(vals),
                               maximum=max(vals),positive=sum(v>0 for v in vals),negative=sum(v<0 for v in vals)))
    write(out/'RANGES.csv',ranges)
    checks=dict(samples=8,requests=n,files=files,original_frames=frames,matched_original_frames=frames,
                verified_decodes=4*frames,raw_B=raw,max_frame_B=max_frame,
                original_parts_matched=24,condition_count=32,original_grid_sha256=digest(MATCH),
                aggregate_code_sha256=digest(Path(__file__)),
                inputs_sha256={p.name:digest(p) for p in data.glob('*.json')})
    with (out/'VALIDATION.json').open('x') as f:
        json.dump(checks,f,indent=2,sort_keys=True)
        f.write('\n')
    print('PASS',n,files,frames,4*frames)

if __name__=='__main__':
    path=ROOT/'results/pvldb_ldm_check'/sys.argv[1]
    main(path,path/sys.argv[2])
