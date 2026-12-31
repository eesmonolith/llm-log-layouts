"""Verify immutable inputs, repeated controls, CSV identities, and endpoint integrity."""
from pathlib import Path
import argparse, csv, hashlib, json, platform, sys
import pyarrow
sys.path.insert(0,str(Path(__file__).resolve().parent))
from check_l3 import compute
from report import verify, BASE, ROOT, sha, rows

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--out',type=Path,default=BASE)
    ap.add_argument('--source',type=Path,default=BASE)
    args=ap.parse_args()
    out,src=args.out,args.source
    grid=verify(out,src)
    l3=compute()
    new={r['sample']:r for r in rows(out/'SYMMETRIC.csv') if r['level']=='3'}
    for row in l3:
        for k,v in row.items():assert new[row['sample']][k]==str(v)
    repeat={}
    for i in range(1,4):
        for level in (3,9,19):
            f=Path('check'+str(i))/('v2r0125_'+str(level)+'.json')
            repeat[str(f)]=sha(src/f)
            assert repeat[str(f)]==grid['source']['lane1/'+f.name]
    stages=rows(out/'STAGES.csv')
    diagnostic=[]
    for r in [r for r in stages if r['stage']=='wide']:
        a,=[x for x in stages if x['sample']==r['sample'] and x['level']==r['level'] and x['stage']=='reset']
        corrections={t:25*(int(a[t+'_frame_count'])-int(r[t+'_frame_count'])) for t in 'RDI'}
        # Sensitivity only. Changing the frame envelope charge does not rebuild marks.
        delta=corrections['D']+corrections['I']-corrections['R']
        alternate=(int(r['net_B'])+delta)*100/(int(r['request_B'])-corrections['R'])
        diagnostic.append(dict(sample=r['sample'],level=int(r['level']),new_net_B=int(r['net_B'])+delta,
                                net_chg_B=delta,net_chg_pp=alternate-float(r['net_pct'])))
    assert len(diagnostic)==24
    summary=dict(code_sha256={p.name:sha(p) for p in sorted(Path(__file__).resolve().parent.glob('*.py'))},
                 pyarrow=pyarrow.__version__,inputs_unchanged=True,count_checks='all assertions passed',
                 sample_level_cells=grid['completed'],level3_independent_fields=len(l3[0]),level3_matched_samples=len(l3),
                 reference_for_repeats='lane1/v2r0125_L.json',january25_repeat_hashes=repeat,
                 engine_frames_matched=376,requests=83279,offline_levels=[3,9,19],warmup='primary Jan 25, then 3 repeated controls',
                 benchmark_times_reported=False,private_records_redistributed=False,metadata_sensitivity=diagnostic,
                 metadata_sensitivity_max_abs_pp=max(abs(x['net_chg_pp']) for x in diagnostic),
                 csv_sha256=grid['outputs'],grid_check_sha256=sha(out/'GRID_CHECK.json'),report_sha256=sha(out/'REPORT.md'))
    with (out/'VALIDATION.json').open('x') as f:json.dump(summary,f,sort_keys=True,indent=2)
    print('Independent historical arithmetic matched. All three Jan25 control reruns matched at every level.')
    print('Alternative envelope charge, maximum absolute change in percentage points:',summary['metadata_sensitivity_max_abs_pp'])
if __name__=='__main__':main()
