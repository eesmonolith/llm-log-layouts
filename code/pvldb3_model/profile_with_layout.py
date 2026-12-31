"""Include all fields of the replay DDL. Preserve the initial five-column transfer check."""
import argparse, json, struct
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import index_profile as base
import pyarrow.parquet as pq

def main(dest):
    previous=base.read(dest/'index_profile.csv')
    assert len(previous)==12
    prior=json.loads((dest/'index_check.json').read_text())
    assert prior['output_sha256']==base.sha(dest/'index_profile.csv')
    extra={}
    output=[]
    for row in previous:
        name=row['sample']
        n=int(row['requests'])
        prior_index=int(row['idx_B'])
        overhead=float(row['median_offset_B'])
        layout=0
        if row['heldout']=='replay':
            step=base.key.get(name,name)
            src=base.root/'processed/eab/rev14/staged/main_v3'/step/'requests.parquet'
            assert base.sha(src)==prior['inputs'][str(src.relative_to(base.root))]
            f=pq.ParquetFile(src)
            ordered=[]
            for b in f.iter_batches(columns=['sid','turn','layout_ts'],use_threads=False):
                ordered.extend(zip(*(c.to_pylist() for c in b.columns)))
            ordered.sort()
            assert len(ordered)==n
            for i in range(0,n,base.CHUNK_ROWS):
                payload=b''.join(struct.pack('<d',t) for _,_,t in ordered[i:i+base.CHUNK_ROWS])
                layout+=base.size(payload)
            path=base.root/'results/eab/rev14/20261109_generalization_v1'/step/'actual_table_ddl.csv'
            ddl=path.read_text()
            assert 'layout_ts' in ddl and 'arr_req' in ddl
            extra[str(path.relative_to(base.root))]=base.sha(path)
        else:
            assert name in base.names[:8]
        proxy=int(row['proxy_B'])+layout
        charged=(proxy+overhead)/n
        true=prior_index/n
        output.append(dict(sample=name,requests=n,fold=row['heldout'],idx_B=prior_index,proxy_B=proxy,
                           layout_ts_B=layout,median_offset_B=overhead,actual=true,pred=charged,
                           abs_err=abs(true-charged),uncal_abs_err=abs(true-proxy/n),mean_abs_err=float(row['mean_err']),
                           shuffled_refs_B=int(row['shuffle_B']),ordered_refs_B=int(row['refs_B'])))
    for source in [Path(__file__),base.root/'code/eab_rev14/matrix.py']:
        extra[str(source.relative_to(base.root))]=base.sha(source)
    base.write(dest/'profile_with_layout.csv',output)
    metrics={}
    for group in ['loo','replay']:
        rows=[r for r in output if r['fold']==group]
        metrics[group]={k:base.statistics.mean(r[k] for r in rows) for k in ['abs_err','uncal_abs_err','mean_abs_err']}
        metrics[group]['max_abs_err']=max(r['abs_err'] for r in rows)
    print(metrics)
    with (dest/'profile_with_layout.json').open('x') as f:
        json.dump(dict(metrics=metrics,inputs=extra,base=base.sha(dest/'index_check.json'),
                       output_sha256=base.sha(dest/'profile_with_layout.csv')),f,indent=2)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('output',type=Path)
    main(p.parse_args().output)
