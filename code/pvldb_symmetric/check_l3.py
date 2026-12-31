"""Independent L3 arithmetic using historical S9 per-file results. No new recompression."""
import argparse,csv,json
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
S9=ROOT/'results/pvldb_mechanism/20261227/native_eight'
def compute():
    rows=[]
    for row in csv.DictReader((S9/'ATTRIBUTION.csv').open()):
        tag=row['sample']
        groups=json.loads((S9/'matched/sections'/(tag+'.json')).read_text())['layout']
        def delta(group,a,b):
            return sum(f[a].get('zstd_B',0)-f[b].get('zstd_B',0) for f in groups[group]['files'])
        R,D,I=(int(row[k]) for k in ('request_B','message_B','request_index_B'))
        N=int(row['requests'])
        jD,jI=(delta(g,'native','joined') for g in ('msg_local','req_idx'))
        wD,wI=(delta(g,'joined','wide') for g in ('msg_local','req_idx'))
        assert delta('api','native','wide')==int(row['reset_B'])+int(row['window_B'])
        X=dict(frame=int(row['reset_B'])-jD-jI,window=int(row['window_B'])-wD-wI,
               repeats=int(row['repeats_B']),other=int(row['other_B'])+jD+wD,index=-I+jI+wI,net=R-D-I)
        assert sum(X.values())==2*(R-D-I)
        detail=dict(sample=tag,level=3,requests=N,request_B=R,message_B=D,request_index_B=I)
        detail.update({k+'_B':v for k,v in X.items()})
        detail.update({k+'_pp':v*100/R for k,v in X.items()})
        detail.update(repeat_B_per_request=X['repeats']/N,index_B_per_request=-X['index']/N,
                      reset_index_B_per_request=I/N,repeat_seq_share_pct=int(row['repeat_seq_B'])*100/X['repeats'],
                      wide_net_pct=(X['net']-X['frame']-X['window'])*100/(R-int(row['reset_B'])-int(row['window_B'])))
        rows.append(detail)
    assert len(rows)==8
    return rows
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--output',type=Path)
    ap.add_argument('--compare',type=Path)
    a=ap.parse_args()
    data=compute()
    if a.output:
        with a.output.open('x',newline='') as f:
            w=csv.DictWriter(f,data[0].keys(),lineterminator='\n')
            w.writeheader()
            w.writerows(data)
    if a.compare:
        other={x['sample']:x for x in csv.DictReader(a.compare.open()) if x['level']=='3'}
        assert len(other)==8
        for row in data:
            for k,v in row.items():
                assert other[row['sample']][k]==str(v),(row['sample'],k)
        print('Matched all',len(data),'samples x',len(data[0]),'fields to the old L3 streams.')
if __name__=='__main__':main()
