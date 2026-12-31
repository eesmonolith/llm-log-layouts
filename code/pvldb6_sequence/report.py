"""Reconcile aggregate level-3 sequence histograms with the original byte ledger."""
from pathlib import Path
from fractions import Fraction as F
import argparse, csv, io, json, hashlib

ROOT = Path(__file__).resolve().parents[2]
WORK = ROOT/'processed/pvldb6_sequence'
DEST = ROOT/'results/pvldb6_sequence'
S10 = ROOT/'results/pvldb_symmetric/20261227'
TAGS = ['v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21']
NAMES = dict(zip(TAGS,('Feb 24','Jan 28','May 3','Apr 23','Jan 25','Apr 12','Apr 21','OH')))
BITS = ('metadata_bits','offset_bits','match_length_bits','literal_length_bits','state_bits','padding_bits')


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def derive(tag,record,sym,reference):
    requests = record['requests']
    assert record['sample']==tag and requests==int(sym['requests'])
    label = NAMES[tag]
    data, bins = [], []
    for name in ('B128','Wide','First'):
        s = record[name]
        n,sz,mt = s['sequences'],s['sequence_B'],s['matched_B']
        if name!='B128':
            ref = reference[tag,'all' if name=='Wide' else 'first']
            assert (requests,n,sz,mt,s['zstd_B']) == tuple(int(ref[k]) for k in
                   ('requests','sequences','sequence_B','matched_B','payload_B'))
        assert sum(s[k] for k in BITS)==8*sz
        assert sum(r['sequences'] for r in s['bins'])==n
        assert sum(r['matched_B'] for r in s['bins'])==mt
        short = sum(r['sequences'] for r in s['bins'] if r['max_B']<64)
        long = sum(r['matched_B'] for r in s['bins'] if r['min_B']>=1024)
        big = sum(r['sequences'] for r in s['bins'] if r['min_B']>=1024)
        data.append(dict(sample=label,stage=name,requests=requests,**{k:v for k,v in s.items() if k!='bins'},
                         seq_per_request=n/requests,sequence_B_per_request=sz/requests,
                         B_per_sequence=sz/n,mean_match_B=mt/n,shorter_than_64_pct=100*short/n,
                         at_least_1_KiB_pct=100*big/n,matched_B_in_1_KiB_or_longer_pct=100*long/mt))
        for row in s['bins']:
            bins.append(dict(sample=label,stage=name,**row,
                             sequence_pct=100*row['sequences']/n,matched_pct=100*row['matched_B']/mt))
    a,b=record['Wide'],record['First']
    delta=a['sequence_B']-b['sequence_B']
    repeat=a['zstd_B']-b['zstd_B']
    assert delta==int(sym['repeat_seq_B']) and repeat==int(sym['repeats_B'])
    na,nb=a['sequences'],b['sequences']
    ca,cb=F(a['sequence_B'],na),F(b['sequence_B'],nb)
    count=(na-nb)*(ca+cb)/2
    cost=(ca-cb)*(na+nb)/2
    assert count+cost==delta
    diff={k:a[k]-b[k] for k in BITS}
    assert sum(diff.values())==8*delta
    detail=dict(sample=label,requests=requests,repeat_B=repeat,sequence_delta_B=delta,
                sequence_share_pct=100*delta/repeat,sequence_delta_B_per_request=delta/requests,
                seq_reduction_per_request=(na-nb)/requests,B_per_sequence_reduction=float(ca-cb),
                count_B_per_request=float(count/requests),mean_cost_B_per_request=float(cost/requests),
                count_pct=float(100*count/delta),mean_cost_pct=float(100*cost/delta),**diff)
    for k,v in diff.items():
        detail[k[:-5]+'_pct']=100*v/(8*delta)
    return data,bins,detail


def emit(path,rows,check):
    text=io.StringIO()
    writer=csv.DictWriter(text,fieldnames=list(rows[0]),lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    write(path,text.getvalue(),check)


def write(path,text,check):
    if check:
        assert path.read_bytes()==text.encode(), path.name
    else:
        path.write_bytes(text.encode())


def main():
    if not __debug__: raise RuntimeError('Assertions required')
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--check',action='store_true')
    args=ap.parse_args()
    def archived(name):
        path=S10/(name+'.csv')
        return [r for r in csv.DictReader(path.read_text().splitlines()) if r['level']=='3']
    sym={r['sample']:r for r in archived('SYMMETRIC')}
    ref={(r['sample'],r['occurrences']):r for r in archived('SEQUENCES')}
    assert len(sym)==8 and len(ref)==16
    output={'SUMMARY':[],'BINS':[],'DECOMPOSITION':[]}
    for tag in TAGS:
        rec=json.loads((WORK/(tag+'.json')).read_text())
        a,b,c=derive(tag,rec,sym[tag],ref)
        output['SUMMARY'].extend(a)
        output['BINS'].extend(b)
        output['DECOMPOSITION'].append(c)
    for name,rows in output.items():
        emit(DEST/(name+'.csv'),rows,args.check)
    summary=output['SUMMARY']
    control=output['DECOMPOSITION']
    primary=[r for r in summary if r['stage']=='B128']
    assert sum(r['requests'] for r in primary)==83279
    assert sum(r['frames'] for r in primary)==84
    def ranges(rows,fields):
        return {f:[min(r[f] for r in rows),max(r[f] for r in rows)] for f in fields}
    fields=['seq_per_request','B_per_sequence','mean_match_B','p50_B','p95_B','p99_B',
            'shorter_than_64_pct','at_least_1_KiB_pct','matched_B_in_1_KiB_or_longer_pct']
    validation=dict(requests=sum(r['requests'] for r in primary),native_frames=sum(r['frames'] for r in primary),
                    verified_sequences={s:sum(r['sequences'] for r in summary if r['stage']==s) for s in ('B128','Wide','First')},
                    native_ranges=ranges(primary,fields),
                    wide_ranges=ranges([r for r in summary if r['stage']=='Wide'],fields),
                    delta_ranges=ranges(control,[f for f in control[0] if f.endswith('_pct')]),
                    mean_cost_over_half=sum(r['mean_cost_pct']>50 for r in control),
                    archive_sha256={n:sha(S10/n) for n in ('SEQUENCES.csv','SYMMETRIC.csv')},
                    processed_sha256={NAMES[tag]:sha(WORK/(tag+'.json')) for tag in TAGS},
                    code_sha256={n:sha(Path(__file__).with_name(n)) for n in ('analyze.py','scan.cpp','report.py','build.sh')},
                    csv_sha256={name:sha(DEST/(name+'.csv')) for name in output})
    write(DEST/'VALIDATION.json',json.dumps(validation,indent=2,sort_keys=True)+'\n',args.check)
    print('Verified',validation['requests'],'requests,',validation['native_frames'],'native body frames,',
          validation['verified_sequences'],'sequence copies.')


if __name__ == '__main__':
    main()
