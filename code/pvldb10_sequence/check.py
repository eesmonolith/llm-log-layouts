"""Verify the offline accounting against S10, S18, S23 and summarize the event groups."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REF = ROOT/'results/pvldb6_sequence'
OUT = ROOT/'results/pvldb10_sequence'
BEFORE = ('omitted','mixed','other_before','same_source_before','other_source_before')
AFTER = ('other_after','same_source_after','other_source_after')
EXTRA = ('offset_bits','match_length_bits','literal_length_bits')
SHARED = ('metadata_bits','padding_bits','state_bits')

def read(p):
    with p.open() as f:
        return list(csv.DictReader(f))

def audit(folder):
    env = json.loads((folder/'environment.json').read_text())
    assert env['program']==hashlib.sha256(Path(__file__).with_name('recount.py').read_bytes()).hexdigest()
    assert (env['zstd'],env['level'],env['window_log'],env['ldm'])==('1.5.7',3,29,True)
    refs = json.loads((REF/'REPLAY.json').read_text())['observed']
    digest = {r['sample']:{k:r[k] for k in ('First','Wide')} for r in refs}
    assert len(digest)==8
    old = {(r['sample'],r['stage']):r for r in read(REF/'SUMMARY.csv')}
    groups = read(folder/'groups.csv')
    assert len(groups)==8*(len(BEFORE)+len(AFTER))
    decomp = {r['sample']:r for r in read(REF/'DECOMPOSITION.csv')}
    controls = {}
    for f in ('pvldb_symmetric/20261227','pvldb8_wide'):
        for r in read(ROOT/'results'/f/'SYMMETRIC.csv'):
            if r['level']=='3':
                controls[r['sample']]=r
    assert set(controls)==set(env['hashes']) and len(controls)==8
    names = {k:next(label for label,v in digest.items() if v==val) for k,val in env['hashes'].items()}
    assert set(names.values())==set(digest)==set(decomp)
    for tag,control in controls.items():
        name = names[tag]
        q = {r['group']:{k:int(v) for k,v in r.items() if k not in ('sample','group') and v!=''}
             for r in groups if r['sample']==name}
        assert set(q)==set(BEFORE+AFTER)
        assert all(v>=0 for x in q.values() for v in x.values())
        d = decomp[name]
        w = old[name,'Wide']
        f = old[name,'First']
        n = int(control['requests'])
        assert int(d['requests'])==n==int(w['requests'])==int(f['requests'])
        for record,keys in [(w,BEFORE),(f,AFTER)]:
            for k in ('sequences','matched_B')+EXTRA:
                assert sum(q[g][k] for g in keys)==int(record[k]),(name,k)
            assert sum(int(record[k]) for k in EXTRA+SHARED)==8*int(record['sequence_B'])
        for name_src in ('same_source','other_source'):
            a,b = q[name_src+'_before'],q[name_src+'_after']
            for k in ('sequences','matched_B','match_length_bits','literal_length_bits'):
                assert a[k]==b[k]
            assert a['fewer']+a['same']+a['more']==a['sequences']
            assert a['offset_bits']-b['offset_bits']==a['bits_removed']-a['bits_added']
            assert a['fewer']<=a['bits_removed']<=31*a['fewer']
            assert a['more']<=a['bits_added']<=31*a['more']
        seq = int(w['sequence_B'])-int(f['sequence_B'])
        repeat = int(w['zstd_B'])-int(f['zstd_B'])
        assert seq==int(control['repeat_seq_B'])==int(d['sequence_delta_B'])
        assert repeat==int(control['repeats_B'])==int(d['repeat_B'])
        assert abs(100*seq/repeat-float(d['sequence_share_pct']))<1e-9
        index = int(control['wide_request_index_B'])
        assert index==-int(control['index_B'])
        def bits(group):
            return sum(q[group][k] for k in EXTRA)
        def delta(k):
            return int(w[k])-int(f[k])
        for k in EXTRA+SHARED:
            assert delta(k)==int(d[k])
        def paired(k):
            return q['same_source_before'][k]+q['other_source_before'][k]
        extra = sum(map(delta,EXTRA))
        shared = sum(map(delta,SHARED))
        same = bits('same_source_before')-bits('same_source_after')
        changed = bits('other_source_before')-bits('other_source_after')
        other = bits('other_before')-bits('other_after')
        assert extra==bits('omitted')+bits('mixed')+other+same+changed
        assert extra+shared==8*seq
        pair_offset = same+changed
        assert pair_offset==paired('bits_removed')-paired('bits_added')
        omitted = q['omitted']['sequences']
        count = paired('sequences')
        assert count>0 and omitted>0 and delta('offset_bits')>0
        def r(x):
            return f'{x:.8f}'
        yield dict(sample=name,requests=n,repeat_B=repeat,section_delta_B=seq,
                   index_B=index,section_per_request_B=r(seq/n),index_per_request_B=r(index/n),
                   section_to_index_ratio=r(seq/index),section_pct_of_repeat=r(100*seq/repeat),
                   offset_pct_of_section=r(100*delta('offset_bits')/(8*seq)),
                   before_count=w['sequences'],after_count=f['sequences'],paired=count,
                   paired_pct_of_before=r(100*count/int(w['sequences'])),
                   paired_pct_of_after=r(100*count/int(f['sequences'])),
                   omitted_count=omitted,omitted_extra_bits=bits('omitted'),mixed_extra_bits=bits('mixed'),
                   other_before_minus_after_extra_bits=other,same_source_extra_bits_delta=same,
                   other_source_extra_bits_delta=changed,shared_bits_delta=shared,
                   paired_delta_pct_of_section=r(100*pair_offset/(8*seq)),
                   paired_delta_pct_of_offset=r(100*pair_offset/delta('offset_bits')),
                   paired_fewer=paired('fewer'),paired_more=paired('more'),paired_same=paired('same'),
                   paired_before_bits_per_event=r((bits('same_source_before')+bits('other_source_before'))/count),
                   paired_after_bits_per_event=r((bits('same_source_after')+bits('other_source_after'))/count),
                   omitted_bits_per_event=r(bits('omitted')/omitted))

def replay_audit(folder):
    replay = json.loads((folder/'replays.json').read_text())
    assert set(replay)=={'one_turn_negative','general_chat','tool_trajectories','oh_anchor'}
    for name,row in replay.items():
        path = ROOT/'results/eab/rev14/20261109_generalization_v1'/name/'cells_parts.csv'
        parts = [r for r in read(path) if (r['order'],r['key'],r['cfg_name'],r['state'])
                 ==('replay','sess','B128_W128','final')]
        assert len(parts)==3
        sizes = {r['table']:int(r['bytes_on_disk']) for r in parts}
        assert set(sizes)=={'arr_api','arr_msg','arr_req'}
        n = row['requests']
        assert all(int(r['rows'])==(row['messages'] if r['table']=='arr_msg' else n) for r in parts)
        before,after = row['Wide'],row['First']
        for stream in (before,after):
            assert all(int(stream[k])>=0 for k in EXTRA+SHARED)
            assert 0<=stream['matched_B']<=stream['decoded_B']
            assert 8*stream['sequence_B']==sum(stream[k] for k in EXTRA+SHARED)
            for k in ('stream_sha256','frame_sha256'):
                assert len(stream[k])==64 and int(stream[k],16)>=0
        if name=='one_turn_negative':
            assert row['sessions']==n and before==after
        else:
            assert before['decoded_B']>after['decoded_B']
        delta = before['sequence_B']-after['sequence_B']
        idx = sizes['arr_req']
        observed = sizes['arr_api']-sizes['arr_msg']-idx
        yield dict(cohort=name,requests=n,section_delta_B=delta,measured_index_B=idx,
                   section_minus_index_B=delta-idx,B128_net_B=observed,
                   section_B_per_request=f'{delta/n:.8f}',index_B_per_request=f'{idx/n:.8f}',
                   B128_net_B_per_request=f'{observed/n:.8f}',
                   agrees=int((delta>idx)==(observed>0)))

def compare_csv(rows,path,create):
    data = io.StringIO()
    writer = csv.DictWriter(data,rows[0],lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    if create:
        with path.open('xb') as f:
            f.write(data.getvalue().encode())
    assert path.read_bytes()==data.getvalue().encode()

def main():
    if not __debug__:
        raise RuntimeError('Assertions required')
    p = argparse.ArgumentParser()
    p.add_argument('--root',type=Path,default=OUT)
    p.add_argument('--create',action='store_true')
    args = p.parse_args()
    rows = list(audit(args.root))
    compare_csv(rows,args.root/'summary.csv',args.create)
    replays = list(replay_audit(args.root))
    compare_csv(replays,args.root/'replay_comparison.csv',args.create)
    print('Section minus index and B128 net have the same sign on',
          sum(x['agrees'] for x in replays),'of',len(replays),'replays')
    for k in ('before_count','after_count','paired','omitted_count','paired_fewer','paired_more'):
        print(k,sum(int(row[k]) for row in rows))
    for k in ('section_to_index_ratio','section_pct_of_repeat','offset_pct_of_section',
              'paired_pct_of_before','paired_pct_of_after','paired_delta_pct_of_section',
              'paired_delta_pct_of_offset','paired_before_bits_per_event',
              'paired_after_bits_per_event','omitted_bits_per_event'):
        x = [float(r[k]) for r in rows]
        print(k,min(x),max(x))

if __name__=='__main__':
    main()
