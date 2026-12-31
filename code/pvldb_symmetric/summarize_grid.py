"""Reconcile all symmetric compression interventions and their order-specific terms."""
import argparse, csv, json, hashlib, statistics
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
DEFAULT=ROOT/'results/pvldb_symmetric/20261227'
OLD=ROOT/'results/pvldb_mechanism/20261227/native_eight'
STATES=('reset','joined','wide')
TABLES=('api','msg_local','req_idx')
Z=('literal_section_B','sequence_section_B','block_header_B','frame_header_B','checksum_B','raw_block_B','rle_block_B')
LEVELS=(3,9,19)
TERMS=('frame','window','repeats','other','index')
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def load(p):return json.loads(p.read_text())
def csvrows(p):
    with p.open() as f: return list(csv.DictReader(f))
def write(out,name,rows):
    with (out/(name+'.csv')).open('x',newline='') as f:
        w=csv.DictWriter(f,rows[0].keys(),lineterminator='\n')
        w.writeheader()
        w.writerows(rows)

def check_frame(d):
    assert d['zstd_B']==sum(d.get(k,0) for k in Z)
    assert d['decoded_matches_B']>=d['sequences']*3

def per_section(section):
    n=section['sequences']
    return dict(sequence_B=section['sequence_section_B'],sequences=n,mean_match_B=section['decoded_matches_B']/n,
                matched_B=section['decoded_matches_B'],literal_section_B=section['literal_section_B'],
                payload_B=section['zstd_B'])

def compare(d,old,baseline):
    tag=d['sample']
    level=d['level']
    for folder,hexsum in d['source_sha256'].items():
        assert sha(OLD/'matched'/folder/(tag+'.json'))==hexsum
    n=d['requests']
    assert n==int(old['requests'])==int(baseline['requests'])
    rows=[]
    r,dic,idx=(d['layout'][k] for k in TABLES)
    for x in (r,dic,idx):
        for state in STATES: check_frame(x[state])
    for x in (d['body']['wide'],d['first512']):check_frame(x)
    def total(table,state):
        return table['fixed_B']+table[state]['zstd_B']
    gap={}
    for state in STATES:
        R,D,I=(total(x,state) for x in (r,dic,idx))
        gap[state]=R-D-I
        rr=dict(sample=tag,level=level,requests=n,stage=state,request_B=R,message_B=D,request_index_B=I,net_B=R-D-I,
                net_pct=100*(R-D-I)/R,net_B_per_request=(R-D-I)/n)
        for prefix,t in zip(('R','D','I'),(r,dic,idx)):
            rr[prefix+'_frame_count']=t[state]['frames']
            rr[prefix+'_fixed_B']=t['fixed_B']
            rr[prefix+'_sequence_B']=t[state]['sequence_section_B']
            rr[prefix+'_literal_B']=t[state]['literal_section_B']
        rows.append(rr)
    raw,joined,wide=rows
    full,short=d['body']['wide'],d['first512']
    R=raw['request_B']
    fixed_elided=wide['request_B']-full['zstd_B']+short['zstd_B']
    terms=dict(frame=gap['reset']-gap['joined'],window=gap['joined']-gap['wide'],
               repeats=full['zstd_B']-short['zstd_B'],other=fixed_elided-wide['message_B'],index=-wide['request_index_B'])
    assert sum(terms.values())==gap['reset']
    assert terms['repeats']+terms['other']+terms['index']==gap['wide']
    delta_seq=full['sequence_section_B']-short['sequence_section_B']
    delta_lit=full['literal_section_B']-short['literal_section_B']
    row=dict(sample=tag,level=level,requests=n,request_B=R,message_B=raw['message_B'],
             request_index_B=raw['request_index_B'],net_B=gap['reset'])
    row.update({k+'_B':v for k,v in terms.items()})
    row.update({k+'_pp':100*v/R for k,v in terms.items()})
    row.update(net_pp=100*gap['reset']/R,repeat_B_per_request=terms['repeats']/n,index_B_per_request=-terms['index']/n,
               repeat_seq_share_pct=100*delta_seq/terms['repeats'] if terms['repeats'] else None,
               wide_net_pct=wide['net_pct'],wide_net_B=wide['net_B'],wide_request_B=wide['request_B'],
               wide_message_B=wide['message_B'],wide_request_index_B=wide['request_index_B'],
               repeat_seq_B=delta_seq,repeat_lit_B=delta_lit,
               repeat_remaining_B=terms['repeats']-delta_seq-delta_lit,net_B_per_request=gap['reset']/n,
               repeat_seq_B_per_request=delta_seq/n,
               reset_index_B_per_request=raw['request_index_B']/n)
    for prefix,table in zip(('R','D','I'),(r,dic,idx)):
        row[prefix+'_frame_B']=total(table,'reset')-total(table,'joined')
        row[prefix+'_window_B']=total(table,'joined')-total(table,'wide')
    for x in ('frame','window'):
        assert terms[x]==row['R_'+x+'_B']-row['D_'+x+'_B']-row['I_'+x+'_B']
    components=dict(sequence_B=0,literal_B=0,raw_rle_B=0,header_B=0,fixed_B=r['fixed_B']-dic['fixed_B'])
    for dest,keys in (('sequence_B',['sequence_section_B']),('literal_B',['literal_section_B']),
                      ('raw_rle_B',['raw_block_B','rle_block_B']),('header_B',['block_header_B','frame_header_B','checksum_B'])):
        components[dest]=sum(r['wide'].get(k,0)-full.get(k,0)+short.get(k,0)-dic['wide'].get(k,0) for k in keys)
    assert sum(components.values())==terms['other']
    row.update({'other_'+k:v for k,v in components.items()})
    if level==3:
        for field in ('request_B','message_B','request_index_B','net_B','repeats_B','repeat_seq_B','repeat_lit_B'):
            assert row[field]==int(old[field]), (tag,field)
        assert row['request_B']==int(baseline['native_requests_B'])
        assert row['message_B']+row['request_index_B']==int(baseline['native_normalized_B'])
    section_rows=[]
    for name,section in [('all',full),('first',short)]:
        stats=per_section(section)
        section_rows.append(dict(sample=tag,level=level,requests=n,occurrences=name,**stats,
                                 seq_per_request=stats['sequences']/n,seq_B_per_request=stats['sequence_B']/n))
    return row,rows,section_rows

def single():
    r14=ROOT/'processed/eab/rev14/staged/main_v3/one_turn_negative/STAGE.json'
    data=ROOT/'processed/manuscript_updates/pvldb_pairs_20261227/supplement/data/S2_single_turn_accounting.csv'
    n=load(r14)['requests']
    assert n==load(r14)['sessions']
    x,=[r for r in csvrows(data) if r['Setting']=='B128']
    gross=int(x['Requests, B'])-int(x['Messages, B'])
    index=int(x['Request index, B'])
    assert gross-index==int(x['Net saving, B'])
    return dict(sample='single_turn_replay',level=3,requests=n,raw_saving_B=gross,index_B=index,
                gross_per_request=gross/n,index_per_request=index/n,net_per_request=(gross-index)/n,
                stage_sha256=sha(r14),source_sha256=sha(data))

def main():
    if not __debug__:raise RuntimeError('Assertions required')
    ap=argparse.ArgumentParser()
    ap.add_argument('out',type=Path)
    ap.add_argument('--source',type=Path,default=DEFAULT)
    ap.add_argument('--partial',action='store_true')
    a=ap.parse_args()
    records,states,sections=[],[],[]
    source={}
    old={r['sample']:r for r in csvrows(OLD/'ATTRIBUTION.csv')}
    baseline={r['sample']:r for r in csvrows(OLD.parent/'MECHANISM.csv')}
    assert len(old)==len(baseline)==8
    for tag,hist in old.items():
        for level in LEVELS:
            matches=list(a.source.glob('lane[12]/'+tag+'_'+str(level)+'.json'))
            if not matches and a.partial:continue
            path,=matches
            source[str(path.relative_to(a.source))]=sha(path)
            d=load(path)
            assert d['level']==level and d['sample']==tag
            r,b,c=compare(d,hist,baseline[tag])
            records.append(r)
            states.extend(b)
            sections.extend(c)
    summary=[]
    for level in LEVELS:
        rows=[x for x in records if x['level']==level]
        if not rows:continue
        rec=dict(level=level,samples=len(rows),requests=sum(x['requests'] for x in rows))
        for name in ('net_pp','frame_pp','window_pp','repeats_pp','other_pp','index_pp','repeat_B_per_request',
                     'index_B_per_request','repeat_seq_share_pct','wide_net_pct','net_B_per_request','repeat_seq_B_per_request'):
            vals=[x[name] for x in rows]
            rec[name+'_min']=min(vals)
            rec[name+'_max']=max(vals)
            rec[name+'_median']=statistics.median(vals)
        for name in ('repeats_B','net_B','wide_net_B','repeat_seq_B'):
            rec[name+'_positive']=sum(x[name]>0 for x in rows)
        rec['repeat_exceeds_index']=sum(x['repeats_B']>-x['index_B'] for x in rows)
        summary.append(rec)
    if not a.partial:
        assert len(records)==24 and len(states)==72 and len(sections)==48 and len(summary)==3
        assert all(x['requests']==83279 for x in summary)
        assert sum(x['R_frame_count']+x['D_frame_count']+x['I_frame_count'] for x in states if x['stage']=='reset')==3*376
    a.out.mkdir(exist_ok=True,parents=True)
    for name,rows in [('SYMMETRIC',records),('STAGES',states),('SEQUENCES',sections),('SUMMARY',summary),('SINGLE_TURN',[single()])]:
        write(a.out,name,rows)
    with (a.out/'GRID_CHECK.json').open('x') as f:
        json.dump(dict(completed=len(records),expected=24,partial=a.partial,source=source,
                       summary_script_sha256=sha(Path(__file__)),
                       outputs={p.name:sha(p) for p in a.out.glob('*.csv')}),f,indent=2,sort_keys=True)
    print('cells',len(records),'expected',24)
    for x in summary:
        print(x['level'],x['samples'],'net_pct min/max',x['net_pp_min'],x['net_pp_max'],'repeat B/request',
              x['repeat_B_per_request_min'],x['repeat_B_per_request_max'],'sequence share pct',
              x['repeat_seq_share_pct_min'],x['repeat_seq_share_pct_max'])

if __name__=='__main__':main()
