#!/usr/bin/env python3
"""Render the final17 tables from existing aggregate measurements only.

No input bodies, database, benchmark, download, cloud or public upload is used.
All ratios and the additive example are calculated before rounding.
"""
from __future__ import annotations
import argparse
from decimal import Decimal, localcontext
import importlib.util
import json
from pathlib import Path
import sys
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parents[2]
def load(name,file):
    spec=importlib.util.spec_from_file_location(name,ROOT/file)
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod);return mod
R=load('review16_saved','paper/scripts/review16_tables.py')
D=load('display15_saved','paper/scripts/display15_tables.py')

def row(*cells): return ' & '.join(map(str,cells))+r' \\'
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--out',type=Path,default=ROOT/'paper/tables')
    ap.add_argument('--check',action='store_true');args=ap.parse_args()
    out=args.out.resolve();assert not (ROOT/'results'==out or ROOT/'results' in out.parents)
    if args.check: assert out!=ROOT/'paper/tables'
    out.mkdir(parents=True,exist_ok=True);src=R.Sources(ROOT)
    tables={};ledger={}
    with localcontext() as ctx:
        ctx.prec=40
        _,support=R.support(src)
        groups={kind:[x for x in support if x['kind']==kind] for kind in {x['kind'] for x in support}}
        values=R.replay_values(src)
        tables['f17_replay_rows.tex']=[row(x['label'],R.f(x['saving_percent'],1),R.f(x['values'][1]),R.f(x['values'][2],3)) for x in values]
        ledger['f17_replay_rows.tex']={'columns':['dataset','request bytes saved versus same-key default percent','request Q1 warm p50/B16 versus default','matched B16 request/message bytes'],'rows':groups['replay_B16']}
        tables['f17_range_rows.tex']=[]
        for x in groups['time_range_and_B16_retention']:
            label=dict(R.TAGS)[x['tag']]
            tables['f17_range_rows.tex'].append(row(label,*[R.f(R.D(v)) for v in x['timestamp_over_session_Q4b']],*[R.f(R.D(v),1) for v in x['saving_retained_percent']]))
        ledger['f17_range_rows.tex']={'columns':['log','timestamp/session range-query latency at0.1percent','timestamp/session at10percent','session-key B16savingretainedpercent','timestamp-key B16savingretainedpercent'],'rows':groups['time_range_and_B16_retention']}
        tables['f17_concurrent_rows.tex']=[]
        for x in groups['throughput_and_RSS']:
            tables['f17_concurrent_rows.tex'].append(row(dict(R.TAGS)[x['tag']],*[R.f(R.D(v),0) for v in x['ops_per_s']],*[R.f(R.D(v)) for v in x['sampled_peak_RSS_GiB']]))
        ledger['f17_concurrent_rows.tex']={'columns':['log','Defaultopspersecond','B128opspersecond','DefaultRSSGiB','B128RSSGiB'],'rows':groups['throughput_and_RSS']}
        tables['f17_decision_rows.tex']=[];decisions=[]
        for tag,label in R.TAGS:
            for scope,setting in R.SETTINGS[1:]:
                means,refs=R.means(src,tag,scope)
                req,rs=src.one(R.P+'tables.csv',tag=tag,view='req',scope=scope)
                msg,ms=src.one(R.P+'tables.csv',tag=tag,view='msg',scope=scope)
                default,ds=src.one(R.P+'tables.csv',tag=tag,view='req',scope='default')
                q,qs=src.one(R.P+'queries.csv',tag=tag,view='req',scope=scope,query='q1',mode='warm')
                qd,qds=src.one(R.P+'queries.csv',tag=tag,view='req',scope='default',query='q1',mode='warm')
                assert q['verified']==qd['verified']=='1' and q['n']==qd['n']=='250'
                a=means['msg_q1']-means['req_q1'];b=means['req_q2_common']-means['msg_q2_common'];assert min(a,b)>0
                qstar=a/(a+b)
                nums=[R.D(req['bytes'])/R.D(msg['bytes']),means['req_q1'],means['msg_q1'],means['req_q2_common'],means['msg_q2_common'],100*qstar,R.D(req['bytes'])/R.D(default['bytes']),R.D(q['p50_ms'])/R.D(qd['p50_ms']),R.D(req['merge_tracker_peak_B'])/R.D(2**30)]
                tables['f17_decision_rows.tex'].append(row(label,setting,*[R.f(v) for v in nums]))
                example_q=R.D('0.01')
                example={v:str((1-example_q)*means[v+'_q1']+example_q*means[v+'_q2_common']) for v in ['req','msg']}
                decisions.append({'tag':tag,'setting':scope,'columns':['request/messagebytes','reqQ1meanms','msgQ1meanms','reqQ2commonmeanms','msgQ2commonmeanms','qstarpercent','requestbytes/default','requestQ1p50/default','requestmergepeakGiB'],'unrounded':[str(v) for v in nums],'operation_means':{k:str(v) for k,v in means.items()},'example_at_search_call_share_0.01_ms':example,'sources':{'observations':refs,'stored_metrics':[rs,ms,ds,qs,qds]}})
        ledger['f17_decision_rows.tex']={'rows':decisions,'formula':'qstar=(msgQ1-reqQ1)/(msgQ1-reqQ1+reqQ2-msgQ2);D_v(q)=(1-q)*meanQ1+q*meanQ2common','limits':'Arithmetic means of separately measured verified warm serial operations. Additional p50/default column preserves removed figure metric and is not the operand of the additive estimate.'}
        keyrows,keyledger=D.derive_key_window(src);tables['f17_key_window_rows.tex']=[]
        for old,x in zip(keyrows,keyledger):
            vals=[R.D(c['raw_bytes']) for c in x['cells']]
            cells=[R.f(vals[0]/1000000),R.f(vals[1]/1000000),R.f(vals[0]/vals[1]),R.f(vals[2]/1000000),R.f(vals[3]/1000000),R.f(vals[2]/vals[3])]
            x['formatted_MB_and_I_over_S']=cells;x['I_over_S_unrounded']=[str(vals[0]/vals[1]),str(vals[2]/vals[3])]
            tables['f17_key_window_rows.tex'].append(row(D.LABELS[x['tag']],*cells))
        ledger['f17_key_window_rows.tex']={'columns':['sample','W2insertionMB','W2sessionMB','W2insertion/sessionratio','W128insertionMB','W128sessionMB','W128insertion/sessionratio'],'rows':keyledger}
        oldcross,crossledger=R.cross(src);tables['f17_cross_rows.tex']=[]
        for old,x in zip(oldcross,crossledger):
            order=x['order'];label={'bulk':'Session load','na25':r'Synthetic, $N_a=25$','na100':r'Synthetic, $N_a=100$','na400':r'Synthetic, $N_a=400$'}[order]
            vals=[x['values'][i] for i in [1,0,3,2]]
            tables['f17_cross_rows.tex'].append(row(label,*['n/a' if v is None else R.f(R.D(v)) for v in vals]))
            x['columns']=['request insertion/session W2','request insertion/session W128','insertion-key request/message W2','insertion-key request/message W128'];x['values']=vals
        ledger['f17_cross_rows.tex']={'rows':crossledger,'n_a25_rounding':'Original integer-byte ratio1.414542...rounds1.41; no double rounding.'}
        samplepath=ROOT/'paper/tables/d9_windows.tex';samples=[]
        for line in samplepath.read_text().splitlines():
            if line.startswith('%'):continue
            if line==r'\midrule':samples.append(line);continue
            body=line.split('%')[0].strip();cells=body.removesuffix(r'\\').strip().split(' & ')
            assert len(cells)==8,cells
            samples.append(row(*cells[:6]))
        tables['f17_sample_rows.tex']=samples
        ledger['f17_sample_rows.tex']={'source':{'file':str(samplepath.relative_to(ROOT)),'sha256':R.sha(samplepath)},'columns':'sample,sessions,requests,decimalGB,meanNa,peakNa;unusedFandh2removed','measurement_changed':False}
    for name,rows in tables.items():
        text='% generated by paper/scripts/final17_tables.py; saved verified measurements only\n'+'\n'.join(rows)+'\n'
        if args.check: assert (ROOT/'paper/tables'/name).read_text()==text,name
        (out/name).write_text(text)
    for name,h in src.hashes.items():assert R.sha(ROOT/name)==h,name
    report={'status':'passed','source_sha256':src.hashes,'tables':ledger,'generator_sha256':R.sha(Path(__file__)),'new_measurements':False,'cloud':False,'public_update':False,'check':args.check}
    (out/'f17_display_sources.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':'passed','tables':{name:len(rows) for name,rows in tables.items()},'source_files':len(src.hashes),'check':args.check},indent=2))
if __name__=='__main__':main()
