"""Check the complete cell matrix, W7 reference sizes, and measured call identities."""
from collections import defaultdict
import csv
from hashlib import sha256
import json
import math
from pathlib import Path
import statistics as st
import sys

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'results/pvldb_duck_cause'
OLD = ROOT / 'results/pvldb_final_exp/raw'
TAGS = {'A':'OH', 'B':'Apr21'}
EXTRA = {'native','native_zstd','pq_z3_rg1k','native_ram'}
METRICS = ['execute','fetch','assemble','codec','residual','index_execute','index_fetch','total']


def read(path):
    with path.open() as f:
        yield from csv.DictReader(f)


def write(path, rows):
    with path.open('w',newline='') as f:
        wr=csv.DictWriter(f,fieldnames=rows[0].keys())
        wr.writeheader()
        wr.writerows(rows)


def pct(values, p):
    return sorted(values)[math.ceil(len(values)*p)-1]


def digest(path):
    h=sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1<<20),b''):
            h.update(chunk)
    return h.hexdigest()


def summarize(paths, output, omit):
    output.mkdir(parents=True,exist_ok=False)
    w7 = defaultdict(list)
    for row in read(OLD/'w7_q1_obs.csv'):
        w7[TAGS[row['log']],row['config'],row['layout']].append(float(row['wall_ms']))
    assert len(w7) == 24 and all(len(v)==750 for v in w7.values())
    groups=defaultdict(list)
    w7_storage={(TAGS[r['log']],r['config']):r for r in read(OLD/'w7_bytes.csv')}
    sizes=[]
    receipts={}
    cells=[]
    physical=[]
    for path in paths:
        env=json.loads((path/'environment.json').read_text())
        assert env['duckdb']=='1.4.5' and env['targets']==50 and env['runs']==3
        assert env['query_threads']==6 and env['query_memory']=='8GB'
        assert (path/'complete.json').exists()
        for name,h in env['input_sha256'].items():
            assert digest(ROOT/name)==h
        for f in path.iterdir():
            if f.is_file():
                receipts[str(f.relative_to(ROOT))] = digest(f)
        cells.extend(read(path/'cells.csv'))
        physical.extend(read(path/'physical.csv'))
        if (path/'w7_bytes.csv').exists():
            for r in read(path/'w7_bytes.csv'):
                old=w7_storage[TAGS[r['log']],r['config']]
                for col in ('request_rows','message_rows','row_group','duckdb','level'):
                    assert r[col]==old[col], (col,r['config'])
                for col in ('request_B','message_B','index_B'):
                    sizes.append(dict(log=TAGS[r['log']],config=r['config'],table=col[:-2],
                                      original_B=int(old[col]),current_B=int(r[col]),
                                      change_B=int(r[col])-int(old[col])))
        for row in read(path/'obs.csv'):
            key=(row['log'],row['config'],row['mode'],row['layout'])
            assert row['oracle_ok']=='1'
            assert all(int(row[m+'_ns'])>=0 for m in METRICS)
            assert sum(int(row[m+'_ns']) for m in METRICS[:5])==int(row['total_ns'])
            assert int(row['index_execute_ns'])<=int(row['execute_ns'])
            assert int(row['index_fetch_ns'])<=int(row['fetch_ns'])
            groups[key].append(row)
    pairs=sorted({(log,cfg) for log,cfg,_ in w7})
    if ('OH','native_ram','direct','req') in groups:
        pairs.remove(('OH','native'))
        pairs.append(('OH','native_ram'))
    omissions=set()
    for token in omit:
        log,cfg=token.split('/')
        pairs.remove((log,cfg))
        omissions.add(token)
    expected={(log,cfg,'direct',lay) for log,cfg in pairs for lay in ('req','msg','key')}
    expected|={(log,cfg,mode,lay) for log,cfg in pairs if cfg in EXTRA for mode in ('codec','http') for lay in ('req','msg')}
    assert set(groups)==expected
    assert len(cells)==len(pairs) and len(physical)==3*len(pairs)
    rows=[]
    means={}
    for k,g in sorted(groups.items()):
        log,cfg,mode,layout=k
        assert len(g)==150 and {(int(r['run']),int(r['probe'])) for r in g}=={
            (run,probe) for run in (1,2,3) for probe in range(50)}
        v={m:[int(r[m+'_ns'])/1e6 for r in g] for m in METRICS}
        avg={m:st.mean(x) for m,x in v.items()}
        means[k]=avg
        byrun=[st.mean(int(r['total_ns'])/1e6 for r in g if int(r['run'])==run) for run in (1,2,3)]
        rows.append(dict(log=log,config=cfg,mode=mode,layout=layout,n=len(g),
                         **{m+'_ms':round(x,6) for m,x in avg.items()},
                         p50_ms=round(pct(v['total'],.50),6),p95_ms=round(pct(v['total'],.95),6),
                         min_run_mean_ms=round(min(byrun),6),max_run_mean_ms=round(max(byrun),6),
                         mean_response_B=round(st.mean(int(r['response_B']) for r in g),2)))
    contrasts=[]
    for log,cfg in pairs:
        req,msg,key=[means[log,cfg,'direct',layout] for layout in ('req','msg','key')]
        matched=cfg!='native_ram'
        wreq,wmsg=[st.mean(w7[log,cfg,layout]) for layout in ('req','msg')] if matched else ('','')
        delta=req['total']-msg['total']
        rec=dict(log=log, config=cfg, W7_req_ms=wreq,W7_msg_ms=wmsg, req_ms=req['total'],msg_ms=msg['total'],
                 req_minus_msg_ms=delta, execute_delta_ms=req['execute']-msg['execute'],
                 fetch_delta_ms=req['fetch']-msg['fetch'],assemble_delta_ms=req['assemble']-msg['assemble'],
                 residual_delta_ms=req['residual']-msg['residual'],req_turn_only_ms=key['total'],
                 req_minus_turn_ms=req['total']-key['total'],msg_assemble_ms=msg['assemble'],
                 same_rank=int((wreq>wmsg)==(delta>0)) if matched else '')
        assert abs(sum(rec[m+'_delta_ms'] for m in ('execute','fetch','assemble','residual'))-delta)<1e-6
        contrasts.append({k:round(v,6) if isinstance(v,float) else v for k,v in rec.items()})
    routes=[]
    for log,cfg in pairs:
        if cfg not in EXTRA:continue
        row=dict(log=log,config=cfg)
        for layout in ['req','msg']:
            d,c,h=[means[log,cfg,mode,layout] for mode in ('direct','codec','http')]
            for mode,x in [('direct',d),('codec',c),('http',h)]:
                row[layout+'_'+mode+'_ms']=round(x['total'],6)
            row[layout+'_http_minus_codec_ms']=round(h['total']-c['total'],6)
            row[layout+'_http_other_ms']=round(h['residual'],6)
            for mode in ('codec','http'):
                response_sizes={(r['probe'],r['response_B']) for r in groups[log,cfg,mode,layout]}
                if mode=='codec':a=response_sizes
                else:assert a==response_sizes and len(a)==50
        routes.append(row)
    write(output/'sizes.csv',sizes)
    write(output/'components.csv',rows)
    write(output/'contrasts.csv',contrasts)
    write(output/'routes.csv',routes)
    write(output/'physical.csv',physical)
    write(output/'cells.csv',cells)
    exact=[r for r in contrasts if r['config']!='native_ram']
    matched_routes=[r for r in routes if r['config']!='native_ram']
    assert len(sizes)==len(exact)*3
    record=dict(omissions=sorted(omissions),sha256=receipts,size_control_sha256=digest(OLD/'w7_bytes.csv'),
                physical_tables=len(sizes),same_byte_counts=sum(s['change_B']==0 for s in sizes), reference_sha256=digest(OLD/'w7_q1_obs.csv'),
                summarizer_sha256=digest(Path(__file__)), verified_retrievals=sum(len(g) for k,g in groups.items() if k[-1]!='key'),
                turn_controls=sum(len(g) for k,g in groups.items() if k[-1]=='key'),
                direct_message_faster=sum(r['req_ms']>r['msg_ms'] for r in exact),
                direct_same_as_W7=sum(r['same_rank'] for r in exact),
                loopback_message_faster=sum(r['req_http_ms']>r['msg_http_ms'] for r in matched_routes),
                matched_conditions=len(exact), matched_http_conditions=len(matched_routes),additional_in_memory=len(contrasts)-len(exact))
    (output/'checks.json').write_text(json.dumps(record,indent=2)+'\n')
    print({k:v for k,v in record.items() if type(v)==int})


if __name__=='__main__':
    assert not sys.flags.optimize
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument("output")
    parser.add_argument("runs",nargs="+")
    parser.add_argument("--omit",action="append",default=[])
    args=parser.parse_args()
    summarize([OUT/d for d in args.runs],OUT/args.output,args.omit)
