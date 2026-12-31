"""Audit both passes against the original same-host run. No database access."""
import json
from itertools import product
from pathlib import Path
import sys
from statistics import mean

from summarize import ROOT, read, sha, table, main as summarize

ORIG = ROOT / 'results/pvldb_factor/apr21'
DIGEST = '06365df714567a39dbf8c832340c7c3d8e437299f46b7e35aa27b848cf587c84'
CODE = Path(__file__).resolve().parent
NAMES = {'req':'JSON', 'typ':'Typed', 'msg':'Message'}
PASSES = {16:('smalltimed','smallfirst'), 256:('measured','largeafter')}
KEY = ['layout','klass','clients','idx']
CLASSES = ['rare','medium','common']
METRICS = ['mean_ms','p50_ms','p95_ms','cps_mean']
load = lambda p: json.loads(p.read_text())


def group(path, keys):
    rows = read(path)
    d = {tuple(row[k] for k in keys):row for row in rows}
    assert len(d) == len(rows)
    return d


def verify_original():
    assert sha(ORIG/'VALIDATION.json') == DIGEST
    for k, v in load(ORIG/'VALIDATION.json')['files_sha256'].items():
        assert sha(ROOT/k) == v, k


def storage(base):
    old256, old16, new16, new256 = [
        {x['layout']:x for x in read(p/'sizes.csv')}
        for p in [ORIG, ORIG/'small', base, base/'replacement']]
    rows = []
    for v in NAMES:
        old = old256[v]
        implied = int(old['merged_B']) + int(old16[v]['increment_B'])
        for kib, new in [(16, new16[v]), (256, new256[v])]:
            recorded = implied if kib==16 else int(old['with_index_B'])
            charge = int(new['index_B']) + int(new['mark_B'])
            measured = int(new['with_index_B'])
            raw = int(new['merged_B'])
            rows.append(dict(layout=v, filter_KiB=kib, original_B=recorded,
                        original_method='implied' if kib==16 else 'direct',
                        merged_B=raw, index_B=int(new['index_B']), mark_B=int(new['mark_B']),
                        filter_and_mark_B=charge, isolated_total_B=measured, delta_B=measured-recorded,
                        unexplained_B=measured-raw-charge, parts=int(new['parts'])))
    table(base/'STORAGE.csv', rows)
    return rows


def round_thresholds(d, kib, trial):
    """Report paired-round variability without treating the rounds as independent samples."""
    q1 = read(d/'retrieval.csv')
    q2 = read(d/'obs.csv')
    out = []
    for j in ('1','2','3'):
        one = {v:mean(float(x['ms']) for x in q1 if x['run']==j and x['layout']==v) for v in NAMES}
        for cls,idx in product(CLASSES,('0','1')):
            two = {}
            for v in NAMES:
                part = [x for x in q2 if x['run']==j and x['klass']==cls and x['layout']==v
                        and x['idx']==idx and x['clients']=='1']
                assert len(part)==9 and sorted(x['lit'] for x in part)==list('000111222')
                two[v] = mean(float(x['ms']) for x in part)
            for v in ('req','typ'):
                a, b = one['msg']-one[v], two[v]-two['msg']
                if a*b>0:
                    state='message_above' if a>0 else 'message_below'
                else:
                    state='request_dominates' if a>=0 else 'message_dominates'
                out.append(dict(filter_KiB=kib,trial=trial,run=j,layout=v,klass=cls,idx=idx,
                                q1_request_ms=one[v],q1_message_ms=one['msg'],q2_request_ms=two[v],q2_message_ms=two['msg'],
                                a_ms=a,b_ms=b,qstar_pct=100*a/(a+b) if a*b>0 else '',state=state))
    return out


def compare(base):
    verify_original()
    sizes = storage(base)
    paired, q1, crossings, ranks, contrasts, status = [], [], [], [], [], {}
    sensitivity = []
    for kib, (old, new) in PASSES.items():
        summarize(base, new)
        a = ORIG/old
        b = base/new
        stat = load(b/'VALIDATION.json')
        meta, orig = load(b/'env.json'), load(a/'env.json')
        assert meta['driver_sha256'] == sha(ROOT/'code/pvldb_factor/measure.py')
        for k in ['machine','cpu','ncpu','mem_bytes','kernel','clickhouse','python',
                  'settings','rounds','seed','clients','calls','inputs']:
            assert meta[k] == orig[k], k
        old_server = load(a/'server_slot0.json')
        new_server = load(b/'server_slot0.json')
        for k in ('version','max_server_memory_usage','background_pool_size','pool_zero_thresholds','cpus_allowed'):
            assert old_server[k] == new_server[k], k
        sensitivity.extend(round_thresholds(a,kib,'original'))
        sensitivity.extend(round_thresholds(b,kib,'reverse'))
        for k, h in meta['inputs'].items():
            assert sha(ROOT/k)==h
        assert load(b/'isolated.json')['driver_sha256'] == sha(CODE/'run.py')
        assert load(b/'isolated.json')['q1_source_sha256'] == sha(ROOT/'processed/eab/exgentic/v2r0421/params.json')
        assert stat['filter_KiB']==kib
        # Equal client assignments, targets and oracle counts, including order within rounds.
        for file, keys in [('obs',['run','num',*KEY,'worker','op','lit','expected','got','ok']),
                           ('warm',['layout','klass','lit','idx','sessions']),
                           ('retrieval',['run','layout','probe','ok'])]:
            def ordered(d):
                return [tuple(row[k] for k in keys) for row in read(d/(file+'.csv'))]
            assert ordered(a) == ordered(b), file
        plans_new = read((base if kib==16 else base/'replacement')/'plans.csv')
        plans_old = read((ORIG/'small' if kib==16 else ORIG)/'plans.csv')
        def plan_keys(rows):
            return sorted(tuple(r[key] for key in ['layout','klass','lit','kept','total','oracle_sessions'])
                          for r in rows if r.get('idx','1')=='1')
        assert len(plan_keys(plans_new))==27 and plan_keys(plans_new)==plan_keys(plans_old)
        status[kib] = {k:v for k,v in stat.items() if 'sha256' not in k}
        ds = [group(d/'q2_summary.csv',KEY) for d in (a,b)]
        assert len(ds[0])==len(ds[1])==54 and ds[0].keys()==ds[1].keys()
        for key, x in ds[0].items():
            y = ds[1][key]
            row = dict(filter_KiB=kib, **dict(zip(KEY,key)))
            for m in METRICS:
                u, v = float(x[m]), float(y[m])
                row['original_'+m] = u
                row['reverse_'+m] = v
                row['change_pct_'+m] = 100*(v/u - 1)
            paired.append(row)
        for fname, keys, fields, out in [
                ('q1_summary',['layout'],METRICS[:-1],q1),
                ('qstar',['layout','klass','idx'],['a_ms','b_ms','state','qstar_pct'],crossings)]:
            before, after = [group(d/(fname+'.csv'), keys) for d in (a,b)]
            assert before.keys()==after.keys()
            for key, x in before.items():
                row = dict(filter_KiB=kib, **dict(zip(keys,key)))
                for f in fields:
                    row['original_'+f]=x[f]
                    row['reverse_'+f]=after[key][f]
                out.append(row)
        # Pairwise direction for Q2. Index-vs-scan is a separate comparison.
        for cls,n,metric in product(CLASSES, ['1','4','32'], METRICS):
            def winner(first,second,labels):
                if first==second:return 'tie'
                return labels[int((first>second) if metric!='cps_mean' else (first<second))]
            def add(out, label, key1, key2, labels, **extra):
                row=dict(filter_KiB=kib, klass=cls, clients=n, metric=metric, layout=label, **extra)
                for tag,d in zip(('original','reverse'),ds):
                    u, v = float(d[key1][metric]), float(d[key2][metric])
                    row[tag+'_ratio']=u/v
                    row[tag+'_winner']=winner(u,v,labels)
                row['same_direction']=int(row['original_winner']==row['reverse_winner'])
                out.append(row)
            for v,i in product(('req','typ'),('0','1')):
                add(ranks,v,(v,cls,n,i),('msg',cls,n,i),(v,'msg'),idx=i)
            for v in NAMES:
                add(contrasts,v,(v,cls,n,'1'),(v,cls,n,'0'),('index','scan'))
    for file, rows in [('PAIRED',paired), ('Q1',q1), ('QSTAR',crossings), ('QSTAR_ROUNDS',sensitivity),
                       ('RANKS',ranks), ('INDEX_VS_SCAN',contrasts)]:
        table(base/(file+'.csv'), rows)
    counts=[]
    for kind, rows in [('request_vs_message',ranks),('index_vs_scan',contrasts)]:
        for kib, n, metric in product(PASSES, ['1','4','32'], METRICS):
            keep = [r['same_direction'] for r in rows if r['filter_KiB']==kib and r['clients']==n and r['metric']==metric]
            counts.append(dict(comparison=kind, filter_KiB=kib, clients=n, metric=metric, agree=sum(keep), total=len(keep)))
    table(base/'DIRECTIONS.csv',counts)
    report(base, paired, q1, crossings, counts, sizes, status)
    files = [p for p in base.rglob('*') if p.is_file() and p != base/'VALIDATION.json']
    files += [p for p in CODE.glob('*') if p.is_file()]
    result = dict(cells=len(paired), failures=sum(s['failures'] for s in status.values()),
                  timed_searches=sum(s['Q2'] for s in status.values()), timed_retrievals=sum(s['Q1'] for s in status.values()),
                  passes=status, original_validation_sha256=DIGEST, equal_host_settings=True,
                  equal_call_schedule_and_oracle=True, equal_pruning=True,
                  files_sha256={str(p.relative_to(ROOT)):sha(p) for p in sorted(files)})
    (base/'VALIDATION.json').write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')


def report(base, paired, q1, crossings, counts, sizes, status):
    lines = [
        '# Apr 21 isolated filter replication',
        'The 16 KiB filter ran first and the 256 KiB filter ran second on the same Apple M4 Pro. The original trial used the opposite order. All three representations used session sorting, B16 compression and 64 rows per granule. We matched software, machine configuration, staged data, seed, per-client assignments, target ordinals, hit counts and selected marks. Both trials reuse the same 287 sessions. See the [protocol](../../../code/pvldb_factor_reverse/README.md).',
        '## Active parts with one filter',
        'The earlier 16 KiB comparison used the increment from a second filter on the same table. Here the active parts contained only the target filter and the underlying data. Message totals include the reconstruction index. The 256 KiB installation used an offline copy stripped of its earlier filter.',
        '| Representation | Filter KiB | Unindexed B | Filter and marks B | Total B | Difference from earlier total B |\n|---|---:|---:|---:|---:|---:|']
    for r in sizes:
        lines[-1]+=f"\n| {NAMES[r['layout']]} | {r['filter_KiB']} | {r['merged_B']:,} | {r['filter_and_mark_B']:,} | {r['isolated_total_B']:,} | {r['delta_B']:,} |"
    lines.append('## Search and retrieval across trial orders')
    lines.append('Values are original → reverse. The serial mean and 32-client p95 are in milliseconds. Throughput is the mean calls/s across three 32-client bursts. Each indexed search has a same-pass scan control in [PAIRED.csv](PAIRED.csv). The serial crossover is an estimate from separate Q1 and Q2 means. The same filters need not be optimal for each representation.')
    for kib in PASSES:
        lines.append(f'### {kib} KiB per granule')
        st = status[kib]
        lines.append(f"All {st['Q2']:,} timed searches and {st['Q1']:,} timed retrievals passed the oracle. The 32-client burst reached 32 overlapping calls in {st['overlap_histogram']['32'].get('32',0)} of 54 bursts.")
        lines.append('Q1 serial means in ms were '+', '.join(f"{NAMES[r['layout']]} {float(r['original_mean_ms']):.3f} → {float(r['reverse_mean_ms']):.3f}" for r in q1 if r['filter_KiB']==kib)+'.')
        lines.append('| Representation | Indexed Q2 | Serial mean ms | 32-client p95 ms | 32-client calls/s | Serial crossing, % |\n|---|---|---:|---:|---:|---:|')
        for v, k in product(NAMES,CLASSES):
            def match(r):
                return r['filter_KiB']==kib and r['layout']==v and r['klass']==k and r['idx']=='1'
            calls = {r['clients']:r for r in paired if match(r)}
            stats = [' → '.join(f"{calls[n][phase+'_'+metric]:.2f}" for phase in ('original','reverse'))
                     for n,metric in [('1','mean_ms'), ('32','p95_ms'), ('32','cps_mean')]]
            q = next((r for r in crossings if match(r)),None)
            def state(tag):
                x = q[tag+'_qstar_pct']
                return f"{float(x):.2f}" if x else q[tag+'_state'].replace('_',' ')
            qt = ' → '.join(state(t) for t in ('original','reverse')) if q else 'reference'
            lines[-1]+='\n| '+ ' | '.join([NAMES[v],k,*stats,qt]) +' |'
    lines.append('## Direction of observed differences')
    lines.append('Each entry counts the pairs that retained the same ordering under reversal. The layout comparison covers both scan and indexed Q2 for JSON and typed requests against messages. The second comparison covers all three representations and frequency classes. Small differences can change sign across trials.')
    lines.append('| KiB | Comparison | Serial mean | 4 clients calls/s | 32 clients calls/s | 32 clients p95 |\n|---|---|---:|---:|---:|---:|')
    for kib,kind in product(PASSES,('request_vs_message','index_vs_scan')):
        def count(n,m):
            x = next(r for r in counts if r['filter_KiB']==kib and r['comparison']==kind and r['clients']==n and r['metric']==m)
            return f"{x['agree']}/{x['total']}"
        lines[-1]+='\n| '+' | '.join([str(kib),kind.replace('_',' '),count('1','mean_ms'),count('4','cps_mean'),count('32','cps_mean'),count('32','p95_ms')])+' |'
    lines.append('The second trial also changed the physical installation of the smaller filter. File caches and background load can differ. Two orders on the same workload test whether the observed ordering recurs under those changes. They cannot assign a change exclusively to order, establish sustained capacity or validate a mixed-traffic threshold.')
    (base/'REPORT.md').write_text('\n\n'.join(lines)+'\n')


if __name__=='__main__':
    compare(ROOT/'results/pvldb_factor_reverse'/sys.argv[1])
