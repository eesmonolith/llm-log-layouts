"""Compose an internal numerical report after both passes have been verified."""
from summarize import *
def render(base):
    code=ROOT/'code/pvldb_factor'
    ds=['measured','smalltimed']
    for d in ds:main(base,d)
    assert sha(code/'measure.py')==json.loads((base/'measured/env.json').read_text())['driver_sha256']
    assert sha(code/'small_measure.py')==json.loads((base/'smalltimed/env.json').read_text())['driver_sha256']
    assert sha(code/'check_small.py')==json.loads((base/'small/env.json').read_text())['driver_sha256']
    assert sha(code/'measure.py')==json.loads((base/'smalltimed/env.json').read_text())['measure_sha256']
    for d in ds:
        env=json.loads((base/d/'env.json').read_text())
        for path,h in env['inputs'].items():assert sha(ROOT/path)==h
    for path,h in json.loads((base/'ready.json').read_text())['inputs'].items():
        f=ROOT/path
        if sha(f)!=h:
            assert path=='code/pvldb_factor/common.py' and sha(base/'common_at_build.py')==h
    report=['# Apr 21 matched ClickHouse control',
        'The same Apple M4 Pro served the two layouts with B16 compression and session sorting. Each pass has 54 search conditions and three randomized rounds after verification. Every condition uses three existing substrings from the W10 selection. Each of the rare strings matches 6 of 287 sessions, each medium string 86, and the common strings 237, 237 and 239. The JSON predicate extracts candidate content in a single parse. These times apply to the SQL and 64-row granules of this control.',
        'Each pass includes 450 timed serial retrievals and 2,862 timed Q2 searches. Results were checked against canonical bytes or the exact matching session set. An additional 150 Q1 and 54 Q2 calls warmed each pass. For all timed searches, returned row counts and selected marks match the oracle and EXPLAIN. Short homogeneous bursts use 9, 12 or 32 calls at 1, 4 or 32 clients, respectively, repeated three times. Caches for query results, query conditions and uncompressed blocks were disabled. See [protocol](../../../code/pvldb_factor/README.md) for caveats.',
        '## Index footprint and pruning',
        'The 256 KiB pass ran before the 16 KiB pass. The smaller filter was added separately and the earlier one was disabled for the second pass. The larger-index total includes the reconstruction index for the message layout. Separate filter charges below include marks. The second pass did not build an isolated copy without the original filter.',
        '| Representation | Merged B before indexes | 256 KiB total B | 256 KiB filter + marks B | 16 KiB filter + marks B | Granules |\\n|---|---:|---:|---:|---:|---:|'.replace('\\n','\n')]
    big=read(base/'sizes.csv');small=read(base/'small/sizes.csv')
    names=dict(req='JSON',typ='Typed',msg='Message')
    rowset=[]
    for a,b in zip(big,small):
        v=a['layout']
        assert v==b['layout'] and a['with_index_B']==b['large_only_B']
        large_charge=int(a['index_B'])+int(a['mark_B'])
        small_charge=int(b['index_B'])+int(b['mark_B'])
        assert small_charge==int(b['increment_B'])
        assert large_charge==int(a['with_index_B'])-int(a['merged_B'])
        n=713 if v=='msg' else 125
        rowset.append(f"| {names[v]} | {a['merged_B']} | {a['with_index_B']} | {large_charge} | {small_charge} | {n} |")
    report[-1]+='\n'+'\n'.join(rowset)
    report.append('The same filter budget per granule requires more filters for the message table. See [skip fractions](measured/skip.csv). The smaller filter has independently measured payload and marks. The 256 KiB setting came from the earlier Tier-2 control. Neither setting was optimized per representation.')
    output=[]
    for d in ds:
        status=json.loads((base/d/'VALIDATION.json').read_text())
        assert status['failures']==0 and status['overlap_histogram']['32']=={'32':54}
        kib=status['filter_KiB']
        report.append(f'## {kib} KiB per granule')
        means=read(base/d/'q1_summary.csv')
        report.append('Q1 serial means in ms were '+', '.join(f"{names[r['layout']]} {float(r['mean_ms']):.3f}" for r in means)+'.')
        q2=read(base/d/'q2_summary.csv')
        rows={(r['layout'],r['klass'],int(r['idx']),int(r['clients'])):r for r in q2}
        qstar={(r['layout'],r['klass'],int(r['idx'])):r for r in read(base/d/'qstar.csv')}
        lines=['| Representation | Selectivity | Scan → filter, serial mean ms | Scan → filter, 4 clients calls/s | Scan → filter, 32 clients calls/s | Scan → filter, 32 clients p95 ms |','|---|---|---:|---:|---:|---:|']
        for v,k in itertools.product(names,('rare','medium','common')):
            values=[]
            for c,metric in [(1,'mean_ms'),(4,'cps_mean'),(32,'cps_mean'),(32,'p95_ms')]:
                values.append(' → '.join(f'{float(rows[v,k,i,c][metric]):.2f}' for i in (0,1)))
            lines.append(f'| {names[v]} | {k} | '+' | '.join(values)+' |')
            for idx in (0,1):
                for c in (1,4,32):
                    row=rows[v,k,idx,c]
                    crossing=qstar.get((v,k,idx),{}) if c==1 else {}
                    output.append(dict(pass_KiB=kib,**row,qstar_pct=crossing.get('qstar_pct',''),state=crossing.get('state','')))
        report.append('\n'.join(lines))
        report.append(f'[Cell means, p50, p95 and replicate ranges]({d}/q2_summary.csv) · [Serial estimates]({d}/qstar.csv) · [Verification]({d}/VALIDATION.json)')
    report.extend(['## Scope and deviations',
       'A preliminary local schema probe occupied the original port briefly. A busy-port check stopped the first build attempt before any benchmark calls. The new private ports are listed in the protocol. After the build the read-only free-space check was adjusted, with the original helper retained. All measured episodes completed without query or oracle errors. Index build timings are single observations, excluded from performance comparisons.',
       'The 16 KiB follow-up was added after seeing the 256 KiB results. It uses a fresh server and its own paired scan. The two passes share logs, targets and seeds and are not independent samples. The physical settings and query paths differ from the earlier ClickHouse VM. Search-only burst rates and p95 do not predict sustained mixed-workload throughput. Serial thresholds are conditional on the measured retrieval and substring mix.'])
    (base/'REPORT.md').write_text('\n\n'.join(report)+'\n')
    table(base/'ALL_CELLS.csv',output)
    files=[p for p in base.rglob('*') if p.is_file() and p!=base/'VALIDATION.json']+list(code.glob('*.py'))+[code/'README.md']
    summary=dict(cells=len(output),failures=sum(int(r['failures']) for r in output),timed_searches=sum(int(r['calls']) for r in output),timed_retrievals=900,
        files_sha256={str(p.relative_to(ROOT)):sha(p) for p in sorted(files)})
    (base/'VALIDATION.json').write_text(json.dumps(summary,indent=2,sort_keys=True)+'\n')
if __name__=='__main__':render(ROOT/'results/pvldb_factor'/sys.argv[1])
