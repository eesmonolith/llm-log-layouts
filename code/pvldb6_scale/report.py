"""Verify all ledgers and derive latency and synchronized burst summaries offline."""
from pathlib import Path
import collections, csv, hashlib, io, json, math, statistics, sys

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
O = ROOT / 'results/pvldb6_scale'
T = O / 'timed'
OUT = O / 'report'
READ = lambda path: json.loads(path.read_bytes())
SHA = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()


def rows(path):
    with path.open(newline='') as stream:
        return list(csv.DictReader(stream))


def csv_bytes(entries):
    output = io.StringIO(newline='')
    writer = csv.DictWriter(output, fieldnames=list(entries[0]), lineterminator='\n')
    writer.writeheader()
    writer.writerows(entries)
    return output.getvalue().encode()


def group(records, *fields):
    result = collections.defaultdict(list)
    for r in records:
        result[tuple(r[f] for f in fields)].append(r)
    return result


def stats(records):
    lat = sorted(float(r['wall_ms']) for r in records)
    assert all(math.isfinite(x) and x > 0 for x in lat)
    return {'n': len(lat), 'mean_ms': statistics.mean(lat), 'sd_ms': statistics.stdev(lat),
            'p50_ms': statistics.median(lat), 'p95_ms': lat[math.ceil(.95 * len(lat)) - 1]}


def verify():
    finish = READ(T/'complete.json')
    assert finish['status'] == 'success'
    for fn, digest in finish['hashes'].items():
        assert SHA(T/fn) == digest, fn
    build = READ(O/'build/protocol.json')
    for fn, digest in build['sha256'].items():
        assert SHA(ROOT/fn) == digest, fn
    checks = READ(O/'source.json')
    tables = READ(O/'stream/complete.json')
    assert checks['checked'] and checks['stream'] == SHA(O/'stream/complete.json')
    assert checks['script'] == SHA(D/'source.py') and tables['script'] == SHA(D/'stream.py')
    totals = checks['totals']
    assert [totals[k] for k in ('sessions','requests','messages','body_B')] == [9078,206915,914671,29996366328]
    assert checks['pins'] == READ(ROOT/'results/pvldb3_scale/stage.json')['source_sha256']
    sizes = {}
    for tbl, n in [('arr_msg',914671), ('arr_typ',206915), ('arr_req',206915)]:
        record = tables['tables'][tbl]
        info = O/'build'/('typ16' if tbl=='arr_typ' else 'msg16')
        raw = next(r for r in rows(info/'sizes.csv') if r['table']==tbl)
        assert READ(info/'build.json')['errors']==0 and raw['parts']=='1'
        assert record['exact'] and record['rows'] == int(raw['rows']) == n
        assert record['bytes']==int(raw['bytes']) and record['uncompressed']==int(raw['uncompressed'])
        sizes[tbl] = record
    protocol = READ(T/'protocol.json')
    oracle = READ(O/'oracle.json')
    assert oracle['stage'] == SHA(ROOT/'results/pvldb3_scale/stage.json')
    assert oracle['script'] == SHA(D/'oracle.py') and protocol['oracle'] == SHA(O/'oracle.json')
    assert protocol['code'] == SHA(D/'timing.py') and protocol['cache_driver'] == SHA(ROOT/'code/pvldb3_ops/pages.py')
    targets = {k:v['count'] for k,v in oracle['targets'].items()}
    assert targets == totals['hits'] == dict(rare1=99, rare2=182, rare3=184, medium=3095, common=8194)
    profile = group(rows(T/'profile.csv'), 'tag')
    serial = rows(T/'serial.csv')
    bursts = rows(T/'bursts.csv')
    pages = READ(T/'pages.json')
    assert len(serial)==490 and len(bursts)==76
    assert len(profile)==len(serial+bursts) and {(r['tag'],) for r in serial+bursts}==set(profile)
    for r in serial + bursts:
        sql = profile[r['tag'],]
        assert len(sql)==(2 if r.get('query')=='q1' and r['layout']=='msg' else 1)
        assert r['verified']=='1' and int(r['pages'])==pages[r['layout']]>0
        cold = r.get('cache')=='cold'
        assert int(r['before'])==(0 if cold else int(r['pages']))
        if r.get('query')!='q1':
            assert int(sql[0]['result_rows'])==targets[r['target']]
        if r.get('cache') and r['rep']!='0':
            assert cold == (sum(int(s['mark_misses']) for s in sql)>0)
    serial = [r for r in serial if r['rep']!='0']
    bursts = [r for r in bursts if r['rep']!='0']
    assert len(serial)==420 and len(bursts)==60
    q1 = {str(i) for i in range(30)}
    serial_stats = []
    groups = group(serial,'query','cache','layout')
    assert len(groups)==8
    for (query,cache,layout), all_rows in sorted(groups.items()):
        probes = q1 if query=='q1' else set(targets)
        assert collections.Counter((r['rep'],r['target']) for r in all_rows)==collections.Counter(
            (str(rep),k) for rep in range(1,4) for k in probes)
        if query=='q1':
            labels = {'all':all_rows}
        else:
            labels = {'rare':[r for r in all_rows if r['target'].startswith('rare')]}
            labels.update({k:[r for r in all_rows if r['target']==k] for k in targets})
        for target, subset in labels.items():
            serial_stats.append(dict(query=query, cache=cache, layout=layout, target=target, **stats(subset)))
    burst_stats = []
    concurrent = 0
    groups = group(bursts,'target','clients','layout')
    assert len(groups)==8
    for (target,clients,layout), all_rows in sorted(groups.items()):
        rates = []
        for rep in ('1','2','3'):
            subset = [r for r in all_rows if r['rep']==rep]
            assert len(subset)==int(clients)
            sql = [profile[r['tag'],][0] for r in subset]
            start = [int(r['start_ns']) for r in subset]
            end = [int(r['end_ns']) for r in subset]
            assert min(end)>max(start)
            assert min(s['end'] for s in sql)>max(s['start'] for s in sql)
            concurrent += len(sql)>1
            rates.append(1e9*len(subset)/(max(end)-min(start)))
        burst_stats.append(dict(target=target,clients=clients,layout=layout,bursts=len(rates),
                                mean_qps=statistics.mean(rates),sd_qps=statistics.stdev(rates),
                                min_qps=min(rates),max_qps=max(rates),**stats(all_rows)))
    assert concurrent==12
    return {'serial.csv':csv_bytes(serial_stats), 'bursts.csv':csv_bytes(burst_stats)}, dict(
        totals=totals, tables=sizes, measured_serial=len(serial), measured_burst_calls=len(bursts),
        measured_bursts=24, four_client_intersections=concurrent, cold_pages_zero=210,
        warm_pages_full=210, cold_positive_mark_misses=210, warm_no_mark_misses=210,
        serial_warmups=70, burst_warmups=16, sql_statements_including_warmups=sum(map(len,profile.values())),
        evidence={k: SHA(O/k) for k in ('timed/complete.json','source.json','stream/complete.json',
                                       'oracle.json','build/protocol.json')},
        report_sha256=SHA(Path(__file__)))


def main(check=False):
    files, manifest = verify()
    manifest['derived'] = {k:hashlib.sha256(v).hexdigest() for k,v in files.items()}
    files['VALIDATION.json'] = (json.dumps(manifest,indent=2)+'\n').encode()
    if not check:
        OUT.mkdir()
    for name, data in files.items():
        path = OUT/name
        if check:
            assert path.read_bytes()==data, name
        else:
            with path.open('xb') as handle:
                handle.write(data)
    print('Verified 420 serial measurements, 24 bursts and 206915 requests in each layout.')


if __name__=='__main__':
    if not __debug__ or sys.argv[1:] not in ([],['--check']):
        raise SystemExit('Use python -B report.py [--check] without -O.')
    main('--check' in sys.argv)
