"""Aligned content differences in the eight public samples.

From the package root run python3.11 -IB code/pvldb7_edits/profile.py
to verify aggregate arithmetic against the saved source-audit counts.
For a fresh profile, prepare the S20 stages and pass --work /private/work
--out /private/new/results. The two outputs contain aggregates only.

Adjacent calls use session turn order (Exgentic completion and OpenHands
action records, not observed service arrivals). Pair array positions with
matching role and tool name and two nonempty content fields. The common
prefix and suffix are maximal and do not overlap. Difference span measures
the longer remaining UTF-8 content in bytes. It can include unchanged bytes
between multiple edits. Positional shifts and replacements cannot be
distinguished from edits. No inference about user actions is intended.
"""
import argparse, csv, hashlib, io, itertools, json, platform, re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TAGS = 'v2d0224 v2d0128 v2d0503 v2d0423 v2r0125 v2r0412 v2r0421 ohs21'.split()
AUDIT = ROOT / 'results/pvldb_source_oracle/20261227'
SAVED = ROOT / 'results/pvldb7_edits'
FIELDS = ('sessions requests adjacent_calls shared_positions role_tool_mismatch '
          'missing_content comparable unchanged changed span_1pct span_10pct '
          'span_1B span_le32B unchanged_ascii1 unchanged_ascii32').split()
RATES = 'changed span_1pct span_10pct span_1B span_le32B'.split()
ASCII1 = re.compile(rb'[ -~]')
ASCII32 = re.compile(rb'[ -~]{32}')


def receipt(tag):
    r = json.loads((AUDIT / (tag+'.json')).read_text())
    assert r['source_stable'] and not r['mismatched_bytes'] and not r['mismatched_keys']
    return r


def proof(b):
    return hashlib.sha256(b).hexdigest()


def span(a,b):
    """Equivalent to removing one common prefix then a disjoint common suffix."""
    n = min(len(a),len(b))
    def common(x,y):
        low, high = 0, n + 1
        while low+1 < high:
            mid = (low+high)//2
            if x[:mid] == y[:mid]:
                low = mid
            else:
                high = mid
        return low
    prefix = common(a,b)
    suffix = common(a[::-1],b[::-1]) if prefix < n else 0
    return max(len(a),len(b)) - min(n,prefix+suffix)


def selftest():
    # Exhaustively compare small strings against a second direct implementation.
    words = [bytes(t) for i in range(6) for t in itertools.product((65,66),repeat=i)]
    for a in words:
        for b in words:
            x,y = a,b
            while x and y and x[0]==y[0]:
                x,y = x[1:],y[1:]
            while x and y and x[-1]==y[-1]:
                x,y = x[:-1],y[:-1]
            assert span(a,b)==max(len(x),len(y))
    assert ASCII32.search(b' '*32) and not ASCII32.search(b'~'*31+b'\x7f')


def streams(stage,ref,table,cols):
    import pyarrow.parquet as pq
    f = stage/(table+'.parquet')
    with f.open('rb') as src:
        assert hashlib.file_digest(src,'sha256').hexdigest()==ref['staged_sha256'][f.name]
    def rows():
        for batch in pq.ParquetFile(f).iter_batches(batch_size=256,columns=cols,use_threads=False):
            yield from batch.to_pylist()
    return itertools.groupby(rows(),key=lambda x:x['sid'])


def profile(work,tag):
    ref = receipt(tag)
    stage = work/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    messages = streams(stage,ref,'messages',['sid','ord','role','tool_name','content'])
    calls = streams(stage,ref,'requests',['sid','turn','ords'])
    c = Counter()
    seen = set()
    for (s,ms),(q,cs) in zip(messages,calls,strict=True):
        assert s==q and s not in seen
        seen.add(s)
        c['sessions'] += 1
        by_id = {}
        for m in ms:
            assert m['ord'] not in by_id
            by_id[m['ord']] = (m['role'],m['tool_name'],(m['content'] or '').encode())
        ascii_cache = {}
        last = None
        for turn,r in enumerate(cs):
            assert turn==r['turn']
            c['requests'] += 1
            row = r['ords']
            assert all(k in by_id for k in row)
            if last is not None:
                c['adjacent_calls'] += 1
                c['shared_positions'] += min(len(row),len(last))
                for i,j in zip(last,row):
                    a,t,x = by_id[i]
                    b,u,y = by_id[j]
                    if a!=b or t!=u:
                        c['role_tool_mismatch'] += 1
                    elif not x or not y:
                        c['missing_content'] += 1
                    else:
                        c['comparable'] += 1
                        if x==y:
                            c['unchanged'] += 1
                            if i not in ascii_cache:
                                ascii_cache[i] = (bool(ASCII1.search(x)),bool(ASCII32.search(x)))
                            one,many = ascii_cache[i]
                            c['unchanged_ascii1'] += one
                            c['unchanged_ascii32'] += many
                        else:
                            c['changed'] += 1
                            d,n = span(x,y),max(len(x),len(y))
                            assert 0 < d <= n
                            c['span_1pct'] += d<=max(1,n//100)
                            c['span_10pct'] += d<=max(1,n//10)
                            c['span_1B'] += d==1
                            c['span_le32B'] += d<=32
            last = row
    return c


def checked(tag,c):
    ref = receipt(tag)
    assert c['requests']==ref['requests'] and c['sessions']==ref['sessions']
    assert c['adjacent_calls']==c['requests']-c['sessions']
    assert c['shared_positions']==c['comparable']+c['missing_content']+c['role_tool_mismatch']
    assert c['comparable']==c['unchanged']+c['changed']>0
    assert 0<=c['span_1B']<=c['span_1pct']<=c['span_10pct']<=c['changed']
    assert c['span_1B']<=c['span_le32B']<=c['changed']
    assert 0<=c['unchanged_ascii32']<=c['unchanged_ascii1']<=c['unchanged']
    return {'sample':tag, **{k:c[k] for k in FIELDS},
            **{k+'_percent':format(c[k]*100/c['comparable'],'.9f') for k in RATES}}


def show(rows):
    buf = io.StringIO()
    w = csv.DictWriter(buf,fieldnames=list(rows[0].keys()),lineterminator='\n')
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--work',type=Path)
    ap.add_argument('--out',type=Path,default=SAVED)
    args = ap.parse_args()
    if not __debug__:
        raise RuntimeError('Run with assertions enabled')
    selftest()
    out = args.out/'profile.csv'
    receipt_path = args.out/'profile.json'
    inputs = {tag:{k:v for k,v in receipt(tag)['staged_sha256'].items()
                   if k in ('messages.parquet','requests.parquet')} for tag in TAGS}
    if args.work:
        import pyarrow
        args.out.mkdir(exist_ok=True,parents=True)
        assert not out.exists() and not receipt_path.exists()
        rows = []
        for tag in TAGS:
            row = checked(tag,profile(args.work,tag))
            rows.append(row)
            print(tag,row['comparable'],row['span_1pct'],row['span_10pct'],flush=True)
        data = show(rows)
        with out.open('xb') as f:
            f.write(data)
        audit = dict(algorithm='aligned-utf8-span-v1',staged_sha256=inputs,
                     aggregate_sha256=proof(data),python=platform.python_version(),
                     pyarrow=pyarrow.__version__,machine=platform.machine(),system=platform.system(),
                     release=platform.release(),runs=1,deterministic=True)
        with receipt_path.open('x') as f:
            json.dump(audit,f,indent=2,sort_keys=True)
            f.write('\n')
    info = json.loads(receipt_path.read_text())
    data = out.read_bytes()
    assert info['aggregate_sha256']==proof(data) and info['staged_sha256']==inputs
    rows = list(csv.DictReader(io.StringIO(data.decode())))
    assert [r['sample'] for r in rows]==TAGS
    assert show([checked(r['sample'],{k:int(r[k]) for k in FIELDS}) for r in rows])==data
    print('Verified aligned content counts and rates on',len(rows),'samples.')


if __name__=='__main__':
    main()
