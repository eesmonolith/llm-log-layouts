"""Verify release identities, document references, plotted values and reported thresholds offline."""
import csv, hashlib, json, math, re
from pathlib import Path
root=Path(__file__).resolve().parents[1]
if not __debug__: raise RuntimeError('Assertions required')
def read(s):
    with (root/s).open() as f:return list(csv.DictReader(f))
def check_rows():
    registry=json.loads((root/'supplement/REBUILD.json').read_text())
    assert registry['supplement_sha256']==hashlib.sha256((root/'supplement/SUPPLEMENT.md').read_bytes()).hexdigest()
    assert registry['csv_outputs']['S1_screening_days']['sha256']==hashlib.sha256((root/'supplement/data/S1_screening_days.csv').read_bytes()).hexdigest()

    doc=(root/'supplement/SUPPLEMENT.md').read_text()
    data={row['sample']:row for row in read('supplement/data/S10_SYMMETRIC.csv') if row['level']=='3'}
    jan,=[row for row in read('results/pvldb8_wide/SYMMETRIC.csv') if row['level']=='3' and row['sample']=='v2r0125']
    data['v2r0125']=jan
    # Table 5a. Use the same one-frame, 512 MiB condition for both terms.
    repeat_share = []
    for key, z in data.items():
        numerator = int(z["repeat_seq_B"])
        denominator = int(z["wide_net_B"])
        assert denominator == int(z["wide_request_B"]) - int(z["wide_message_B"]) - int(z["wide_request_index_B"])
        pct = 100*numerator/denominator
        repeat_share.append(pct)
        assert f"| {key} | {numerator:,} | {denominator:,} | {pct:.1f}% |" in doc
    assert sum(r > 50 for r in repeat_share) == 7
    assert [round(fn(repeat_share),1) for fn in (min,max)] == [27.1,75.0]
    overlap = read("supplement/data/S1_message_overlap.csv")
    assert len(overlap) == 8
    assert max((float(r[k]), r["A"], k) for r in overlap for k in data if r["A"] != k) == (.353, "v2d0423", "v2d0503")
    # S33 includes the broader diagnostic ratios separately for comparison.
    shares=[]
    for key,z in data.items():
        n=int(z['repeat_seq_B'])+int(z['other_sequence_B'])
        m=int(z['repeats_B'])+int(z['other_B'])
        assert m==int(z['wide_request_B'])-int(z['wide_message_B'])
        shares.append(round(100*n/m,1))
        line=f'| {key} | {n:,} | {m:,} | {100*n/m:.1f}% |'
        assert line in doc
    assert (len(shares),min(shares),max(shares))==(8,78.9,91.4)
    for key,z in data.items():
        n=int(z['repeat_seq_B'])+int(z['other_sequence_B'])
        m=int(z['repeats_B'])+int(z['other_B'])
        net=int(z['net_B'])
        scope=int(z['frame_B'])+int(z['window_B'])
        assert f'| {key} | {100*n/m:.1f}% | {100*n/net:.1f}% | {100*scope/net:.1f}% |' in doc
    idx=json.loads((root/'results/pvldb8_wide/grid_3.json').read_text())['layout']['req_idx']
    assert [idx['joined'][k]-idx['reset'][k] for k in ('sequence_section_B','literal_section_B','frame_header_B','block_header_B','zstd_B')]==[645,387,-28,-9,995]
    v,=[x for x in read('supplement/data/S1_matched_paired_bytes.csv') if x['sample']=='v2all']
    default,req,msg=[int(v[k]) for k in ('default_requests_B','B128_requests_B','B128_messages_B')]
    assert (default-req,req-msg)==(1213058542,46417851)
    default_messages = int(v["default_messages_B"])
    assert default - default_messages == 1182498954
    assert round(100 * (default - default_messages) / (default - msg), 2) == 93.89
    rates={(r['layout'],r['klass'],r['clients']):float(r['cps_mean']) for r in read('results/pvldb9_filter/throughput.csv')}
    ratios=[v/rates['fact_msg',k,c] for (layout,k,c),v in rates.items() if layout=='equal_msg']
    assert (len(ratios),round(min(ratios),2),round(max(ratios),2))==(9,.70,.98)
    for r in read('results/pvldb31_size/summary.csv'):
        fmt=lambda k:format(float(r[k]),'.2f')
        assert f"{fmt('typ_get_ms')} → {fmt('msg_get_ms')} | {fmt('typ_search_ms')} → {fmt('msg_search_ms')}" in doc
        if r['crossing_pct']:
            assert f"{fmt('crossing_pct')}%" in doc
    b=read('supplement/data/S15_summary.csv')
    matches={r['cell']:r for r in b}
    for size,mac,pod in [('16',0.19,0.29),('128',0.32,0.56)]:
        req,msg=(matches[k+size] for k in ('req','msg'))
        def crossing(r1,r2,m1,m2):
            return round(100*(m1-r1)/(m1-r1+r2-m2),2)
        assert crossing(*(float(x[k]) for x in (req,msg) for k in ('q1_mean_ms','q2_mean_ms')))==mac
        # S5 publishes arithmetic means to 0.01 ms. Quantiles cannot replace them.
        means=[line.split('|')[4:6] for line in doc.splitlines()
               if line.startswith((f'| B{size} | JSON request |',f'| B{size} | Normalized messages |'))]
        assert len(means)==2
        assert crossing(*(float(v.replace(',','')) for pair in means for v in pair))==pod
    for row in read('results/pvldb5_displays/choices.csv'):
        r=matches[row['layout']+row['setting'].removeprefix('B')]
        m=matches['msg'+row['setting'].removeprefix('B')]
        saving=(1-int(m['bytes'])/int(r['bytes']))*100
        extra=float(m['q1_mean_ms'])-float(r['q1_mean_ms'])
        saved=float(r['q2_mean_ms'])-float(m['q2_mean_ms'])
        assert math.isclose(saving,float(row['saved_pct'])) and saved>0
        if extra>0:assert math.isclose(100*extra/(extra+saved),float(row['serial_pct']))
        else:assert row['serial_pct'] in ('','--','none','dominates')
    assert len(read('results/pvldb5_displays/mix.csv'))==21
    assert len(read('results/pvldb6_append/summary.csv'))==16
    stages=read('results/pvldb6_sequence/SUMMARY.csv')
    assert sum(int(r['sequences']) for r in stages if r['stage']=='B128')==12520643
    assert sum(int(r['frames']) for r in stages if r['stage']=='B128')==84
    from urllib.parse import urlsplit, unquote
    links=0
    for doc in root.rglob('*.md'):
        if doc.relative_to(root).parts[0] in ('.git','work','build'):continue
        for ref in re.findall(r'\]\(([^) ]+)',doc.read_text()):
            url=urlsplit(ref)
            if url.scheme or url.netloc:continue
            p=(doc.parent/unquote(url.path)).resolve() if url.path else doc
            assert p.is_relative_to(root.resolve()) and p.exists(),(doc,ref)
            if url.fragment and p.suffix=='.md':
                headings=re.findall(r'^#+ (.+)$',p.read_text(),re.MULTILINE)
                anchors={re.sub(r'[^\w -]','',t.lower()).replace(' ','-') for t in headings}
                assert unquote(url.fragment) in anchors,(doc,ref)
            links+=1
    print('Local Markdown targets checked:',links)
    for line in (root/'MANIFEST.sha256').read_text().splitlines():
        digest,rel=line.split('  ',1)
        assert not (root/rel).is_symlink()
        assert hashlib.sha256((root/rel).read_bytes()).hexdigest()==digest,rel
    print('Verified the four scale comparisons, burst and storage coverage, sequence totals, document links and manifest hashes.')
check_rows()
