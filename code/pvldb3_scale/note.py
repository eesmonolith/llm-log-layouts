"""Build the concise measurement report and verify source identities."""
from report import *
def note():
    rep=read(R/'replication/VALIDATION.json')
    base=read(R/'report/VALIDATION.json')
    for v in [base,rep]:
        assert all(h(R/f)==d for f,d in v['files'].items())
    assert all(h(Path(__file__).parent/f)==d for f,d in rep['scripts'].items())
    assert base['script']==h(Path(__file__).with_name('report.py'))
    assert read(R/'probecheck.json')['verified']==30
    order=['req16','typ16','msg16','req128','typ128','msg128']
    summary={r['cell']:r for r in rows(R/'report/summary.csv')}
    diag={r['cell']:r for r in rows(R/'report/diagnostics.csv')}
    assert list(sorted(order))==sorted(summary)==sorted(diag)
    names={'req':'JSON request','typ':'Typed request','msg':'Message and index'}
    text=['# Exgentic 21 days on one Mac',
        '',
        'Nine verified shards yielded 206,915 canonical requests in 9,078 sessions and 29,996,366,328 body bytes. All 30 retrieval targets also matched a second source read before ordinal assignment. Three literal strings from the April 21 common group matched 8,194, 6,255 and 6,058 sessions respectively. They cover different fractions here than in the April 21 sample.',
        '',
        'One ClickHouse 26.10.2.103 process per comparison ran under a 13 GiB cap with one background worker. We streamed the same sessions in session order. All tables had one active part apiece after final compaction. The message totals include the request index. Each cell has 30 retrievals and three searches per pass, with one verifying warm-up pass per operation and three timed repetitions. All 540 timed retrievals and 54 timed searches passed byte or distinct-session-set checks. Client-side assembly is timed. Searches used six threads, a 256-row processing target and no skip index.',
        '',
        '| Compression | Representation | Stored MB | Retrieval mean ± SD, ms | Search mean ± SD, ms | Retrieval decompressed MB |',
        '| --- | --- | ---: | ---: | ---: | ---: |']
    for cell in order:
        row=summary[cell]
        text.append(f"| B{row['B']} | {names[row['layout']]} | {float(row['MB']):.3f} | {float(row['q1_mean_ms']):.2f} ± {float(row['q1_sd_ms']):.2f} | {float(row['q2_mean_ms']):.2f} ± {float(row['q2_sd_ms']):.2f} | {float(diag[cell]['CompressedReadBufferBytes'])/1e6:.2f} |")
    text+=['',
        'The sample SD describes pooled calls. Decompressed MB is the mean CompressedReadBufferBytes counter per retrieval, summed over both SQL statements for messages. It measures the output bytes of compressed reads and cannot establish how much latency is caused by decompression. These sequential warm-cache calls cover the selected probes and literals. The order of representations was reversed between compression settings.',
        '',
        '## Separate B128 retrieval replication',
        '',
        'After seeing the initial retrieval ordering, we rebuilt the two relevant layouts using fresh processes in reverse order. We reused the same 30 targets. The additional 180 timed retrievals and 60 warm-ups passed. The primary means above exclude the replication.',
        '',
        '| Build | Representation | Stored MB | Mean ms | p50 ms | p95 ms | Decompressed MB |',
        '| --- | --- | ---: | ---: | ---: | ---: | ---: |']
    for r in sorted(rep['summary'],key=lambda r:r['label']):
        text.append(f"| {r['build']} | {names[r['cell'][:3]]} | {r['bytes']/1e6:.3f} | {r['mean_ms']:.2f} | {r['p50_ms']:.2f} | {r['p95_ms']:.2f} | {r['CompressedReadBufferBytes']/1e6:.2f} |")
    a=rep['message_lower_mean_by_probe']
    text.extend(['',f"Messages were faster by mean retrieval time on {a['first']}/30 targets in the initial build and {a['repeat']}/30 in the second build. These are paired observations on repeated targets from one log, with two build orders.",'',
      'See report/summary.csv, report/diagnostics.csv, report/by_probe.csv, report/ratios.csv and replication/summary.csv for the underlying statistics. The deployment and interrupted attempts are described in code/pvldb3_scale/README.md at the project root.'])
    with (R/'REPORT.md').open('x') as f:f.write('\n'.join(text)+'\n')
    print('\n'.join(t for t in text if t.startswith('| ')))
if __name__=='__main__':note()
