"""Format measured grid rankings and locate observed reversals without interpolation."""
from pathlib import Path
import json
import sys

from protocol import CLIENTS, ROUNDS
from summarize import BASE, ROOT, digest, read


def report(label, folder):
    raw = BASE / label
    out = raw / folder
    assert raw == raw.resolve() and out == out.resolve()
    checks = json.loads((out / 'VALIDATION.json').read_text())
    for name, sha in checks['files'].items():
        assert digest(raw / name) == sha
    serial = read(out / 'serial.csv')
    ratios = read(out / 'ratios.csv')
    layouts = read(out / 'layouts.csv')
    paired = read(out / 'paired.csv')
    legacy = read(ROOT / 'results/pvldb_factor/apr21/smalltimed/qstar.csv')
    prev, = [float(r['qstar_pct']) for r in legacy if (r['layout'], r['klass'], r['idx']) == ('typ', 'rare', '1')]
    lines = []
    def line(s=''):
        lines.append(s)

    line('# Apr 21 rare-search mixes')
    line()
    line(f"The [plan](../../PLAN.md) fixed seven search shares around the earlier {prev:.2f}% serial estimate. "
         f"This run used only the 16 KiB index on the session-sorted B16 tables. Each rare string matched six of 287 sessions. "
         f"The client checked {checks['warm']:,} warm-ups, {checks['serial']:,} serial calls and {checks['mixed']:,} calls "
         f"in {checks['bursts']} bursts ({checks['mix_counts']['Q1']:,} retrievals and {checks['mix_counts']['Q2']:,} searches). "
         f"All calls passed. The server query log was disabled to avoid recording query text and targets. "
         "EXPLAIN showed the intended filter for both layouts on all three strings.")
    line()
    line('## Serial prediction before the bursts')
    line()
    line('Entries give mean latency in ms and the search share at which the two weighted means agree.')
    line()
    line('| Round | Typed Q1 | Message Q1 | Typed Q2 | Message Q2 | Crossing |')
    line('|---|---:|---:|---:|---:|---:|')
    for r in serial:
        vals = [float(r[f'{v}_{k}_mean_ms']) for k in ('Q1','Q2') for v in ('typ','msg')]
        crossing = f"{float(r['qstar_pct']):.2f}%" if r['qstar_pct'] else 'none inside (0, 1)'
        line('| ' + r['run'] + ' | ' + ' | '.join(f'{x:.3f}' for x in vals) + ' | ' + crossing + ' |')
    line()
    line('## Paired finite bursts')
    line()
    line('Ratios divide message throughput by typed throughput within each round. Above 1 favors messages. '
         'The mean and sample SD describe three paired ratios. Agreement counts compare individual pair winners '
         'with the same-server pooled serial prediction. The p95 entries pool the 480 calls in each layout and cell and use the nearest rank.')
    line()
    line('| Clients | Search % | Ratios in round order | Mean ± SD | Message wins | Agreement | Calls/s typed, msg | p95 ms typed, msg |')
    line('|---:|---:|---|---|---:|---:|---|---|')
    for r in ratios:
        n, q = r['clients'], r['q_pct']
        metrics = [row for row in layouts if (row['clients'], row['q_pct']) == (n,q)]
        assert [x['layout'] for x in metrics] == ['typ','msg']
        vector = ', '.join(f"{float(r[f'ratio_r{i}']):.3f}" for i in ROUNDS)
        metric = lambda key: ', '.join(f"{float(x[key]):.2f}" for x in metrics)
        line(f"| {n} | {float(q):g} | {vector} | {float(r['ratio_mean']):.3f} ± {float(r['ratio_sd']):.3f} "
             f"| {r['msg_wins']}/3 | {r['agree']}/3 | {metric('cps_mean')} | {metric('p95_ms')} |")
    line()
    line('## Grid reversals and uncertainty')
    line()
    line('Each interval links adjacent tested shares where the faster layout changed. T denotes typed and M denotes message. '
         'The last column uses the mean of paired throughput ratios. An interval is descriptive and does not locate an exact crossing.')
    line()
    line('| Clients | Round 1 | Round 2 | Round 3 | By mean ratio |')
    line('|---:|---|---|---|---|')
    def transitions(vals):
        a = sorted(vals)
        abbrev = {'typ': 'T', 'msg': 'M', 'tie': '='}
        changes = [f'{abbrev[v]}→{abbrev[w]} {x:g}–{y:g}%' for (x,v),(y,w) in zip(a,a[1:]) if v != w]
        return ', '.join(changes) or ('all ' + abbrev[a[0][1]])
    for n in CLIENTS:
        spans = [transitions((float(p['q_pct']), p['winner']) for p in paired if int(p['run']) == i and int(p['clients']) == n)
                 for i in ROUNDS]
        spans.append(transitions((float(p['q_pct']),p['winner_by_mean_ratio']) for p in ratios if int(p['clients']) == n))
        line(f'| {n} | ' + ' | '.join(spans) + ' |')
    line()
    for n in CLIENTS:
        grid = [r for r in ratios if int(r['clients']) == n]
        inflight = [float(row['in_flight_mean']) for row in layouts if int(row['clients']) == n]
        unstable = ', '.join(f"{float(row['q_pct']):g}%" for row in grid if row['unanimous'] == 'unstable')
        agreements = sum(int(r['agree']) for r in grid)
        prior = sum(p['winner'] == ('msg' if float(p['q_pct']) > prev else 'typ') for p in paired if int(p['clients']) == n)
        line(f"- At {n} client{'s' if n > 1 else ''}, {agreements}/21 pairs followed the new serial prediction "
             f"and {prior}/21 followed the earlier one. The mean number of calls in flight ranged from {min(inflight):.2f} to "
             f"{max(inflight):.2f} across cells and layouts. " + (f'Winners varied across rounds at {unstable}.' if unstable else 'Each grid point had a unanimous winner.'))
    line()
    line('Each synthetic burst contained 160 calls. The 32-client bursts gave each worker five calls. '
         'Dispatch, client reconstruction, checks between requests and the final drain affect throughput. '
         'The three rounds reuse one sample, server and machine. The ranges and SD describe those repeats. '
         'These data cannot establish sustained capacity, a confidence interval or a general rule for other workloads.')
    line()
    line('See [validation](VALIDATION.json), [serial estimates](serial.csv), [burst timings](bursts.csv), '
         '[pairs](paired.csv), [ratios](ratios.csv) and [layout statistics](layouts.csv).')
    with (out / 'REPORT.md').open('x') as file:
        file.write('\n'.join(lines) + '\n')


if __name__ == '__main__':
    assert __debug__ and all(arg.isidentifier() for arg in sys.argv[1:])
    report(*sys.argv[1:])
