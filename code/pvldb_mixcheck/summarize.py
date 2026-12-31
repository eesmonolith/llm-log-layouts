"""Regenerate paired, per-layout and per-round summaries, including unstable rankings."""
import csv
import hashlib
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean, stdev
import sys

from protocol import N, ROUNDS, Q2, CLIENTS, GRID, VIEWS, serial, schedule, order, validate

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / 'results/pvldb_mixcheck/apr21'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def write(path, rows):
    with path.open('x', newline='') as f:
        w = csv.DictWriter(f, fieldnames=rows[0])
        w.writeheader()
        w.writerows(rows)


def stats(rows):
    times = sorted(float(r['ms']) for r in rows)
    at = lambda percent: times[math.ceil(percent * len(times) / 100) - 1]
    return dict(calls=len(times), mean_ms=mean(times), p50_ms=at(50), p95_ms=at(95))


def summary(name, values):
    return {name + '_' + key: val for key, val in
            [('mean', mean(values)), ('sd', stdev(values)), ('min', min(values)), ('max', max(values))]}


def rank(ratio):
    return 'msg' if ratio > 1 else 'typ' if ratio < 1 else 'tie'


def calibrate(rows):
    result = []
    for run in (*ROUNDS, 0):
        data = [r for r in rows if run == 0 or int(r['run']) == run]
        estimates = dict(run=run or 'pooled')
        for view in VIEWS:
            by_view = [r for r in data if r['layout'] == view]
            if run:
                assert [r['kind'] for r in by_view] == [k for k, _ in serial(run)]
            for kind in ['Q1', 'Q2']:
                metrics = stats([r for r in by_view if r['kind'] == kind])
                for key, value in metrics.items():
                    estimates[f'{view}_{kind}_{key}'] = value
        a = estimates['msg_Q1_mean_ms'] - estimates['typ_Q1_mean_ms']
        b = estimates['typ_Q2_mean_ms'] - estimates['msg_Q2_mean_ms']
        state = ('message_above' if a > 0 else 'typed_above') if a * b > 0 else 'no_interior_crossing'
        estimates.update(a_ms=a, b_ms=b, qstar_pct=100 * a / (a + b) if a*b > 0 else '', state=state)
        result.append(estimates)
    return result


def predict(pooled, count):
    def cost(view):
        return ((N-count) * pooled[f'{view}_Q1_mean_ms'] + count * pooled[f'{view}_Q2_mean_ms']) / N
    return cost('typ') / cost('msg')


def group(rows):
    return (int(rows['run']), int(rows['clients']), int(rows['searches']), rows['layout'])


def check_timing(rows):
    for r in rows:
        assert int(r['ok']) == 1 and r['error'] == ''
        assert float(r['ms']) == (int(r['end_ns'])-int(r['start_ns'])) / 1e6 > 0


def main(label, target):
    assert __debug__ and label.isidentifier() and target.isidentifier()
    validate()
    raw = BASE / label
    out = raw / target
    assert raw == raw.resolve() and (raw / 'FINISHED.json').is_file()
    assert not out.exists() and not (raw / 'FAILED.json').exists()
    for path, expected in json.loads((raw / 'env.json').read_text())['driver'].items():
        assert digest(ROOT / path) == expected
    mixed, calibration, warm, episodes = [read(raw / f'{p}.csv') for p in ['obs','serial','warm','episodes']]
    for rows in [mixed, calibration, warm]:
        check_timing(rows)
    assert len(warm) == 106 and len(calibration) == 354
    for v in VIEWS:
        assert Counter(r['kind'] for r in warm if r['layout'] == v) == {'Q1': 50, 'Q2': 3}
    assert len(mixed) == N * len(GRID) * len(VIEWS) * len(ROUNDS)
    assert len(episodes) == len(mixed) // N
    cp = calibrate(calibration)
    observations = defaultdict(list)
    for r in mixed:
        observations[group(r)].append(r)
    assert len(observations) == len(episodes)
    bursts, paired, pooled, layouts = [], [], [], []
    equal_grid = defaultdict(list)
    measured = iter(episodes)
    prior_end = max(int(r['end_ns']) for r in calibration)
    for run in ROUNDS:
        for pair, clients, count, views in order(run):
            expected = schedule(run, count)
            rates = {}
            for pos, view in enumerate(views, 1):
                episode = next(measured)
                key = (run, clients, count, view)
                assert group(episode) == key and int(episode['pair']) == pair and int(episode['position']) == pos
                rows = sorted(observations[key], key=lambda r: int(r['slot']))
                assert len(rows) == N
                for i, r in enumerate(rows):
                    assert (int(r['slot']), int(r['worker']), r['kind']) == (i, i % clients, expected[i][0])
                    assert int(r['pair']) == pair and int(r['position']) == pos
                    if i >= clients:
                        assert int(rows[i-clients]['end_ns']) <= int(r['start_ns'])
                start = min(int(r['start_ns']) for r in rows)
                end = max(int(r['end_ns']) for r in rows)
                assert start >= prior_end
                prior_end = end
                secs = (end - start) / 1e9
                assert float(episode['elapsed_s']) == secs and float(episode['cps']) == N / secs
                rates[view] = N / secs
                busy = sum(float(r['ms']) for r in rows) / 1000 / secs
                assert 0 < busy <= clients + 1e-9
                bursts.append(dict(run=run, pair=pair, clients=clients, q_pct=count*100/N,
                                   layout=view, position=pos, cps=rates[view], in_flight_mean=busy, **stats(rows)))
            ratio = rates['msg'] / rates['typ']
            model = predict(cp[-1], count)
            detail = dict(run=run, pair=pair, clients=clients, q_pct=count*100/N, first=views[0],
                          typ_cps=rates['typ'], msg_cps=rates['msg'], msg_over_typ=ratio,
                          winner=rank(ratio), predicted=rank(model), agreement=int(rank(model)==rank(ratio)))
            paired.append(detail)
            equal_grid[clients, count].append(detail)
    for clients, count in GRID:
        q = count*100/N
        pairs = equal_grid[clients, count]
        assert len(pairs) == 3 and len({p['first'] for p in pairs}) == 2
        ratios = [p['msg_over_typ'] for p in pairs]
        winners = [p['winner'] for p in pairs]
        model = predict(cp[-1], count)
        pooled.append(dict(clients=clients, q_pct=q, predicted_msg_over_typ=model, predicted=rank(model),
                           **{f'ratio_r{i}': val for i, val in enumerate(ratios, 1)},
                           **summary('ratio', ratios), winner_by_mean_ratio=rank(mean(ratios)),
                           unanimous=winners[0] if len(set(winners)) == 1 else 'unstable',
                           msg_wins=winners.count('msg'), typ_wins=winners.count('typ'),
                           ties=winners.count('tie'), agree=sum(p['agreement'] for p in pairs)))
        for view in VIEWS:
            cells = [b for b in bursts if (b['clients'], b['q_pct'], b['layout']) == (clients, q, view)]
            all_rows = [r for run in ROUNDS for r in observations[(run, clients, count, view)]]
            times = stats(all_rows)
            for kind in ['Q1', 'Q2']:
                rows = [r for r in all_rows if r['kind'] == kind]
                for field, val in (stats(rows) if rows else dict(calls=0, mean_ms='', p50_ms='', p95_ms='')).items():
                    times[kind + '_' + field] = val
            layouts.append(dict(clients=clients, q_pct=q, layout=view,
                                **summary('cps', [b['cps'] for b in cells]),
                                **summary('in_flight', [b['in_flight_mean'] for b in cells]), **times))
    out.mkdir()
    for name, values in [('serial', cp), ('bursts', bursts), ('paired', paired), ('ratios', pooled), ('layouts', layouts)]:
        write(out / f'{name}.csv', values)
    checks = dict(warm=len(warm), serial=len(calibration), mixed=len(mixed), pairs=len(paired),
                  bursts=len(bursts), grid=len(pooled), failed_calls=0, mix_counts=Counter(r['kind'] for r in mixed),
                  pooled_qstar_pct=cp[-1]['qstar_pct'], summary_sha256=digest(Path(__file__)),
                  files={str(f.relative_to(raw)): digest(f) for f in [*raw.glob('*.csv'), *raw.glob('*.json'), *out.glob('*.csv')]})
    (out / 'VALIDATION.json').write_text(json.dumps(checks, sort_keys=True, indent=2) + '\n')
    print('Verified', len(paired), 'pairs. Serial estimate (%)', cp[-1]['qstar_pct'])


if __name__ == '__main__':
    main(*sys.argv[1:])
