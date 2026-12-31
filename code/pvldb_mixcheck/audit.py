"""Cross-check all reported ratios against paired burst durations and summarize host state."""
import json
import math
import statistics
import sys
from pathlib import Path
from summarize import BASE, read, digest

def audit(label, folder):
    raw = BASE / label
    out = raw / folder
    episodes = read(raw / 'episodes.csv')
    scores = read(out / 'ratios.csv')
    checks = json.loads((out / 'VALIDATION.json').read_text())
    assert len(episodes) == 126 and len(scores) == 21
    for path, expected in checks['files'].items():
        assert digest(raw / path) == expected
    for row in scores:
        n, q = int(row['clients']), float(row['q_pct'])
        totals = []
        for run in [1, 2, 3]:
            pair = {r['layout']: float(r['elapsed_s']) for r in episodes
                    if int(r['run']) == run and int(r['clients']) == n and int(r['searches']) == q*1.6}
            assert len(pair) == 2
            rel = pair['typ'] / pair['msg']
            assert math.isclose(rel, float(row[f'ratio_r{run}']))
            totals.append(rel)
        assert math.isclose(statistics.mean(totals), float(row['ratio_mean']))
        assert math.isclose(statistics.stdev(totals), float(row['ratio_sd']))
    result = dict(pairs_verified=len(episodes)//2, grid_verified=len(scores),
                  source_sha256=digest(Path(__file__)), report_sha256=digest(out / 'REPORT.md'),
                  note='Post-burst host snapshots. Swap occupancy gives no per-burst swap I/O or cause.')
    for k in ['swap_B', 'free_B', 'load', 'elapsed_s']:
        values = [float(r[k]) for r in episodes]
        result[k] = dict(start=values[0], min=min(values), max=max(values), end=values[-1])
    with (out / 'AUDIT.json').open('x') as f:
        json.dump(result, f, indent=2)
        f.write('\n')

if __name__ == '__main__':
    assert __debug__ and all(arg.isidentifier() for arg in sys.argv[1:])
    audit(*sys.argv[1:])
