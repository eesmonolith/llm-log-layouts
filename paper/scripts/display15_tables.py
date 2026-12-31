#!/usr/bin/env python3
"""Render compact manuscript tables from existing measured cells only.

No database, benchmark, input download, or publication is performed. Historical
d9/d13 outputs remain intact. All ratios are calculated before display rounding.
"""
from __future__ import annotations

import argparse
import csv
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ['v2d0224', 'v2d0128', 'v2d0503', 'v2d0423',
           'v2r0125', 'v2r0412', 'v2r0421', 'ohs21']
LABELS = dict(zip(SAMPLES, ['Feb 24', 'Jan 28', 'May 3', 'Apr 23',
                          r'Jan 25$^{r}$', r'Apr 12$^{r}$', r'Apr 21$^{r}$', 'OH run 1']))
AUDIT_TAGS = ['v2d0224', 'ohs21', 'v2d0423', 'v2r0421']
AUDIT_GROUPS = [
    ('OTel / HyperDX; LiteLLM', 'time-leading', ['otel_traces', 'otel_logs', 'litellm']),
    ('Helicone', 'tenant, user, time', ['helicone']),
    ('Langfuse obs.', 'tenant, day, random', ['lf_obs']),
    ('Langfuse events', 'tenant, min., trace hash', ['lf_events']),
    ('Opik / Laminar spans', 'tenant, trace', ['opik_spans', 'laminar_spans']),
]
SETTINGS = [('default', 'Default'), ('B16_W24', 'B16'), ('tableB128_W27', 'B128')]
PRACTICAL = 'results/eab/rev11/20261105_845d8da0/practical/'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Sources:
    def __init__(self, root):
        self.root = root
        self.hashes = {}
        self.rows = {}

    def read(self, name):
        if name not in self.rows:
            path = self.root / name
            self.hashes[name] = sha(path)
            with path.open(newline='') as stream:
                self.rows[name] = [(line, row) for line, row in enumerate(csv.DictReader(stream), 2)]
        return self.rows[name]

    def one(self, name, **selector):
        matches = [(line, row) for line, row in self.read(name)
                   if all(row.get(key) == str(value) for key, value in selector.items())]
        require(len(matches) == 1, f'Expected one source row: {name} {selector}; got {len(matches)}')
        line, row = matches[0]
        return row, {'file': name, 'line': line, 'sha256': self.hashes[name], 'selector': selector}


def formatted(value):
    return f'{value:.2f}'


def ranged(values):
    low, high = min(values), max(values)
    return formatted(low) if formatted(low) == formatted(high) else f'{low:.2f}--{high:.2f}'


def derive_audit(src):
    raw = {}
    for slot in range(3):
        name = f'results/eab/rev10/e4/e4_cells_slot{slot}.csv'
        for line, row in src.read(name):
            if row['state'] != 'final':
                continue
            selector = (row['tag'], row['deployed_key'], row['scope'])
            require(selector not in raw, f'Duplicate audit cell: {selector}')
            raw[selector] = (row, {'file': name, 'line': line, 'sha256': src.hashes[name],
                                 'selector': {'tag': selector[0], 'deployed_key': selector[1],
                                              'scope': selector[2], 'state': 'final'}})
    require(len(raw) == 64, 'Expected 8 keys x4 samples x2 scopes in final audit cells')
    rows, ledger = [], []
    for label, pattern, keys in AUDIT_GROUPS:
        values = [[], [], [], []]
        cells = []
        for key in keys:
            for tag in AUDIT_TAGS:
                default, dsource = raw[(tag, key, 'default')]
                tuned, tsource = raw[(tag, key, 'tuned')]
                ref, rsource = raw[(tag, 'laminar_spans', 'tuned')]
                d, t, r = [Decimal(item['bytes']) for item in [default, tuned, ref]]
                require(min(d, t, r) > 0, 'Nonpositive audit bytes')
                nums = [d / Decimal(10**6), t / Decimal(10**6), d / t, t / r]
                for column, value in zip(values, nums):
                    column.append(value)
                cells.append({'key': key, 'tag': tag, 'default_bytes': int(d),
                              'tuned_bytes': int(t), 'reference_bytes': int(r),
                              'unrounded_values': [str(value) for value in nums],
                              'sources': [dsource, tsource, rsource]})
        displays = [ranged(column) for column in values]
        rows.append(' & '.join([label, pattern, *displays]) + r' \\  % pooled source keys: ' + ','.join(keys))
        ledger.append({'label': label, 'key_pattern_summary': pattern, 'source_keys': keys,
                       'number_of_key_sample_pairs': len(cells), 'cells': cells,
                       'formatted_ranges': displays,
                       'aggregation': 'Per-column min/max across every sample and key in this group, not averages.',
                       'formulas': ['default_bytes/1000000', 'tuned_bytes/1000000',
                                    'default_bytes/tuned_bytes', 'tuned_bytes/same_log_laminar_spans_tuned_bytes']})
    require(sum(len(item['source_keys']) for item in ledger) == 8, 'Audit grouping lost a mapped key')
    return rows, ledger


def derive_practical(src):
    rows, ledger = [], []
    for tag in ['ohs21', 'v2r0421']:
        for scope, label in SETTINGS:
            tables, queries, sources = {}, {}, []
            for view in ['req', 'msg']:
                done, done_source = src.one(PRACTICAL + 'completed.csv', tag=tag, view=view, scope=scope)
                require(done['verified'] == '1' and done['query_rows'] == '8'
                        and done['concurrent_episodes'] == '6', 'Practical cell incomplete')
                table, table_source = src.one(PRACTICAL + 'tables.csv', tag=tag, view=view, scope=scope)
                tables[view] = Decimal(table['bytes'])
                sources.extend([done_source, table_source])
                for query in ['q1', 'q2_common']:
                    row, source = src.one(PRACTICAL + 'queries.csv', tag=tag, view=view,
                                          scope=scope, query=query, mode='warm')
                    require(row['verified'] == '1' and row['n'] == ('250' if query == 'q1' else '5'), 'Practical warm query unverified')
                    queries[(view, query)] = Decimal(row['p50_ms'])
                    sources.append(source)
            values = [tables['req'] / tables['msg'],
                      queries[('req', 'q1')] / queries[('msg', 'q1')],
                      queries[('req', 'q2_common')] / queries[('msg', 'q2_common')]]
            displays = [formatted(value) for value in values]
            rows.append(' & '.join([LABELS[tag], label, *displays]) + r' \\  % ratios req/msg; ' + f'{tag} {scope}')
            ledger.append({'tag': tag, 'scope': scope, 'unrounded_values': [str(value) for value in values],
                           'formatted_values': displays, 'sources': sources,
                           'formulas': ['request_bytes/message_bytes', 'request_warm_Q1_p50/message_warm_Q1_p50',
                                        'request_warm_common_Q2_p50/message_warm_common_Q2_p50']})
    return rows, ledger


def derive_key_window(src):
    rows, ledger = [], []
    name = 'results/eab/rev9/i1_tuned/tuned_cells.csv'
    for tag in SAMPLES:
        values, cells = [], []
        for key, codec in [('time', 'ZSTD(3)'), ('sess', 'ZSTD(3)'),
                           ('time', 'ZSTD(3, 27)'), ('sess', 'ZSTD(3, 27)')]:
            row, source = src.one(name, tag=tag, view='req', order='real', key=key,
                                  codec=codec, state='final', block_MiB='128')
            value = Decimal(row['bytes']) / Decimal(10**6)
            values.append(value)
            cells.append({'raw_bytes': int(row['bytes']), 'unrounded_MB': str(value), 'source': source})
        displays = [formatted(value) for value in values]
        rows.append(' & '.join([LABELS[tag], *displays]) + r' \\  % request view only; ' + tag)
        ledger.append({'tag': tag, 'formatted_MB': displays, 'cells': cells,
                       'columns': ['W2_insertion', 'W2_session', 'W128_insertion', 'W128_session']})
    return rows, ledger


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--check', action='store_true', help='Compare output TeX with current paper/tables; does not modify comparison targets.')
    args = parser.parse_args()
    root, out = args.root.resolve(), args.out.resolve()
    require(root / 'results' not in [out, *out.parents], 'Never write measured results')
    out.mkdir(parents=True, exist_ok=True)
    src = Sources(root)
    functions = [('d15_audit_rows.tex', derive_audit),
                 ('d15_practical_rows.tex', derive_practical),
                 ('d15_key_window_rows.tex', derive_key_window)]
    ledgers, comparisons = {}, []
    with localcontext() as context:
        context.prec = 50
        for name, function in functions:
            rows, ledger = function(src)
            text = '% generated by paper/scripts/display15_tables.py; saved measurements only\n' + '\n'.join(rows) + '\n'
            (out / name).write_text(text)
            ledgers[name] = ledger
            if args.check:
                target = root / 'paper/tables' / name
                same = target.read_text() == text
                comparisons.append({'file': name, 'byte_identical_to_current': same})
                require(same, f'Current table differs: {name}')
    for name, fingerprint in src.hashes.items():
        require(sha(root / name) == fingerprint, f'Source changed during derivation: {name}')
    report = {'status': 'passed', 'generator_sha256': sha(Path(__file__)),
              'source_sha256': src.hashes, 'tables': ledgers,
              'comparison_targets': comparisons,
              'reference': 'same-log body-only-tuned Laminar-mapped table',
              'grouping_does_not_assert_identical_DDL_or_product_performance': True,
              'measurement_rerun': False, 'cloud': False, 'public_update': False}
    (out / 'd15_display_sources.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({'status': report['status'], 'tables': {name: len(rows) for name, rows in ledgers.items()},
                      'source_files': len(src.hashes), 'check': args.check}, indent=2))


if __name__ == '__main__':
    main()
