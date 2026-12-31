"""Aggregate-only completion checks; partial attempts are not summed as finals."""
import argparse
import csv
import json
from pathlib import Path


def read(path):
    with path.open() as fh:
        return list(csv.DictReader(fh))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--out', required=True, type=Path)
    ap.add_argument('--e7-only', action='store_true')
    a = ap.parse_args()
    cells = [r for r in read(a.out/'e7_resume/e7_cells_slot7.csv') if r['state'] == 'final']
    key = lambda r:(r['tag'],int(float(r['seed'])),int(float(r['target_Na'])),r['key'])
    expected = {(tag,seed,na,k) for tag in ('full3g_r4','full10g_v2')
                for seed in (1,2,3) for na in (100,400) for k in ('sess','time')}
    assert len(cells) == 24 and {key(r) for r in cells} == expected, 'incomplete/duplicate E7 FINAL cells'
    pairs = {}
    for r in cells:
        assert r['view'] == 'req' and r['cfg_name'] == 'W27'
        assert abs(float(r['mean_active'])/float(r['target_Na'])-1) <= 0.02
        assert int(r['failed_all']) == 0, 'completed cell contains failed merge events; audit before claiming clean'
        pairs.setdefault(key(r)[:3],{})[r['key']] = r
    for pair in pairs.values():
        for field in ('permutation_sha256','input_fingerprint','run_fingerprint'):
            assert pair['sess'][field] == pair['time'][field], 'paired provenance differs'
    result = dict(e7_final_cells=24,e7_complete_pairs=len(pairs),e7_failed_merge_events=0,
                  raw_nonfinal_rows=len(read(a.out/'e7_resume/e7_cells_slot7.csv'))-24,
                  partial_attempt_policy='nonfinal rows preserved, not summed into completed FINAL results')
    if not a.e7_only:
        from codec_timestamp_summary import codec_summary,timestamp_summary
        result['codec'] = codec_summary(a.out/'codec')
        result['timestamp'] = timestamp_summary(a.out/'timestamp')
        relative = read(a.out/'model_check/model_e7_relative.csv')
        assert len(relative)==18, 'missing fixed-model comparisons'
        result['model_relative_rows']=len(relative)
        for tag in ('full3g_r4','full10g_v2'):
            rows = read(a.out/f'reach/reach_decomposition_{tag}.csv')
            assert len(rows)==14, 'missing reach decomposition rows'
            assert all(r['frozen_reference_check']=='matched_input_order_and_finite_prediction' for r in rows)
            result.setdefault('reach_rows',{})[tag]=len(rows)
    print(json.dumps(result,indent=2))
    if not a.e7_only:
        (a.out/'VALIDATED.json').write_text(json.dumps(result,indent=2)+'\n')


if __name__=='__main__':
    main()
