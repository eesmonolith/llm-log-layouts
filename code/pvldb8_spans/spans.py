"""Verify stored S21 span counts or regenerate them from eight public stages."""
import argparse
import csv
import importlib.util
import json
import platform
from bisect import bisect_left
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SAVED = ROOT / 'results/pvldb8_spans'
PROFILE = ROOT / 'code/pvldb7_edits/profile.py'
spec = importlib.util.spec_from_file_location('aligned_profile', PROFILE)
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
LIMITS = [1, 32, 256, 1024, 4096]
BINS = ['B1', 'B2_32', 'B33_256', 'B257_1024', 'B1025_4096', 'B4097_plus']


def observed(work, tag, reference):
    # Work with an isolated import to keep the existing S21 alignment and
    # stage-hash checks unchanged. Only the width, never the content, is tallied.
    original = base.span
    bins = Counter()

    def count(a, b):
        width = original(a, b)
        assert width > 0
        bins[BINS[bisect_left(LIMITS, width)]] += 1
        return width

    base.span = count
    try:
        reconstructed = base.checked(tag, base.profile(work, tag))
    finally:
        base.span = original
    assert {k: str(v) for k, v in reconstructed.items()} == reference
    return dict(sample=tag, comparable=reconstructed['comparable'],
                changed=reconstructed['changed'], **{k: bins[k] for k in BINS})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, help='S20 staging root with processed/eab')
    parser.add_argument('--out', type=Path, default=SAVED)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError('Assertions must be enabled')
    base.selftest()
    assert [bisect_left(LIMITS, d) for d in
            (1, 2, 32, 33, 256, 257, 1024, 1025, 4096, 4097)] == [0,1,1,2,2,3,3,4,4,5]
    source = base.SAVED / 'profile.csv'
    with source.open(newline='') as f:
        references = list(csv.DictReader(f))
    assert [r['sample'] for r in references] == base.TAGS
    inputs = dict(profile_sha256=base.proof(source.read_bytes()),
                  alignment_code_sha256=base.proof(PROFILE.read_bytes()),
                  span_code_sha256=base.proof(Path(__file__).read_bytes()))
    target = args.out / 'spans.csv'
    receipt = args.out / 'env.json'
    if args.work:
        import pyarrow
        if target.exists() or receipt.exists():
            parser.error('Choose a fresh output directory')
        rows = [observed(args.work, r['sample'], r) for r in references]
        data = base.show(rows)
        info = dict(**inputs, aggregate_sha256=base.proof(data),
                    python=platform.python_version(), pyarrow=pyarrow.__version__,
                    machine=platform.machine(), system=platform.system(),
                    release=platform.release(), deterministic=True, passes=1)
        args.out.mkdir(parents=True, exist_ok=True)
        with target.open('xb') as f:
            f.write(data)
        with receipt.open('x') as f:
            json.dump(info, f, indent=2, sort_keys=True)
            f.write('\n')
    info = json.loads(receipt.read_text())
    assert all(info[k] == v for k, v in inputs.items())
    assert info['aggregate_sha256'] == base.proof(target.read_bytes())
    with target.open(newline='') as f:
        rows = list(csv.DictReader(f))
    totals = Counter()
    for row, ref in zip(rows, references, strict=True):
        assert row['sample'] == ref['sample']
        vals = {k: int(row[k]) for k in BINS}
        assert all(n >= 0 for n in vals.values())
        assert int(row['comparable']) == int(ref['comparable'])
        assert sum(vals.values()) == int(row['changed']) == int(ref['changed'])
        assert vals['B1'] == int(ref['span_1B'])
        assert vals['B1'] + vals['B2_32'] == int(ref['span_le32B'])
        totals.update(vals)
    n, m = sum(totals.values()), sum(int(r['comparable']) for r in rows)
    assert (n, m) == (27819, 3016264)
    print(f'{n} of {m} aligned positions changed ({100*n/m:.4f}%).')
    for k in BINS:
        print(f'{k}: {totals[k]} ({totals[k]*100/n:.2f}% of changes)')
    for upper in (32, 256, 1024, 4096):
        above = sum(totals[k] for k in BINS[LIMITS.index(upper)+1:])
        print(f'>{upper} bytes: {above} ({above*100/n:.2f}% of changes)')


if __name__ == '__main__':
    main()
