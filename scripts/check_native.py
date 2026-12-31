"""Recreate the archived Compact-part attribution and compare both sets of labels."""
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
base = root / 'results/pvldb_mechanism/20261227/native_eight'
with tempfile.TemporaryDirectory() as tmp:
    out = Path(tmp)
    subprocess.run([sys.executable, '-IB', root / 'code/pvldb_mechanism/attribute_native.py',
                    '--root', base / 'matched', '--out', out,
                    '--tex', out / 'en.tex', '--tex', out / 'ko.tex'],
                   check=True, cwd=root, stdout=subprocess.DEVNULL)
    for name in ('ATTRIBUTION.csv', 'TABLE_CHECKS.csv', 'PHYSICAL.csv',
                 'ORDER_SENSITIVITY.csv', 'SUMMARY.json'):
        assert (out / name).read_bytes() == (base / name).read_bytes(), name
    for label, folder in [('en', ''), ('ko', 'ko')]:
        table = root / 'paper_pvldb' / folder / 'tables/attribution_rows.tex'
        assert table.read_bytes() == (out / (label + '.tex')).read_bytes(), label
print('Verified historical attribution, physical totals and bilingual table rows.')
