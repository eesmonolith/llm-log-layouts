"""Combine S1/S10 with the controlled S23 replacement. Pass --check for a read-only run."""
import argparse
import csv
import statistics
from pathlib import Path

root = Path(__file__).resolve().parents[2]
data = root if (root/'supplement/data').is_dir() else root/'processed/manuscript_updates/pvldb8_revision/release'
tables = root/'paper_pvldb/tables'
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--check', action='store_true')
args = p.parse_args()

def read(path):
    with path.open(encoding='utf8') as f:
        return list(csv.DictReader(f))

def save(name, rows):
    text = '\n'.join(rows)+'\n'
    for folder in (tables, tables.parent/'ko/tables'):
        if folder.exists():
            path = folder/('v8_'+name+'.tex')
            if args.check:
                assert path.read_text()==text, path
            else:
                path.write_text(text)

def span(v):
    return f'{min(v):.1f}--{max(v):.1f}'

def row(name, numbers):
    return ' & '.join([name]+numbers)+r' \\'

s1 = read(data/'supplement/data/S1_matched_paired_bytes.csv')
s10 = read(data/'supplement/data/S10_SYMMETRIC.csv')
wide = root/'results/pvldb8_wide'
runs = {(r['setting'],r['order']):r for r in read(wide/'builds.csv')
        if r['index']=='Compact' and r['layout']=='pair'}
def sizes(key, order='sess'):
    r = runs[key, order]
    assert int(r['reps'])>=3
    return int(r['request_B']), int(r['message_B'])

jan = 'v2r0125'
attrib = {(r['sample'], int(r['level'])):r for r in s10+read(wide/'SYMMETRIC.csv')}
maps = {r['sample']:int(r['map_B']) for r in read(root/'results/pvldb7_map/summary.csv')}
cost = read(root/'results/pvldb6_sequence/DECOMPOSITION.csv')
names = dict(zip('v2d0224 v2d0128 v2d0503 v2d0423 v2r0125 v2r0412 v2r0421 ohs21'.split(),
                 'Feb~24 Jan~28 May~3 Apr~23 Jan~25 Apr~12 Apr~21 OH'.split()))
storage, terms, pct, decline, after, controls = [], [], [], [], [], []
reversals = 0
for line in s1:
    key = line['sample']
    if key=='v2all':
        continue
    name = names[key]
    rd,md,rt,mt = [int(line[k+'_B']) for k in
                    ('default_requests','default_messages','B128_requests','B128_messages')]
    if key==jan:
        rd,md = sizes('Default')
        rt,mt = sizes('B128')
        ri,mi = sizes('B128','time')
        neworder = row(name,[f'\x24{ri/rt:.3f}\x24', f'\x24{mi/mt:.3f}\x24',
                             f'\x24{100*(1-mt/rt):.1f}\\to {100*(1-mi/ri):.1f}\x24'])
    if key=='ohs21':
        oh = [md, rt, mt]
    reversals += rt<md
    pct.append(100*(rt-mt)/rt)
    decline.append(100*(1-(rt-mt)/(rd-md)))
    after.append(100*(rt-mt-maps[key])/rt)
    storage.append(row(name,[f'{v/1e6:.3f}' for v in (rd,md,rt,mt)]+[f'{pct[-1]:.1f}']))
    r = attrib[key,3]
    assert int(r['request_B'])==rt and int(r['net_B'])==rt-mt
    cols = ('frame','window','repeats','other','index','net')
    assert sum(int(r[c+'_B']) for c in cols[:-1])==rt-mt
    # Last column compares two quantities from the same joined, 512 MiB test.
    assert int(r['wide_net_B']) == int(r['repeats_B']) + int(r['other_B']) - int(r['wide_request_index_B'])
    copy_share = 100 * int(r['repeat_seq_B']) / int(r['wide_net_B'])
    terms.append(row(name,[f"\x24{100*int(r[c+'_B'])/rt:.1f}\x24" for c in cols]+[f'{copy_share:.1f}']))
    for level in (3,9,19):
        t = attrib[key,level]
        assert int(t['repeat_seq_B']) > int(t['wide_request_index_B'])
    controls.append(float(attrib[key,19]['wide_net_pct']))
    assert int(attrib[key,19]['net_B'])<rt-mt
    d = next(x for x in cost if x['sample']==name.replace('~',' '))
    assert int(d['sequence_delta_B'])==int(r['repeat_seq_B'])
    assert abs(float(d['count_pct'])+float(d['mean_cost_pct'])-100)<1e-6
assert len(storage)==len(cost)==8 and reversals==6
assert sum(float(d['mean_cost_pct'])>50 for d in cost)==7
save('storage',storage)
save('attribution',terms)
save('order',[neworder if l.startswith('Jan~25 ') else l for l in (tables/'v4_order.tex').read_text().splitlines() if not l.startswith('%')])
macros = dict(Residual=span(pct),Shrink=span(decline))
macros.update(zip(('OHMD','OHRT','OHMT'),(f'{x/1e6:.2f}' for x in oh)))
save('comparison',[r'\newcommand{\cmp'+k+'}{'+v+'}' for k,v in macros.items()])
print(macros, 'median', statistics.median(pct), 'with map',span(after),'level 19',span(controls))
for col in ('mean_cost_pct','count_pct','offset_pct'):
    print(col,span([float(d[col]) for d in cost]))
