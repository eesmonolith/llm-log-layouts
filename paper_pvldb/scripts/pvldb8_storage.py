"""Build storage and order rows from S1, S2b, S10, S23 and the pooled E1b run. Pass --check for a read-only run."""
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

def combined_row():
    # Table 4's last row is a pooled run, excluded from the eight-sample ranges.
    # Default paused merges during ingestion. B128 allowed live merging.
    default = {r['view']:int(r['bytes_real_order'])
               for r in read(data/'results/eab/linux/v2_all/inflation.csv')
               if r['layout']=='CH session key, final'}
    runs = [r for r in read(data/'results/eab/rev10/e1b/e1_summary_slot0.csv')
            if (r['tag'], r['cfg'], r['order']) == ('v2all', 'tuned', 'real')]
    cells = {(r['key'],r['view']):r for r in runs}
    assert len(runs)==len(cells)==4
    for r in runs:
        assert int(r['requests'])==206915 and float(r['mibps'])==20
        assert int(r['fin_failed_merges'])==0 and int(r['settle_timeout'])==0
        assert int(r['final_parts']) == {'req':1, 'msg':2}[r['view']]
    # The insertion-order message build had failed background merges before FINAL.
    assert int(cells['time','msg']['live_failed_merges'])==20
    rt,mt,ri,mi = [int(cells[k,v]['final_bytes'])
                   for k in ('sess','time') for v in ('req','msg')]
    rd,md = default['req'],default['msg']
    pooled, = [r for r in s1 if r['sample']=='v2all']
    fields = ('default_requests_B','default_messages_B','B128_requests_B','B128_messages_B')
    assert [rd,md,rt,mt]==[int(pooled[k]) for k in fields]
    assert (ri,mi)==(234328311,135504205)
    assert [round(100*(rd-x)/(rd-mt),1) for x in (rt,md)] == [96.3,93.9]
    savings = [f'{100*(x-y)/x:.1f}' for x,y in ((rt,mt),(ri,mi))]
    assert savings==['25.7','42.2']
    mb = [f'{x/1e6:,.2f}'.replace(',', '{,}') for x in (rd,md,rt,mt)]
    return row(r'30\,GB', mb+savings)

order = {r['sample']:r for r in read(data/'supplement/data/S2b_ORDER.csv')}
storage_order = []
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
    else:
        values = order[key]
        assert (rt,mt)==(int(values['request_session_B']),int(values['message_session_B']))
        ri,mi = int(values['request_insertion_B']),int(values['message_insertion_B'])
    if key=='ohs21':
        oh = [md, rt, mt]
    reversals += rt<md
    pct.append(100*(rt-mt)/rt)
    decline.append(100*(1-(rt-mt)/(rd-md)))
    after.append(100*(rt-mt-maps[key])/rt)
    columns = [f'{v/1e6:.3f}' for v in (rd,md,rt,mt)]+[f'{pct[-1]:.1f}']
    storage.append(row(name,columns))
    storage_order.append(row(name,columns+[f'{100*(ri-mi)/ri:.1f}']))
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
save('storage_order',storage_order+[combined_row()])
save('storage',storage)
save('attribution',terms)
save('order',[neworder if l.startswith('Jan~25 ') else l for l in (tables/'v4_order.tex').read_text().splitlines() if not l.startswith('%')])
macros = dict(Residual=span(pct),Shrink=span(decline))
macros.update(zip(('OHMD','OHRT','OHMT'),(f'{x/1e6:.2f}' for x in oh)))
save('comparison',[r'\newcommand{\cmp'+k+'}{'+v+'}' for k,v in macros.items()])
print(macros, 'median', statistics.median(pct), 'with map',span(after),'level 19',span(controls))
for col in ('mean_cost_pct','count_pct','offset_pct'):
    print(col,span([float(d[col]) for d in cost]))
