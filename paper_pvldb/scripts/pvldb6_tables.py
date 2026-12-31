"""Regenerate the B16 scale comparison and the matched three-layout storage panel."""
from pathlib import Path
import argparse, csv, math, hashlib, json
PAPER=Path(__file__).resolve().parents[1]
ROOT=PAPER.parent
parser=argparse.ArgumentParser()
parser.add_argument('--check',action='store_true')
parser.add_argument('--scale-only',action='store_true')
args=parser.parse_args()
if not __debug__: raise RuntimeError('Checks require enabled assertions')
def rows(f):
    with (ROOT/f).open() as fh:return list(csv.DictReader(fh))
def put(lang,stem,lines):
    dest=PAPER/lang/'tables'/('v6_'+stem+'.tex')
    data=('% Generated from measured aggregates by scripts/pvldb6_tables.py.\n'+''.join(' & '.join(line)+r' \\'+'\n' for line in lines)).encode()
    if args.check:
        assert dest.read_bytes()==data, dest
    else:
        dest.parent.mkdir(parents=True,exist_ok=True)
        dest.write_bytes(data)
    print(dest.relative_to(PAPER),hashlib.sha256(data).hexdigest()[:12])
scale=rows('results/pvldb6_scale/report/serial.csv')
for lang in ['','ko']:
    display=[]
    for t,en,ko in [('all','Client','클라이언트'),('rare','Rare (3)','저빈도(3)'),('medium','Medium (1)','중빈도(1)'),('common','Common (1)','고빈도(1)')]:
        line=['Q1' if t=='all' else 'Q2',ko if lang else en,'--','--']
        for l in ('typ','msg'):
            for state in ['warm','cold']:
                r,=[r for r in scale if (r['layout'],r['cache'],r['target'])==(l,state,t)]
                assert int(r['n'])=={'all':90,'rare':9}.get(t,3) and float(r['mean_ms'])>0
                line.append(format(float(r['mean_ms']),'.2f'))
        display.append(line)
    put(lang,'scale',display)
if not args.scale_only:
    cells=rows('results/pvldb6_append/summary.csv')
    assert len(cells)==16
    labels=['Feb~24','Jan~28','May~3','Apr~23','Jan~25','Apr~12','Apr~21','OH']
    tags=['v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21']
    for lang in ['','ko']:
        display=[]
        for tag,label in zip(tags,labels):
            line=[(f'{int(tag[3:5])}월~{int(tag[5:])}일' if lang and tag!='ohs21' else label)]
            for b in ('B16','B128'):
                r,=[q for q in cells if q['tag']==tag and q['setting']==b]
                for l in ('json','message','append'):
                    x=int(r[l+'_B'])
                    assert x>0
                    line.append(format(x/1e6,'.3f'))
            display.append(line)
        put(lang,'append',display)
