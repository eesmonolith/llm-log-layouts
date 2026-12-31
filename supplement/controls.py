"""Rebuild the sensitivity checks and displays using only aggregate files."""
import csv
import json
from math import isclose
from statistics import mean
from pathlib import Path

NAMES = dict(zip(('v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21','single_turn_replay'),
                 ('Feb 24','Jan 28','May 3','Apr 23','Jan 25','Apr 12','Apr 21','OH','Single turn')))


def read(base, key):
    with (base / 'data' / (key + '.csv')).open(newline='', encoding='utf-8') as fp:
        return list(csv.DictReader(fp))


def require(ok, label):
    if not ok:
        raise ValueError(label)


def fit(training):
    # Two-column least squares. These data have an interior nonnegative optimum.
    x, w, y = zip(*training)
    def dot(x, y):
        return sum(a*b for a,b in zip(x,y))
    xx, xw, ww, xy, wy = dot(x,x), dot(x,w), dot(w,w), dot(x,y), dot(w,y)
    det = xx*ww - xw*xw
    require(det > 0, 'design rank')
    u, v = (ww*xy-xw*wy)/det, (xx*wy-xw*xy)/det
    require(min(u,v) >= 0, 'nonnegative solution')
    return u, v, mean(y)


def sensitivity(data, drop=None, rounded=False):
    points = {}
    for row in data:
        tag = row['sample']
        if tag in (drop,'single_turn_replay'):
            continue
        vals = [float(row[k]) for k in ('reuse','reused_KiB','repeat_actual')]
        points[tag] = [round(v,1) for v in vals] if rounded else vals
    folds = {}
    for tag, (x,w,y) in points.items():
        u,v,baseline = fit([z for t,z in points.items() if t != tag])
        prediction = u*x + v*w
        if not drop and not rounded:
            old = next(float(r['repeat_pred']) for r in data if r['sample']==tag)
            require(isclose(prediction,old,abs_tol=1e-8),tag)
        folds[tag] = dict(train_n=len(points)-1, u=u, v=v, observed=y, mean=baseline,
                          estimate=prediction, mean_error=abs(y-baseline), model_error=abs(y-prediction))
    return dict(folds=folds, mean_mae=mean(f['mean_error'] for f in folds.values()),
                model_mae=mean(f['model_error'] for f in folds.values()),
                wins=sum(f['model_error'] < f['mean_error'] for f in folds.values()))


def compute(base):
    points = read(base,'S16_level3')
    require([r['sample'] for r in points] == list(NAMES), 'sample order')
    index = {r['sample']:r for r in read(base,'S16_profile_with_layout')}
    model = []
    for row in points:
        tag = row['sample']
        ix = index[tag]
        require(isclose(float(ix['actual']),float(row['index_actual'])),tag)
        vals = [float(row[k]) for k in ('reuse','reused_KiB','repeat_actual','repeat_pred')]
        vals += [float(ix[k]) for k in ('actual','pred')]
        model.append([NAMES[tag]]+[f'{n:.1f}' for n in vals])
    refits = {key or 'none':sensitivity(points,key) for key in [None,*list(NAMES)[:-1]]}
    rounded = sensitivity(points,'ohs21',True)
    for entry in (rounded,refits['ohs21']):
        require([round(entry[k],1) for k in ('mean_mae','model_mae')]==[19.3,24.0], 'OH omission')
    require(refits['none']['wins']==5,'win count')
    deletion = [[NAMES.get(tag,'None'), len(v['folds']), f"{v['mean_mae']:.2f}",
                 f"{v['model_mae']:.2f}", v['wins']] for tag,v in refits.items()]
    growth = []
    for row in read(base,'S2_growth'):
        log, seed = row['log'], row['seed']
        raw = read(base,'S2_chunk_model_'+log.lower().replace('-','_'))
        r = {int(float(x['target_Na'])):x for x in raw if x['model']=='chunk64' and x['seed']==seed}
        def residual(x):
            return float(x['T_bytes'])-float(x['repeated_copy_bytes'])+float(x['total_uncovered_copy_bytes'])
        ratio = residual(r[400])/residual(r[100])
        share = float(r[400]['frame_boundary_loss_bytes'])/float(r[400]['total_uncovered_copy_bytes'])
        require(isclose(ratio,float(row['predicted']),rel_tol=1e-8),'growth')
        require(isclose(share,float(r[400]['frame_boundary_fraction_of_uncovered'])),'boundary loss')
        growth.append([log,seed,f"{float(row['measured']):.4f}",f'{ratio:.4f}',f'{100*share:.2f}'])
    require(len(growth)==6,'growth rows')
    return dict(fits=refits, rounded_oh_omission=rounded, model=model, deletion=deletion, growth=growth)


def thresholds(base, vm):
    mixed = json.loads((base/'data/pairs_evidence.json').read_text())['mixed']
    rows, trials = [], []
    def add(log,host,encoding,codec,cap,filter_id,word,a,b,q=None,req=None,msg=None,round_q=None):
        require(min(a,b)>0,'serial crossing')
        t = 100*a/(a+b)
        fields = [log,host,encoding,codec,cap,filter_id,word,f'{a:.2f}',f'{b:.2f}',f'{t:.2f}']
        if q is None:
            fields += ['—']*5
        else:
            require(len(req)==len(msg)==3,'throughput rounds')
            fields += [q, 'M' if q>t else 'R', 'M' if mean(msg)>mean(req) else 'R']
            fields += [f'{min(v):.1f}–{max(v):.1f}' for v in (req,msg)]
        rows.append(fields)
        if round_q:
            require(len(round_q)==3,'calibration rounds')
            trials.append([log,host,cap,filter_id]+[f'{float(x):.2f}' for x in round_q])
    for kind in ('Rare','Common'):
        add('Apr 21','VM','JSON','B16','Default','—',kind,*vm[kind])
    for k,cap in [('ohs21/256','256'),('v2r0421/default','65,409'),('v2r0421/256','256')]:
        if k == 'v2r0421/default':
            # S4 also reports the first of four common-string mixes on the Mac.
            mac = [x for x in read(base,'S4_mac_serial_replay_baseline')
                   if x['log']=='B' and x['setting']=='B16' and x['klass']=='common']
            require([x['run'] for x in mac]==['1','2','3'],'Mac serial runs')
            extra = [float(x['q1_msg_ms'])-float(x['q1_req_ms']) for x in mac]
            saved = [float(x['q2_req_ms'])-float(x['q2_msg_ms']) for x in mac]
            qs = [100*a/(a+b) for a,b in zip(extra,saved)]
            require(all(round(v,3)==float(x['qstar_pct']) for x,v in zip(mac,qs)),'Mac round estimates')
            runs = [x for x in read(base,'S5_mac_common_runs') if x['log']=='B' and float(x['q_pct'])==0.5]
            require(all(x['errors']==x['mismatches']=='0' for x in runs),'Mac mixed runs')
            rates = [[float(x['ops_per_s']) for x in runs if x['layout']==layout] for layout in ('req','msg')]
            add('Apr 21','Mac','JSON','B16','256','—','Common',mean(extra),mean(saved),0.5,*rates,qs)
        oh = k.startswith('oh')
        m = mixed[k]
        rates = [list(map(float,m[x]['ops_per_s'])) for x in (('req','msg') if oh else ('typ_py','msg_py'))]
        add('OH' if oh else 'Apr 21','Mac' if oh else 'Runpod','JSON' if oh else 'Typed',
            'B16' if oh else 'B128',cap,'—','Common',float(m['mean_extra_retrieval_ms']),
            float(m['mean_saved_search_ms']),0.5 if oh else 10,*rates,m['per_run_pct'])
    filters = lambda key: [x for x in read(base,key) if (x['filter_KiB'],x['layout'],x['klass'],x['idx'])==('16','typ','rare','1')]
    pooled, = filters('S12h_QSTAR')
    for trial,label in [('original','16 initial'),('reverse','16 rebuilt')]:
        qs = [r['qstar_pct'] for r in filters('S12h_QSTAR_ROUNDS') if r['trial']==trial]
        add('Apr 21','Mac','Typed','B16','16',label,'Rare',float(pooled[trial+'_a_ms']),
            float(pooled[trial+'_b_ms']),round_q=qs)
    serial = read(base,'S13_serial')
    rollup, = [x for x in serial if x['run']=='pooled']
    pairs = [r for r in read(base,'S13_paired') if int(r['clients'])==4 and float(r['q_pct'])==17.5]
    add('Apr 21','Mac','Typed','B16','16','16 replay','Rare',float(rollup['a_ms']),float(rollup['b_ms']),
        17.5,[float(x['typ_cps']) for x in pairs],[float(x['msg_cps']) for x in pairs],
        [x['qstar_pct'] for x in serial if x['run']!='pooled'])
    require([x[9] for x in rows]==['7.95','0.74','0.72','0.55','8.30','14.32','17.55','16.30','14.21'],'thresholds')
    return dict(mixed=rows, rounds=trials)


if __name__=='__main__':
    folder = Path(__file__).resolve().parent
    record = json.loads((folder/'data/controls.json').read_text())
    checks = compute(folder)
    checks.update(thresholds(folder,record['vm']))
    require(all(record[k]==v for k,v in checks.items()),'aggregate checks')
    print('Verified six frame-model points, nine serial estimates and nine sets of refits.')
