"""Render RQ2 from published aggregates. Run without arguments or with --check."""
from pathlib import Path
import argparse
import csv
import io
import json
import statistics as st

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT if (ROOT/'supplement/data/S15_summary.csv').is_file() else ROOT/'processed/manuscript_updates/pvldb7_revision/release'


def read_csv(path):
    with (BASE/path).open(encoding="utf8", newline="") as f:
        return list(csv.DictReader(f))


summary = {r['cell']:r for r in read_csv('supplement/data/S15_summary.csv')}
probes = read_csv('supplement/data/S15_by_probe.csv')
serial = {(r['query'],r['cache'],r['layout'],r['target']):float(r['mean_ms'])
          for r in read_csv('results/pvldb6_scale/report/serial.csv')}
by_term = {(r['cell'],int(r['probe'])):(float(r['mean_ms']),float(r['sd_ms']))
           for r in probes if r['op']=='q2'}


def measure(build, cache, fmt, size, term):
    def means(layout):
        if build == 2:
            assert size == 16
            return serial['q1',cache,layout,'all'],serial['q2',cache,layout,term]
        cell = layout + str(size)
        q2 = float(summary[cell]['q2_mean_ms']) if term=='mean' else by_term[cell,int(term[1])-1][0]
        return float(summary[cell]['q1_mean_ms']), q2
    r1, r2 = means(fmt)
    m1, m2 = means('msg')
    a, b = m1-r1, r2-m2
    assert b > 0
    return (build,cache,fmt,size,term,r1,m1,r2,m2,100*a/(a+b) if a>0 else None)


rows = [measure(1,'warm',fmt,size,term) for size in (16,128)
        for fmt in ('typ','req') for term in ('C1','C2','C3','mean')]
rows += [measure(2,cache,'typ',16,term) for cache in ('warm','cold')
         for term in ('common','medium','rare','rare1','rare2','rare3')]


def table(lines):
    return ''.join(' & '.join(line)+r' \\'+'\n' if isinstance(line,list) else line+'\n' for line in lines)


def displays(ko):
    names = dict(typ='자료형 지정' if ko else 'Typed',req='JSON',msg='메시지' if ko else 'Messages')
    terms = dict(C1='C1',common='C1',medium='중빈도' if ko else 'Medium',
                 rare='저빈도 평균' if ko else 'Rare mean',mean='C1--C3 평균' if ko else 'C1--C3 mean')
    choices, practical, mixed = [],[],[]
    # Table 9 compares the format comparison with the order control below.
    # Keep the complete cache test series in crossings.csv and Supplement S19.
    for i in (0,7,15):
        build, cache, fmt, size, term, r1,m1,r2,m2,q = rows[i]
        assert build == 1 and cache == 'warm' and q is not None
        if i == 7:
            choices.append(r'\midrule')
        req_bytes = int(summary[fmt+str(size)]['bytes'])
        msg_bytes = int(summary['msg'+str(size)]['bytes'])
        saved = 100*(1-msg_bytes/req_bytes)
        choices.append(['형식 비교' if ko else 'Format comparison','B'+str(size),names[fmt],terms[term],f'{saved:.1f}',
                        rf'{r1:.2f} $\to$ {m1:.2f}',rf'{r2:.1f} $\to$ {m2:.1f}',
                        f'{q:.2f}', '--'])
    def scale4(name):
        with (ROOT/'results/pvldb10_scale'/name).open(encoding='utf8',newline='') as f:
            return list(csv.DictReader(f))
    t = scale4('focused_summary.csv')[0]
    qs = [float(r['typ_to_msg_pct']) for key in ('focused','focused2')
          for r in scale4(key+'_rounds.csv') if r['round']!='pooled']
    assert len(qs)==int(t['pairs'])==24 and t['selection']=='all'
    def size4(key):
        return sum(int(r['bytes']) for r in scale4('build/'+key+'/sizes.csv'))
    saved=100*(1-size4('msg16')/size4('typ16'))
    choices.insert(1,['순서 통제' if ko else 'Order control','B16',names['typ'],'C1',f'{saved:.1f}',
                       rf"{float(t['typ_ms']):.2f} $\to$ {float(t['msg_ms']):.2f}",
                       rf"{float(t['typ_search_ms']):.1f} $\to$ {float(t['msg_search_ms']):.1f}",
                       f"{float(t['crossing_pct']):.2f}",f"{min(qs):.2f}--{max(qs):.2f}"])
    # Warm cache test, averaging the three rare search times before solving Eq. (1).
    _,_,_,_,_,r1,m1,r2,m2,q = measure(2,'warm','typ',16,'rare')
    def size2(fmt):
        return sum(int(v['bytes']) for v in read_csv(f'results/pvldb6_scale/build/{fmt}16/sizes.csv'))
    saving = 100*(1-size2('msg')/size2('typ'))
    rare = [v for v in read_csv('results/pvldb10_checks/rounds.csv')
            if v['cache']=='warm' and v['target'] in ('rare1','rare2','rare3')]
    ranges=[]
    for rep in ('1','2','3'):
        probes_in_round=[v for v in rare if v['rep']==rep]
        assert len(probes_in_round)==3
        delta=st.mean(float(v['extra_ms']) for v in probes_in_round)
        gain=st.mean(float(v['typ_ms'])-float(v['msg_ms']) for v in probes_in_round)
        ranges.append(100*delta/(delta+gain))
    assert round(q,2)==0.96
    choices.insert(2,['캐시 실험' if ko else 'Cache test','B16',names['typ'],terms['rare'],
                      f'{saving:.1f}',rf'{r1:.2f} $\to$ {m1:.2f}',rf'{r2:.1f} $\to$ {m2:.1f}',
                      f'{q:.2f}',f'{min(ranges):.2f}--{max(ranges):.2f}'])
    for size in ('16','128'):
        if size=='128':
            practical.append(r'\midrule')
        data = {}
        for fmt in names:
            cell = fmt+size
            req = [float(r['mean_ms']) for r in probes if r['cell']==cell and r['op']=='q1']
            assert len(req)==30
            data[fmt] = [(float(summary[cell]['MB']),None),(st.mean(req),st.stdev(req)),
                         *(by_term[cell,j] for j in range(3))]
        for fmt, obs in data.items():
            line = ['B'+size,names[fmt]]
            for j,(mean,sd) in enumerate(obs):
                v = f'{mean:.2f}' if j<2 else f'{mean:.1f}'
                if mean==min(z[j][0] for z in data.values()):
                    v = r'\textbf{'+v+'}'
                if sd is not None:
                    v += r' $\pm$ '+ (f'{sd:.2f}' if j==1 else f'{sd:.1f}')
                line.append(v)
            practical.append(line)
    # Table 10 uses error-free common-string pairs and a separate filtered replay.
    apr = '4월 21일' if ko else 'Apr~21'
    def add(case,fmt,share,extra,saved,req,msg,continuation=False):
        assert len(req)==len(msg)==3 and min(extra,saved)>0
        pct = 100*extra/(extra+saved)
        def limits(values):
            return f'{min(values):.1f}--{max(values):.1f}'
        predicted = names['msg'] if share>pct else names[fmt]
        observed = names['msg'] if st.mean(msg)>st.mean(req) else names[fmt]
        if predicted != observed:
            observed += r'$^{\dagger}$'
        header = ['']*6 if continuation else [*case,names[fmt],f'{pct:.2f}']
        mixed.append(header+[f'{share:g}',predicted,observed,limits(req),limits(msg)])

    mac = read_csv('supplement/data/S5_mac_common_runs.csv')
    summary5 = read_csv('supplement/data/S5_mac_mixed.csv')
    baseline = read_csv('supplement/data/S4_mac_serial_replay_baseline.csv')
    rejected = []
    for log,case in [('A','OH'),('B',apr)]:
        if log=='B':
            mixed.append(r'\midrule')
        serial5 = [x for x in baseline if x['log']==log and x['klass']=='common' and x['setting']=='B16']
        assert len(serial5)==3
        extra = st.mean(float(x['q1_msg_ms'])-float(x['q1_req_ms']) for x in serial5)
        saved = st.mean(float(x['q2_req_ms'])-float(x['q2_msg_ms']) for x in serial5)
        for share in (0.5,1,2,5):
            def select(data,layout):
                return [x for x in data if x['log']==log and float(x['q_pct'])==share and x['layout']==layout]
            rates = {}
            failed = False
            for layout in ('req','msg'):
                runs = select(mac,layout)
                assert sorted(x['run'] for x in runs)==['1','2','3']
                [ref] = [x for x in select(summary5,layout) if x['klass']=='common' and x['clients']=='4']
                rates[layout] = [float(x['ops_per_s']) for x in runs]
                assert abs(st.mean(rates[layout])-float(ref['ops_per_s_mean'])) < .00051
                for key in ('errors','mismatches'):
                    assert sum(int(x[key]) for x in runs)==int(ref[key])
                    failed |= int(ref[key])>0
            if failed:
                rejected.append((log,share))
                continue
            add((case,'Mac','B16','256'),'req',share,extra,saved,rates['req'],rates['msg'],share!=0.5)
    assert rejected==[('A',2),('A',5)]
    records = json.loads((BASE/'supplement/data/pairs_evidence.json').read_text(encoding='utf8'))['mixed']
    mixed.append(r'\midrule')
    for key,cap in [('v2r0421/default','65{,}409'),('v2r0421/256','256')]:
        r = records[key]
        add((apr,'Runpod','B128',cap),'typ',10,
            float(r['mean_extra_retrieval_ms']),float(r['mean_saved_search_ms']),
            [float(x) for x in r['typ_py']['ops_per_s']],[float(x) for x in r['msg_py']['ops_per_s']])
    valid = [row for row in mixed if isinstance(row,list)]
    assert len(valid)==8 and sum('dagger' in row[8] for row in valid)==2
    mixed.append(r'\midrule')
    mix_serial = [r for r in read_csv('supplement/data/S13_serial.csv') if r['run']!='pooled']
    paired = [r for r in read_csv('supplement/data/S13_paired.csv')
              if r['clients']=='4' and float(r['q_pct'])==17.5]
    add((apr,'Mac','B16','16'),'typ',17.5,st.mean(float(r['a_ms']) for r in mix_serial),
        st.mean(float(r['b_ms']) for r in mix_serial),
        [float(r['typ_cps']) for r in paired],[float(r['msg_cps']) for r in paired])
    return {'choices':choices,'practical':practical,'mixed':mixed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check',action='store_true')
    check = parser.parse_args().check
    buf = io.StringIO()
    out = csv.writer(buf,lineterminator='\n')
    out.writerow('build cache format MiB term request_q1_ms message_q1_ms request_q2_ms message_q2_ms crossing_pct'.split())
    out.writerows(rows)
    files = {ROOT/'results/pvldb8_queries/crossings.csv':buf.getvalue()}
    for ko in (False,True):
        folder = ROOT/'paper_pvldb'/('ko/tables' if ko else 'tables')
        if ko and BASE==ROOT and not folder.exists():
            continue
        for name,lines in displays(ko).items():
            files[folder/('v8_'+name+'.tex')] = table(lines)
    for path,content in files.items():
        if check:
            if path.read_bytes()!=content.encode('utf8'):
                raise ValueError(path)
        else:
            path.parent.mkdir(exist_ok=True,parents=True)
            path.write_bytes(content.encode('utf8'))


if __name__=='__main__':
    main()
