"""Validate historical per-table targets, retaining both natural and replay results."""
import argparse, hashlib, json, sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
from attribute_native import ROOT,HOME,TABLES,native_sizes,load,write_csv,read
from section_ledger import extra_files

def assemble(root,tag,hist,paths,merges):
    init=root/'receipts'/(tag+'.json')
    if not init.exists():init=init.parent/'partial'/init.name
    doc=load(init)
    events=[]
    chosen={}
    for k,(table,label) in TABLES.items():
        raw,={int(m['out_unc_B']) for m in merges if m['tbl']==table and m['error']=='0' and int(m['out_B'])==hist[label]}
        candidates=([init] if k in doc['layout'] else [])+[f for f in paths if f.stem==tag+'_'+k]
        prior=None
        for path in candidates:
            r=load(path)
            for key in ('tag','staged_inputs_sha256','codec','block_mib','order','key','clickhouse'):
                assert r[key]==doc[key]
            assert r['state']=='final' or (r['state']=='partial' and path==init and k=='api')
            layout=r['layout'][k]
            part=layout['part']
            if k in doc['layout']:
                assert int(part['rows'])==int(doc['layout'][k]['part']['rows'])
            assert int(layout['adjacent_batches_per_insert'])==1
            files={f['file']:f['sha256'] for f in layout['files']}
            same=files==prior if prior is not None else ''
            if prior is None: prior=files
            obs=int(part['bytes_on_disk'])
            unc=int(part['data_uncompressed_bytes'])+extra_files(layout)['mark_and_index_raw_B']
            exact=(obs,unc)==(hist[label],raw)
            take=exact and k not in chosen
            rel=str(path.relative_to(root))
            steps=r.get('replay',{}).get('steps',[])
            events.append(dict(sample=tag,table=table,source=rel,selected=int(take),historical_B=hist[label],
                               stored_B=obs,drift_B=obs-hist[label],raw_drift_B=unc-raw,
                               same_bin_sha_as_first=same,replay_steps=len(steps),
                               steps_matching=sum(bool(x['exact_log_match']) for x in steps)))
            if take:
                doc['layout'][k]=layout
                chosen[k]=dict(path=rel,sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        if k not in chosen:
            print(tag,k,'NO EXACT REBUILD',flush=True)
    if len(chosen)==3:
        doc['state']='final'
        doc.pop('premerge_only',None)
        doc.pop('server_memory_B',None)
        doc['status']='Composite. Consult selected_from for each component run and server budget.'
        doc['selected_from']=chosen
        out=root/'matched/receipts'
        out.mkdir(parents=True,exist_ok=True)
        (out/init.name).write_text(json.dumps(doc,indent=2)+'\n')
    return events

if __name__=='__main__':
    if not __debug__:raise RuntimeError('Assertions required')
    a=argparse.ArgumentParser()
    a.add_argument('--root',type=Path,default=ROOT)
    root=a.parse_args().root
    paths=sorted((root/'receipts').glob('replay*/*.json'))
    merges=read(HOME/'results/eab/rev10/e0/draft9_out/rev9_partlog_merges.csv')
    attempts=[]
    for h in native_sizes(HOME):
        tag=h['sample']
        if any((root/'receipts'/folder/(tag+'.json')).exists() for folder in ('','partial')):
            attempts.extend(assemble(root,tag,h,paths,merges))
    write_csv(root/'REBUILDS.csv',attempts)
    print('Confirmed',sum(r['selected'] for r in attempts),'of 24')
