"""Check 48 fresh storage receipts and recompute the aggregate table, without input traces."""
from pathlib import Path
import argparse,csv,hashlib,io,json,statistics
ROOT=Path(__file__).resolve().parents[2]
TAGS='ohs21 v2r0125 v2d0128 v2d0224 v2r0412 v2r0421 v2d0423 v2d0503'.split()
def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def main():
    p=argparse.ArgumentParser()
    p.add_argument('--base',type=Path,default=ROOT/'results/pvldb6_append')
    p.add_argument('--write',action='store_true')
    args=p.parse_args()
    if not __debug__:raise ValueError()
    base=args.base
    hashes={}
    for mb in (16,128):
        receipt_dir=base/f'round_b{mb}'
        complete=json.loads((receipt_dir/'complete.json').read_text())
        assert complete['cells']==24 and complete['utc_end'].endswith('Z')
        run=json.loads((receipt_dir/'run.json').read_text())
        assert run['args']['blocks']==[mb] and set(run['args']['samples'])==set(TAGS)
        for script in ['run.py','trie.py']:
            assert run['sources'][script]==digest(Path(__file__).with_name(script))
        assert run['sources']['native_pilot.py']==digest(ROOT/'code/pvldb_mechanism/native_pilot.py')
        for filename in ('run.json','complete.json'):
            hashes[f'{receipt_dir.name}/{filename}']=digest(receipt_dir/filename)
        if mb==128:
            control=receipt_dir/'b128.json'
            assert json.loads(control.read_text())['wrapper_sha256']==digest(Path(__file__).with_name('b128.py'))
            hashes[f'{receipt_dir.name}/b128.json']=digest(control)
    rows=[]
    q1=q2=0
    for tag in TAGS:
        reference=ROOT/'results/pvldb_source_oracle/20261227'/(tag+'.json')
        ref=json.loads(reference.read_text())
        hashes['source/'+tag+'.json']=digest(reference)
        countref=None
        for mb in (16,128):
            receipt_dir=base/f'round_b{mb}'
            result={}
            for kind,names in [('json',{'api'}),('message',{'msg_local','req_idx'}),('append',{'nodes','tips'})]:
                file=receipt_dir/f'{tag}_{mb}_{kind}.json'
                hashes[receipt_dir.name+'/'+file.name]=digest(file)
                r=json.loads(file.read_text())
                assert r['source_receipt_sha256']==digest(reference) and r['version']=='26.10.2.103'
                assert (r['tag'],r['layout'],r['setting'])==(tag,kind,'B'+str(mb))
                assert r['canonical_B']==ref['canonical_B'] and r['q1_verified']==ref['requests']
                if countref is None:countref=r['q2_hits']
                assert r['q2_hits']==countref and countref[:-2]==[x['source_hits'] for x in ref.get('q2',[])] and countref[-1]==0
                q1+=r['q1_verified'];q2+=len(countref)
                assert set(r['tables'])==names
                assert r['storage_B']==sum(t['bytes_on_disk'] for t in r['tables'].values())
                for name,t in r['tables'].items():
                    assert t['parts']==1 and t['initial_parts']>=1
                    if name in ('api','req_idx','tips'):assert t['rows']==r['q1_verified']
                    assert f"min_compress_block_size={mb<<20},max_compress_block_size={mb<<20}" in t['ddl']
                    assert f"CODEC(ZSTD(3, {mb.bit_length()+19}))" in t['ddl']
                    assert ('ORDER BY (sid, ord)' if name in ('nodes','msg_local') else 'ORDER BY (sid, turn)') in t['ddl']
                result[kind]=r
            a,m,t=[result[x]['storage_B'] for x in ('json','message','append')]
            norm=result['message']['tables'];trie=result['append']['tables']
            rows.append(dict(tag=tag,setting='B'+str(mb),requests=ref['requests'],sessions=ref['sessions'],
                  json_B=a,message_B=m,append_B=t,append_minus_message_B=t-m,
                  message_rows=norm['msg_local']['rows'],append_rows=trie['nodes']['rows'],
                  message_index_B=norm['req_idx']['bytes_on_disk'],append_index_B=trie['tips']['bytes_on_disk'],
                  message_saving_pct=100*(a-m)/a,append_saving_pct=100*(a-t)/a,append_change_pct=100*(t-m)/m))
    assert q1==83279*6 and q2==(18+2*8)*6
    report=dict(cells=48,samples=8,requests_per_layout_and_setting=83279,physical_tables=80,
                q1_cell_checks=q1,q2_session_set_checks=q2,layout_summaries={},receipts=hashes)
    for mb in ('B16','B128'):
        s=[row for row in rows if row['setting']==mb]
        assert len(s)==8
        change=[r['append_change_pct'] for r in s]
        report['layout_summaries'][mb]=dict(
            append_smaller_than_message=sum(v<0 for v in change),
            append_smaller_than_json=sum(r['append_B']<r['json_B'] for r in s),
            append_index_smaller=sum(r['append_index_B']<r['message_index_B'] for r in s),
            append_minus_message_pct_of_message=[min(change),statistics.median(change),max(change)],
            append_saving_pct_range=[min(r['append_saving_pct'] for r in s),max(r['append_saving_pct'] for r in s)],
            message_saving_pct_range=[min(r['message_saving_pct'] for r in s),max(r['message_saving_pct'] for r in s)])
    f=io.StringIO()
    w=csv.DictWriter(f,list(rows[0]),lineterminator='\n');w.writeheader();w.writerows(rows)
    for path,text in [(base/'summary.csv',f.getvalue()),(base/'VALIDATION.json',json.dumps(report,indent=2,sort_keys=True)+'\n')]:
        if args.write:path.write_text(text)
        else:assert path.read_text()==text
    del report['receipts']
    print(json.dumps(report,indent=2))
if __name__=='__main__':main()
