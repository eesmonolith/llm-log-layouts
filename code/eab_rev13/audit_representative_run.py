"""Recompute full representative-profile summaries from stored observations.

Reads aggregate observations only; never inspects source records or query words.
This complements the frozen C completion guard without changing its runtime.
"""
from __future__ import annotations
import argparse
from collections import defaultdict
import csv
import hashlib
import json
import math
from pathlib import Path


def build(work, out):
    if out.exists(): raise ValueError('Use a new audit output directory')
    root=work/'results/representative/practical'
    def read(name):
        with (root/name).open() as f: return list(csv.DictReader(f))
    proof=json.loads((work/'SUCCESS.json').read_text())
    if proof.get('status')!='passed' or proof.get('profile') not in ('representative','representative_portable_q2','representative_portable_q2_merge1'):
        raise ValueError('A completed full representative profile is required')
    serial=read('queries.csv');observations=read('observations.csv')
    concurrent=read('concurrent.csv');concurrent_observations=read('concurrent_observations.csv')
    cache=read('cache_control.csv')
    cell=lambda r:tuple(r[n] for n in ('tag','view','scope'))
    expected={(tag,v,s) for tag in ('ohs21',) for v in ('req','msg')
              for s in ('default','B16_W24','tableB128_W27')}
    skey=lambda r:(cell(r),r['query'],r['mode'])
    ekey=lambda r:(cell(r),int(r['threads']),int(r['episode']))
    expected_serial={(c,q,m) for c in expected for q in ('q1','q2_rare','q2_medium','q2_common') for m in ('warm','cold')}
    expected_episodes={(c,t,e) for c in expected for t in (1,32) for e in range(3)}
    if len(serial)!=48 or {skey(r) for r in serial}!=expected_serial: raise ValueError('Incomplete serial grid')
    if len(concurrent)!=36 or {ekey(r) for r in concurrent}!=expected_episodes: raise ValueError('Incomplete episode grid')
    if len({r['server_pid'] for r in concurrent})!=36: raise ValueError('Concurrency servers were reused')
    if any(r['verified']!='1' for r in serial+observations+concurrent): raise ValueError('Unverified observation')
    if any(int(r['errors']) or r['hwm_reset_verified']!='1' for r in concurrent): raise ValueError('Episode error or HWM failure')
    if len(cache)!=690 or any(r['os_dropped']!='1' for r in cache): raise ValueError('Cold-cache control incomplete')
    if len(observations)!=2280: raise ValueError('Incomplete serial observations')
    def quantile(values,percent):
        return round(sorted(values)[math.ceil(percent*len(values)/100)-1],4)
    groups=defaultdict(list)
    for r in observations: groups[skey(r)].append(r)
    for r in serial:
        records=groups[skey(r)];n=250 if r['query']=='q1' and r['mode']=='warm' else 100 if r['query']=='q1' else 5
        identities={(int(x['probe_index']),int(x['repetition'])) for x in records}
        if len(records)!=n or int(r['n'])!=n or identities!={(p,rep) for p in range(n//5) for rep in range(5)}:
            raise ValueError('Serial probe/repetition grid incomplete')
        for percent in (50,95):
            if quantile([float(x['wall_ms']) for x in records],percent)!=float(r[f'p{percent}_ms']):
                raise ValueError('Serial quantile mismatch')
    groups=defaultdict(list)
    for r in concurrent_observations: groups[ekey(r)].append(r)
    if set(groups)!=expected_episodes: raise ValueError('Concurrent observation grid incomplete')
    responses=0
    for r in concurrent:
        records=groups[ekey(r)];n=int(r['ops']);responses+=n
        if len(records)!=n or {int(x['observation']) for x in records}!=set(range(n)):
            raise ValueError('Concurrent response count/index mismatch')
        for percent in (50,95):
            if quantile([float(x['wall_ms']) for x in records],percent)!=float(r[f'p{percent}_ms']):
                raise ValueError('Concurrent quantile mismatch')
    names=['queries.csv','observations.csv','concurrent.csv','concurrent_observations.csv','cache_control.csv']
    result=dict(status='passed',profile=proof['profile'],serial_summaries_recomputed=48,serial_quantiles_recomputed=96,
                serial_observations=2280,concurrent_episodes_recomputed=36,
                concurrent_quantiles_recomputed=72,concurrent_responses=responses,
                distinct_concurrency_server_pids=36,verified_cold_cache_drops=690,
                source_sha256={n:hashlib.sha256((root/n).read_bytes()).hexdigest() for n in names},
                fresh_source_content_oracle='verified by original completed pipeline, not independently rerun by this audit',
                original_GCP_timing_reproduction=False,full_manuscript_reproduction=False,public_release=False)
    out.mkdir(parents=True)
    (out/'VALIDATED.json').write_text(json.dumps(result,indent=2)+'\n')
    return result


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--work',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    a=p.parse_args();result=build(a.work,a.out)
    print(json.dumps({k:v for k,v in result.items() if k!='source_sha256'}))
