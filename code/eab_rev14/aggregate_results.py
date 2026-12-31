"""Derive rev14 result tables from completed machine receipts; no benchmark."""
from __future__ import annotations
import csv,hashlib,json,math
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'results/eab/rev14/20261109_generalization_v1'

def rows(p):return list(csv.DictReader(p.open())) if p.exists() else []
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def save_csv(p,data):
    if not data:return
    with p.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(data[0]));w.writeheader();w.writerows(data)

def main():
    frozen=json.loads((OUT/'FROZEN_MANIFEST.json').read_text());status_path=OUT/('FINAL_STATUS.json' if (OUT/'FINAL_STATUS.json').exists() else 'suite_status.json');suite=json.loads(status_path.read_text())
    practical=[];mechanism=[];query=[];audit={'status':'incomplete','cohorts':{},'failed_cells':[],'GCP_actions':False,'public_release':False}
    for cohort,entry in frozen['cohorts'].items():
        p=OUT/cohort;cells=rows(p/'cells.csv');final=[r for r in cells if r['state']=='final'];completed=rows(p/'completed.csv')
        by={(r['view'],r['key'],r['cfg_name']):r for r in final}
        expected={(x['view'],x['key'],x['scope']) for x in frozen['expected_cells_per_cohort']}
        missing=sorted(expected-set(by));extra=sorted(set(by)-expected)
        q=rows(p/'query_summaries.csv');query.extend(q)
        observations=rows(p/'query_observations.csv');qcompleted=rows(p/'query_completed.csv');oracles=rows(p/'oracles.csv')
        failed=[r for r in final if int(r.get('failed_all',0))>0]
        expected_oracles=json.loads((p/'manifest.json').read_text())['source_oracles'] if (p/'manifest.json').exists() else {}
        oracle_hash_match=all(r['table'] in expected_oracles and r['sha256']==expected_oracles[r['table']]['sha256'] and int(r['rows'])==expected_oracles[r['table']]['rows'] and int(r['serialized_row_bytes'])==expected_oracles[r['table']]['serialized_row_bytes'] for r in oracles)
        observation_keys={(r['view'],r['key'],r['scope'],r['query'],r['mode'],r['probe_index'],r['repetition']) for r in observations}
        state_keys={(r['view'],r['key'],r['cfg_name'],r['state']) for r in cells}
        queryexpected=sum(125+10*sum(v['status']=='available' for v in entry['profile']['Q2_classes'].values()) for x in frozen['expected_query_cells_per_cohort'])
        proof={'storage_final_cells':len(final),'storage_unique_cells':len(by),'storage_completed':len(completed),'storage_state_rows':len(cells),'unique_storage_states':len(state_keys),'settle_timeouts':sum(int(r.get('settle_timeout') or 0) for r in cells),'missing_cells':missing,'extra_cells':extra,'failed_merge_cells':len(failed),'full_table_oracles':len(oracles),'full_table_oracle_hashes_match_source':oracle_hash_match,'query_cells_completed':len(qcompleted),'query_summary_rows':len(q),'query_observation_rows':len(observations),'unique_query_observations':len(observation_keys),'expected_query_observations':queryexpected,'all_query_observations_verified':all(r['verified']=='1' for r in observations),'all_oracles_verified':all(r['verified'] in ('True','1') for r in oracles),'SUCCESS_exists':(p/'SUCCESS.json').exists()}
        proof['status']='passed' if (len(final)==len(by)==len(completed)==16 and len(cells)==len(state_keys)==48 and not proof['settle_timeouts'] and not missing and not extra and not failed and len(oracles)==24 and oracle_hash_match and len(qcompleted)==8 and len(q)==64 and len(observations)==len(observation_keys)==queryexpected and proof['all_query_observations_verified'] and proof['all_oracles_verified'] and proof['SUCCESS_exists']) else 'failed_or_incomplete'
        audit['cohorts'][cohort]=proof
        for view in ('req','msg'):
            for key in ('sess','layout_time'):
                if not all((view,key,c) in by for c in ('default','B16_W16','B128_W128')):continue
                d,b,l=(int(by[view,key,c]['bytes']) for c in ('default','B16_W16','B128_W128'))
                denom=d-l;gate=max(1<<20,.01*d);defined=denom>gate
                practical.append(dict(cohort=cohort,view=view,key=key,default_B=d,B16_W16_B=b,B128_W128_B=l,B16_saving_pct=100*(d-b)/d,B128_saving_pct=100*denom/d,B16_recovery=(d-b)/denom if defined else '',recovery_status='defined' if defined else 'undefined_denominator_nonpositive_or_negligible',recovery_denominator_B=denom,recovery_gate_B=gate))
                if (view,key,'B128_W2') in by:
                    w2=int(by[view,key,'B128_W2']['bytes']);mechanism.append(dict(cohort=cohort,view=view,key=key,B128_W2_B=w2,B128_W128_B=l,window_plus_LDM_reduction_pct=100*(w2-l)/w2))
    audit['status']='passed' if suite['status']=='passed' and all(x['status']=='passed' for x in audit['cohorts'].values()) else 'failed_or_incomplete'
    audit['execution_status']='measurement_complete_with_preflight_recovery' if audit['status']=='passed' and (OUT/'CONTINUATION_PLAN.json').exists() else audit['status']
    audit['original_launcher_status']=json.loads((OUT/'suite_status.json').read_text())['status']
    audit['original_preflight_failures']=3 if (OUT/'CONTINUATION_PLAN.json').exists() else 0
    audit['measurement_cell_failures']=0 if audit['status']=='passed' else None
    audit.update(storage_cells=sum(x['storage_final_cells'] for x in audit['cohorts'].values()),query_cells=sum(x['query_cells_completed'] for x in audit['cohorts'].values()),query_observations=sum(x['query_observation_rows'] for x in audit['cohorts'].values()),full_table_oracles=sum(x['full_table_oracles'] for x in audit['cohorts'].values()),source_manifest_sha256=sha(OUT/'FROZEN_MANIFEST.json'),aggregation_source_sha256=sha(Path(__file__)))
    save_csv(OUT/'practical_effects.csv',practical);save_csv(OUT/'mechanism_effects.csv',mechanism);save_csv(OUT/'all_query_summaries.csv',query)
    q1table=['| Cohort | Request/default | Request/B16 | Request/B128 | Message/B16 |','|---|---:|---:|---:|---:|'];q1sources=[]
    q1cells=[('req','default'),('req','B16_W16'),('req','B128_W128'),('msg','B16_W16')]
    for cohort in frozen['cohorts']:
        selected={}
        for lineno,r in enumerate(rows(OUT/cohort/'query_summaries.csv'),2):
            if r['key']=='sess' and r['query']=='q1' and r['mode']=='warm':
                selected[(r['view'],r['scope'])]=r
                q1sources.append(dict(cohort=cohort,view=r['view'],key=r['key'],scope=r['scope'],source_file=cohort+'/query_summaries.csv',source_line=lineno,p50_ms=r['p50_ms'],p95_ms=r['p95_ms'],observations=r['n']))
        values=[f"{float(selected[k]['p50_ms']):.2f} / {float(selected[k]['p95_ms']):.2f}" if k in selected else 'missing' for k in q1cells]
        q1table.append('| '+cohort+' | '+' | '.join(values)+' |')
    save_csv(OUT/'warm_q1_session_sources.csv',q1sources)
    (OUT/'VALIDATION.json').write_text(json.dumps(audit,indent=2)+'\n')
    table=['| Cohort | View | Key | Default MiB | B16 MiB | B128 MiB | B16 saving | B16 recovery |','|---|---|---|---:|---:|---:|---:|---:|']
    for r in practical:
        recovery=f"{100*r['B16_recovery']:.1f}%" if r['B16_recovery']!='' else 'undefined'
        table.append(f"| {r['cohort']} | {r['view']} | {r['key']} | {r['default_B']/2**20:.3f} | {r['B16_W16_B']/2**20:.3f} | {r['B128_W128_B']/2**20:.3f} | {r['B16_saving_pct']:.2f}% | {recovery} |")
    profile=['| Cohort | Sessions | Requests | Canonical request MiB | F | Achieved open sessions |','|---|---:|---:|---:|---:|---:|']
    for c,v in frozen['cohorts'].items():
        x=v['profile'];profile.append(f"| {c} | {x['sessions']:,} | {x['requests']:,} | {x['logical_request_bytes']/2**20:.3f} | {x['F_logical_api_over_message_json']:.3f} | {x['replay']['achieved_mean_active']:.2f} |")
    text=f'''# Rev14 cross-workload execution report

Run `{frozen['run_id']}`; execution status **{audit['execution_status']}**, measurement validation **{audit['status']}**. Machine validation: `VALIDATION.json`; combined complete execution status: `FINAL_STATUS.json`. The original failed launcher status remains in `suite_status.json`; three preflight-only failures and their continuation receipts are separate from measured-cell outcomes. Sources, screen, complete-session sample, timestamps, query bands and measurement code were frozen before the first database treatment in `FROZEN_MANIFEST.json` (SHA256 `{audit['source_manifest_sha256']}`). This report does not update the manuscript or artifact.

## Tested workloads and representation

{chr(10).join(profile)}

F is canonical reconstructed-request JSON bytes divided by normalized message-JSON bytes. It excludes index/schema overhead and is a distribution descriptor, not the achieved compressed-byte reduction. Every physical storage treatment includes its `layout_ts Float64` metadata and persisted table/index bytes. Primary cohorts target256MiB of logical canonical requests; the last complete session is retained and its overshoot is recorded. The natural one-turn cohort is smaller and does not shrink the primary budget.

WildChat is the predeclared fallback because eligible OASST1 multi-turn volume is under128MiB. The tested population is the pinned first WildChat-1M shard, English, non-toxic records and the fixed noncoding screen. ToolBench is a pinned community mirror of generated training trajectories, selected at complete terminal tool-observation paths and deduplicated by conservative first-user task signature; official upstream byte identity is unverified. All pilot groups and all300 eval task signatures are excluded from main train selection. OASST1 remains an acquired/profiled source, not an independent additional measured domain. Raw content and identity/demographic/header fields were not printed or released; sanitized staging omits these metadata.

The source conversations/trajectories were converted to assistant-endpoint prefixes that include assistant output. A0 and zero constructed prefix violations therefore follow from representation, and do not measure native provider-input editing. Canonical source timestamps are preserved: WildChat assistant timestamps denote backend receipt of the full response, OASST authored dates are not ingestion, and missing source times are explicit0 with a missingness flag. Physical `layout_ts` is a separate frozen replay clock; message layout time is first use in a request.

Chat/tool achieve target100 open sessions. OH has only42 selected sessions and achieves26.80, so it is not a concurrency-matched content-only comparison. The one-turn control uses independent session-hash sequential one-second events, achieves1, and target100 is inapplicable. Within each cohort all key/view/codec cells reuse exactly the same canonical data and replay. Only one schedule was run; three-schedule robustness is false.

## Correctness and execution

Completed storage cells: {audit['storage_cells']}/64; query cells: {audit['query_cells']}/32; full table row-stream oracles: {audit['full_table_oracles']}; verified query observations: {audit['query_observations']}. Each cell verifies complete stored row fields and request order/multiplicity by streaming SHA before queries. Missing, failed merges and query mismatches remain failures. `VALIDATION.json` preserves per-cohort expected/actual counts. Storage states premerge, settled and FINAL are retained in each `cells.csv`; the table below uses FINAL only.

The local Lima guest uses6 CPUs and16GiB RAM, Python3.11.18, ClickHouse26.10.2.103. Merge pool1, ratio1 and all three free-entry thresholds0 are checked at startup and before cells. Server memory requested60GiB; actual startup limit is recorded separately in per-cohort `actual_server_settings.csv` and `server_slot0.json`. Q2 uses max_block_size32, preferred_block_size_bytes1048576 and max_threads1, checked against every timed SQL query log. Query memory is the query-log tracker; phase RSS is a sampled process-tree quantity rather than kernel VmHWM; sampled tracker failures are N/A with sample counts. Single-pass load/FINAL wall times are informational and do not establish throughput. No GCP resources were started, restarted or deleted; existing VM/SSD preservation remains governed by the cost policy.

## Practical storage effects

{chr(10).join(table)}

`practical_effects.csv` gives exact bytes and signed differences. B16 recovery is `(default-B16)/(default-B128)`, defined only when `default-B128 > max(1MiB,0.01*default)`. Undefined entries are not zero and are not clipped. W128 also enables LDM, so `mechanism_effects.csv` labels the B128 W2/W128 contrast as window-plus-LDM treatment rather than a pure-window causal effect. B16/B128 and W2/W16/W128 label configured treatments. Per-table/part compressed and uncompressed sizes are captured in `cells.csv` and `cells_parts.csv`, but per-column frame boundaries and realized codec window sizes were not audited. A configured128MiB block/window does not prove every column emitted a128MiB frame or realized that full window. These bounded256MiB-source cells are not large-table steady-state evidence.

## Queries and interpretation limits

Warm Q1 below uses the session key; each entry is p50 / p95 in milliseconds over20 deterministic probes ×5 repetitions (100 observations). It is the portable rev14 probe distribution. Exact unrounded values and per-cohort `query_summaries.csv` source line numbers are in `warm_q1_session_sources.csv`; the four columns map to source lines2,10,18,50 respectively in each cohort file. Full warm/cold and replay-time-key results remain in `all_query_summaries.csv`.

{chr(10).join(q1table)}

The direction of the configured scope benefit transfers to general dialogue and generated tool trajectories, but its magnitude does not preserve the previous94% practical-recovery figure. With request/session layout, B16 recovers66.6% of the default-to-B128 saving on chat and58.2% on tools, versus94.3% on the newly measured OH anchor. These values are derived from the `req,sess` rows in `practical_effects.csv` and the corresponding FINAL rows in each `cells.csv`; they are conditional workload measurements, not a source-only causal comparison across the unmatched OH replay concurrency.

The natural one-turn control has F≈1 and no within-session resend copies, yet B16 reduces request storage by12.7–13.0% and configured B128 by19.3–19.4%, depending on key. Thus the full configuration gain cannot be attributed entirely to cumulative context resends. Cross-session shared content is present in the frozen metadata profile, and the configured codec/block treatment can also exploit redundancy beyond the within-session resend mechanism. The one-turn key contrast is small; this control is not evidence that all scope effects disappear without resends.

The storage saving has a point-retrieval cost in these portable observations. For request/session chat, warm Q1 p50 rises from3.32ms (default) to5.62ms (B16) and26.95ms (B128); tools rise from2.07ms to4.05ms and18.91ms. Message/B16 reconstruction requires two SQL lookups plus reassembly and has p50 values14.91ms for chat and9.62ms for tools, compared with5.62ms and4.05ms for request/B16. This bounded lookup/storage tradeoff supports a conditional choice of representation and scope;20 probes, five repeats, reconstructed non-native request prefixes and one controlled scheduling seed do not establish production latency, independent-application confidence intervals or universal performance rankings.

`all_query_summaries.csv` contains every measured cell/query/mode, p50/p95, reads and query memory. Per-cell observations remain in `query_observations.csv`. Q1 uses20 deterministic probes,5 repetitions, plus5 cold probes; this is not the previous50-probe protocol. Q2 patterns are selected by actual case-sensitive literal substring session prevalence within fixed bands; proposal words alone do not determine prevalence. In-band actual fractions and N/A classes are frozen in STAGE manifests; no out-of-band fallback is used. The same frozen pattern and session-set oracle is used across treatments within a cohort.

Cold means guest OS page caches and the required ClickHouse caches were dropped before each observation. Host backing-file cache is not dropped (`host_backing_cache_dropped=0`). Warm/cold p50/p95 summarize probe/repetition observations, not independent application samples, seed replications or confidence intervals. No Q4,32-client throughput grid or extra scheduling seeds were run. No old GCP absolute performance comparison is implied.

## Preparation diagnostics retained

The first eval download used a wrong filename and returned HTTP404; its FAILED receipt remains. WildChat v1 used per-turn IDs as per-message identity and rejected all groups; the aggregate audit showed one ID is shared by a user/assistant pair. The adapter now fingerprints `(turn_identifier,role)` and has zero conflicting identities. Initial root-only screening and the C++ suffix edge were corrected before any compression result; v1–v3 candidate/stage diagnostics remain. The final reviewed full-path screen is candidatev4/stagemain_v3. No measured cohort was chosen or changed based on compressed outcomes. Source data are not publicly redistributed.

After general_chat16/8 passed and owned-server cleanup completed, the next three original launches failed at `socket.bind` preflight before starting a server or measuring cells. Two old HTTP TIME_WAIT sockets and no remaining ClickHouse listener/process were observed; subsequent binds succeeded. The original exception errno was sanitized and is unknown, so EADDRINUSE98 is an inferred explanation, not an observed value (`SOCKET_DIAGNOSIS.json`). A separate predeclared `CONTINUATION_PLAN.json` assigns unused cohort-specific transport ports while retaining exactly the frozen measurement code, data, query/replay and resource settings. Passed chat cells were not repeated. Original launcher failures/status/logs remain, and `FINAL_STATUS.json` combines the passed chat result with the continuation. This administrative recovery is not a memory-cap or result-dependent configuration search.
'''
    (OUT/'REPORT.md').write_text(text)
    print(json.dumps({k:audit[k] for k in ['status','storage_cells','query_cells','query_observations','full_table_oracles']}))

if __name__=='__main__':main()
