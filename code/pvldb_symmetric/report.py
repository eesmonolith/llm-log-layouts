"""Publish a local aggregate report after checking counts against the measured grid."""
from pathlib import Path
import csv,json,hashlib,sys
from statistics import median
import argparse
ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'results/pvldb_symmetric/20261227'
names={'v2d0224':'Feb 24','v2d0128':'Jan 28','v2d0503':'May 3','v2d0423':'Apr 23','v2r0125':'Jan 25',
       'v2r0412':'Apr 12','v2r0421':'Apr 21','ohs21':'OH'}
def rows(p):
    with p.open() as f:return list(csv.DictReader(f))
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def verify(out,raw):
    grid=json.loads((out/'GRID_CHECK.json').read_text())
    assert grid['completed']==grid['expected']==24 and not grid['partial']
    for file,hashval in grid['source'].items():assert sha(raw/file)==hashval
    for file,hashval in grid['outputs'].items():assert sha(out/file)==hashval
    for lane in ('lane1','lane2'):
        source=json.loads((raw/lane/'env.json').read_text())
        for file,hashval in source['code_sha256'].items():
            path=ROOT/'code'/('pvldb_symmetric' if file=='measure.py' else 'pvldb_mechanism')/file
            assert sha(path)==hashval
    return grid
def span(rows,k,n=1):
    v=[float(x[k]) for x in rows]
    return f'{min(v):.{n}f}–{max(v):.{n}f}'
def profile(rows,sec,level):
    sh=[x for x in rows if int(x['level'])==level]
    agg=[str(level)]+[span(sh,k) for k in ('net_pp','wide_net_pct','repeat_B_per_request','index_B_per_request','repeat_seq_share_pct')]
    agg.extend(str(sum(float(x[k])>0 for x in sh))+'/8' for k in ('net_B','wide_net_B','repeats_B','repeat_seq_B'))
    return '| '+' | '.join(agg)+' |'
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--out',type=Path,default=BASE)
    ap.add_argument('--source',type=Path,default=BASE)
    a=ap.parse_args()
    out=a.out
    grid=verify(out,a.source)
    g=rows(out/'SYMMETRIC.csv')
    sec=rows(out/'SEQUENCES.csv')
    stages=rows(out/'STAGES.csv')
    med=rows(out/'SUMMARY.csv')
    single,=rows(out/'SINGLE_TURN.csv')
    assert len(g)==24 and len(sec)==48 and len(stages)==72
    for row in g:
        key=(row['sample'],row['level'])
        assert key[0] in names
        # Check net with separate per-stage CSV values and first-only payloads.
        x,y,z=[v for v in stages if (v['sample'],v['level'])==key]
        full,short=[v for v in sec if (v['sample'],v['level'])==key]
        assert [v['stage'] for v in (x,y,z)]==['reset','joined','wide']
        diff=lambda v:int(v['request_B'])-int(v['message_B'])-int(v['request_index_B'])
        assert diff(x)==int(row['net_B'])==int(x['net_B'])
        assert diff(x)-diff(y)==int(row['frame_B'])
        assert diff(y)-diff(z)==int(row['window_B'])
        assert int(full['payload_B'])-int(short['payload_B'])==int(row['repeats_B'])
        assert int(full['sequence_B'])-int(short['sequence_B'])==int(row['repeat_seq_B'])
        assert diff(z)==int(row['repeats_B'])+int(row['other_B'])-int(z['request_index_B'])
    feb,=[x for x in g if x['sample']=='v2d0224' and x['level']=='3']
    assert [int(feb[k]) for k in ('other_B','other_sequence_B','other_literal_B','other_raw_rle_B','other_header_B','other_fixed_B')]==[837496,699563,141383,-6,556,-4000]
    jan,=[x for x in g if x['sample']=='v2r0125' and x['level']=='3']
    assert [int(jan[k]) for k in ('R_frame_B','D_frame_B','I_frame_B','frame_B')]==[0,43195,-995,-42200]
    levels='\n'.join(profile(g,sec,l) for l in (3,9,19))
    l3=[x for x in g if x['level']=='3']
    table='\n'.join('| '+names[x['sample']]+' | '+' | '.join(f"{float(x[k]):.1f}" for k in
        ('frame_pp','window_pp','repeats_pp','other_pp','index_pp','net_pp','repeat_B_per_request','index_B_per_request'))+' |' for x in l3)
    detailed=[]
    for lv in (3,9,19):
        for state in ('all','first'):
            group=[x for x in sec if int(x['level'])==lv and x['occurrences']==state]
            detailed.append('| '+str(lv)+' | '+state+' | '+' | '.join(span(group,k) for k in ('seq_per_request','mean_match_B','seq_B_per_request'))+' |')
    diag='\n'.join(detailed)
    pos=sum(int(x['repeats_B'])>0 for x in g)
    posseq=sum(int(x['repeat_seq_B'])>0 for x in g)
    gt=sum(int(x['repeats_B'])>int(x['wide_request_index_B']) for x in g)
    pseq=sum(float(x['repeat_seq_share_pct'])>50 for x in g)
    text=f"""# Symmetric compression controls on the eight B128 reconstructions

## Findings

Removing later message occurrences from continuous request bodies reduced compressed bytes in {pos}/24 sample–level cells. The sequence sections shrank in {posseq}/24 cells and accounted for over half of the bytes saved in this step in {pseq}/24 cells. The reduction exceeded the corresponding wide request index in {gt}/24 cells. These comparisons describe the repeated-message step only. Encoding and metadata differences remain separate contributors.

| Zstd level | Native cuts, net % | Joined 512, net % | Repeat B/request | Wide index B/request | Sequence share % | Positive native net | Positive wide net | Positive repeat | Positive sequence |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{levels}

Ranges span eight samples. The two net percentages divide by request layout storage in their respective conditions. All other percentages in the decomposition divide by the request layout at the same level with native cuts. Sequence share is the change in bytes of the request body's sequence sections divided by the change in its compressed bytes when later occurrences are omitted.

## Level 3 decomposition

| Sample | Frame pp | Window pp | Repeats pp | Other pp | Index pp | Net % | Repeat B/request | Wide index B/request |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
{table}

The index column charges the entire wide request index. The frame and window columns already include changes in index compression. Use reset_index_B_per_request in [SYMMETRIC.csv](SYMMETRIC.csv) for the original index. Row sums are exact before rounding.

Jan 25 has one request-body frame and the message table has one compact data file containing twelve frames. Joining frames saved 43,195 B in the message table, cost 995 B in the index and saved zero in the request table. The resulting frame term is −42,200 B. On Feb 24, remaining layout differences account for 837,496 B, including +699,563 B in sequence sections, +141,383 B in literal sections, −6 B in raw or run-length blocks, +556 B in headers and −4,000 B in fixed charges. These terms compare the shortened arrays plus retained request fields with the physical message columns. Their sum combines field selection and serialization.

For a separate single-turn replay, gross savings of {float(single['gross_per_request']):.2f} B/request fell below the original index charge of {float(single['index_per_request']):.2f} B/request. The net was {float(single['net_per_request']):.2f} B/request, from {int(single['requests']):,} requests. This is a historical level 3 B128 control. The eight-sample sweep excludes this replay. See [SINGLE_TURN.csv](SINGLE_TURN.csv).

## Request-body sequence diagnostics

| Level | Occurrences | Sequences/request | Mean matched bytes/sequence | Sequence section B/request |
|---|---|---:|---:|---:|
{diag}

Each entry is a range across the samples. All counts use one continuous frame per request-body file with a 512 MiB window cap. The first-only rows retain the first occurrence of each ordinal in its session and preserve empty arrays for requests without new messages. The request count stays fixed. Mean match length is the total decoded matched bytes divided by the number of sequences. A sequence section includes count and coding tables as well as instructions. [SEQUENCES.csv](SEQUENCES.csv) gives all 48 rows.

## Protocol

We used only the [S9](../../pvldb_mechanism/20261227/native_eight/REPORT.md) reconstructions. Exgentic stages respect logged call-end times, and OpenHands uses action creation after the response. Date selection and assignment use UTC. These timestamps describe released events. The final parts are sorted by session after merging. Reconstruction is conditional on the archived totals, with intermediate merges inferred for Jan 28. The 24 rebuilt parts agree with historical stored and uncompressed size targets. No original part hashes survive.

We held each nonempty physical data file's decoded bytes and order fixed and applied the same two changes to the request table R, message table D and request index I. The initial state A re-encodes the original frame cuts at a 128 MiB window cap. J joins frames within each physical file with the same window cap. W raises the cap to 512 MiB. This never concatenates separate column files. In compact parts the data file may span multiple columns. All steps use one-shot libzstd 1.5.7 with long-distance matching enabled, one thread per encoder, and level 3, 9 or 19. Zstd may choose a smaller effective window for short inputs. The compression level can change parser behavior even when previous copies are reachable.

For each state define S = R − D − I. The frame and window contributions are S(A) − S(J) and S(J) − S(W). They measure the difference in how the layouts respond to greater compression scope. A negative frame term means the message layout benefits more from joining frames. Let F be R(W) after replacing only its request body by the first-only stream at the same setting. The identity in integer bytes is

    S(A) = [S(A) − S(J)] + [S(J) − S(W)] + [R(W) − F] + [F − D(W)] − I(W).

The last three terms measure later occurrences, remaining layout differences and the index charge. We retain the original ClickHouse block envelopes, marks, primary indexes and other metadata costs in all states. Level 3 at native cuts reproduces all 376 original reconstructed Zstd frames byte for byte. Levels 9 and 19, joined streams, widened streams and shortened arrays are offline controls. No query performance or deployable ClickHouse table sizes were measured for these variants. These contributions depend on intervention order. S9's six-order check pertains to the request-body intervention only. Its earlier frame, window, other and index terms use different controls.

## Reproduction and verification

The private S9 reconstruction files and pinned public-input stages remain in the workspace. No serialized source records appear here. The run requires Python 3.11 with PyArrow, the S9 scripts and the Homebrew libzstd installation on Apple Silicon. From the project root, choose a fresh output directory in results. The two lanes can run sequentially. Per-lane environment records list versions and code digests. We performed one deterministic byte-count sweep and repeated the Jan 25 control three times after the initial run at all levels. All nine repeat records matched their reference bytes and component counts exactly. Wall times in progress logs serve only to monitor the jobs. The eight samples are reused across levels and cannot be treated as 24 independent samples.

~~~sh
d=results/pvldb_symmetric/new_run
mkdir -p "$d"
python3.11 -I -B code/pvldb_symmetric/measure.py "$d/lane1" v2r0125 v2d0128 v2d0503 v2d0423
python3.11 -I -B code/pvldb_symmetric/measure.py "$d/lane2" v2r0412 v2r0421 v2d0224 ohs21
for i in 1 2 3; do
    python3.11 -I -B code/pvldb_symmetric/measure.py "$d/check$i" v2r0125
done
python3.11 -I -B code/pvldb_symmetric/summarize_grid.py "$d" --source "$d"
python3.11 -I -B code/pvldb_symmetric/check_l3.py --compare "$d/SYMMETRIC.csv"
python3.11 -I -B code/pvldb_symmetric/report.py --out "$d" --source "$d"
python3.11 -I -B code/pvldb_symmetric/validate.py --out "$d" --source "$d"
~~~

Each encoder output is decoded and compared with its input, including length. All decoded data-file SHA-256 values and the shortened body SHA-256 values match the corresponding S9 streams. S9 verified the reconstruction of 83,279 requests against their source digests. [STAGES.csv](STAGES.csv) records 72 sample–level–stage rows. [GRID_CHECK.json](GRID_CHECK.json) identifies the 24 cells and every aggregate CSV by digest. [SUMMARY.csv](SUMMARY.csv) records the ranges and sample medians.
"""
    with (out/'REPORT.md').open('x') as f:f.write(text)
    print('Verified',grid['completed'],'sample-level cells')
if __name__=='__main__':main()
