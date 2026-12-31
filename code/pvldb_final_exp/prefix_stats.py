"""W8 structural stats: for every request, parent = latest earlier request (same session, smaller turn) whose ordinal array is a prefix of this request's array.
Output results/pvldb_final_exp/w8_prefix_structure.csv (aggregates) and processed/pvldb_final_exp/delta_{tag}.parquet (sid, turn, parent, depth, parent_len) used by the delta loader."""
import os, sys, json, collections, statistics as st
import pyarrow.parquet as pq, pyarrow as pa, csv
import common_fx as F
def compute(tag):
    d = os.path.join(F.REPO, "processed", "eab", F.H.WINDOWS[tag], tag) + "/"
    t = pq.read_table(d + "requests.parquet", columns=["sid", "turn", "ords"]).to_pydict()
    by = collections.defaultdict(list)
    for i, (s, tn) in enumerate(zip(t["sid"], t["turn"])): by[s].append((tn, i))
    rows = []; tot_ords = 0
    for s, lst in by.items():
        lst.sort(); depth = {}
        for k, (tn, i) in enumerate(lst):
            o = t["ords"][i]; tot_ords += len(o); par = -1; plen = 0
            for tn2, j in reversed(lst[:k]):
                o2 = t["ords"][j]
                if len(o2) <= len(o) and o[:len(o2)] == o2: par, plen = tn2, len(o2); break
            depth[tn] = 0 if par < 0 else depth[par] + 1
            rows.append((s, tn, par, depth[tn], plen, len(o)))
    return rows, tot_ords, by
def main():
    out = []
    for tag in ("v2r0421", "ohs21"):
        rows, tot_ords, by = compute(tag)
        pq.write_table(pa.table({"sid": [r[0] for r in rows], "turn": [r[1] for r in rows], "parent": [r[2] for r in rows], "depth": [r[3] for r in rows], "parent_len": [r[4] for r in rows], "n_ords": [r[5] for r in rows]}), os.path.join(F.WORK, f"delta_{tag}.parquet"))
        n = len(rows); roots = sum(1 for r in rows if r[2] < 0); firsts = len(by); suf = [r[5] - r[4] for r in rows]; dep = [r[3] for r in rows]; lens = [r[5] for r in rows]
        nmsg = pq.read_table(os.path.join(F.REPO, "processed", "eab", F.H.WINDOWS[tag], tag, "messages.parquet"), columns=["sid"]).num_rows
        out.append(dict(log=F.TAGS[tag], requests=n, sessions=firsts, roots_without_parent=roots, roots_beyond_first_turn=roots - firsts, parent_is_previous_turn=sum(1 for r in rows if r[2] >= 0 and r[1] - r[2] == 1) if False else "",
                        depth_mean=round(st.mean(dep), 2), depth_p50=st.median(dep), depth_max=max(dep), requests_per_session_mean=round(n / firsts, 2), requests_per_session_max=max(len(v) for v in by.values()),
                        ords_per_request_mean=round(st.mean(lens), 2), ords_per_request_max=max(lens), index_ordinals_total=tot_ords, unique_messages=nmsg, suffix_len_mean=round(st.mean(suf), 3), suffix_len_total=sum(suf),
                        index_ordinals_over_unique_messages=round(tot_ords / nmsg, 2), suffix_total_over_unique_messages=round(sum(suf) / nmsg, 3)))
        print(out[-1], flush=True)
    with open(os.path.join(F.OUT, "w8_prefix_structure.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)
main()
