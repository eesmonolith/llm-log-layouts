"""W8: growth of the message layout's request index (arr_req.ords: one ordinal per message of every request, O(t) per request, O(T^2) per session).
(a) structural, from requests.parquet: per session with T requests, total index ordinals vs unique messages, binned by T. (b) stored bytes of arr_msg / arr_req / arr_req.ords per setting from the ClickHouse tables built for W10.
Outputs results/pvldb_final_exp/w8_index_growth_by_T.csv and w8_index_storage.csv."""
import os, csv, collections, statistics as st
import pyarrow.parquet as pq
import common_fx as F
H = F.H
rows = []
for tag in ("v2r0421", "ohs21"):
    d = os.path.join(F.REPO, "processed", "eab", H.WINDOWS[tag], tag) + "/"
    t = pq.read_table(d + "requests.parquet", columns=["sid", "ords"]).to_pydict(); m = pq.read_table(d + "messages.parquet", columns=["sid"]).column("sid").to_pylist()
    nmsg = collections.Counter(m); tot = collections.defaultdict(int); T = collections.Counter()
    for s, o in zip(t["sid"], t["ords"]): tot[s] += len(o); T[s] += 1
    bins = [(1, 5), (6, 15), (16, 30), (31, 60), (61, 1000)]
    for lo, hi in bins:
        ss = [s for s in T if lo <= T[s] <= hi]
        if not ss: continue
        rows.append(dict(log=F.TAGS[tag], requests_per_session=f"{lo}-{hi}" if hi < 1000 else f"{lo}+", sessions=len(ss), mean_T=round(st.mean(T[s] for s in ss), 1), index_ordinals_per_session=round(st.mean(tot[s] for s in ss), 1),
                         unique_messages_per_session=round(st.mean(nmsg[s] for s in ss), 1), ordinals_per_unique_message=round(sum(tot[s] for s in ss) / sum(nmsg[s] for s in ss), 2)))
with open(os.path.join(F.OUT, "w8_index_growth_by_T.csv"), "w", newline="") as f: w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
H.start(); c = H.chc(); out = []
for tag in ("v2r0421", "ohs21"):
    for s in ("Default", "B16", "B128"):
        db = F.dbn(tag, s, "msg")
        if not int(c.command(f"select count() from system.tables where database='{db}'")): continue
        pb = {r[0]: (r[1], r[2]) for r in c.query(f"select table, sum(bytes_on_disk), sum(data_uncompressed_bytes) from system.parts where active and database='{db}' group by table").result_rows}
        oc = c.query(f"select sum(data_compressed_bytes), sum(data_uncompressed_bytes) from system.parts_columns where active and database='{db}' and table='arr_req' and column='ords'").result_rows[0]
        out.append(dict(log=F.TAGS[tag], setting=s, arr_msg_bytes=pb["arr_msg"][0], arr_req_bytes=pb["arr_req"][0], arr_req_ords_compressed=int(oc[0]), arr_req_ords_uncompressed=int(oc[1]), index_share_of_message_layout=round(pb["arr_req"][0] / (pb["arr_msg"][0] + pb["arr_req"][0]), 3)))
with open(os.path.join(F.OUT, "w8_index_storage.csv"), "w", newline="") as f: w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)
print(out)
