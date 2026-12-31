"""H4: why a text index cannot rescue the API view. For every (workload, tag, pattern) of results/eab/rev3/textindex/textindex.csv:
matched rows / bytes in the API view (requests whose context contains a matching message) and in the message view (messages whose
content matches), fraction of rows and of ClickHouse granules (adaptive: <= 8192 rows or ~10 MiB of the row, ORDER BY (sid, turn|ord))
that contain a match, next to the measured latency ratios. Matching = pyarrow match_substring on message content, the same truth
function as rev3_textindex.truth (the engines' answers were verified against it).
-> results/eab/rev3/mechanism/h4_textindex_selectivity.csv"""
import os
import sys

import numpy as np
import pandas as pd
import pyarrow.compute as pc

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES  # noqa: E402
from eab_arrival.mech_scope import Lite  # noqa: E402

M = os.path.join(RES, "mechanism")


def granules(sizes, order):
    """ids of ClickHouse-like granules for rows in key order: new granule when 8192 rows or 10 MiB are reached"""
    gid = np.empty(len(order), dtype=np.int64)
    g = rows = acc = 0
    for k, i in enumerate(order.tolist()):
        if rows and (rows >= 8192 or acc + sizes[i] > (10 << 20)):
            g, rows, acc = g + 1, 0, 0
        gid[i] = g
        rows += 1
        acc += int(sizes[i])
    return gid, g + 1


def main():
    t = pd.read_csv(os.path.join(RES, "textindex", "textindex.csv"))
    pats = t[["workload", "tag", "pattern_kind", "pattern", "answer_sessions"]].drop_duplicates()
    out = []
    for (w, tag), g in pats.groupby(["workload", "tag"]):
        ws = Lite(w, tag)
        content = ws.msg.column("content")
        msid_rank = np.argsort(np.argsort(np.array(ws.sids, dtype=object)))   # sid string order
        # API rows in key order (sid, turn), messages in key order (sid, ord)
        r_order = np.lexsort((ws.req_turn, msid_rank[ws.req_sess]))
        msess = np.repeat(np.arange(len(ws.sids)), ws.n_msg)
        m_order = np.lexsort((ws.msg_ord, msid_rank[msess]))
        mcont = np.array([0 if c is None else len(c.encode("utf-8")) for c in content.to_pylist()])
        gid_r, ng_r = granules(ws.body_len + 120, r_order)
        gid_m, ng_m = granules(mcont + 150, m_order)
        # request x message containment via ords
        for _, p in g.iterrows():
            mm = np.asarray(pc.fill_null(pc.match_substring(content, p.pattern), False).to_numpy(zero_copy_only=False), dtype=bool)
            nm = int(mm.sum())
            req_hit = np.zeros(len(ws.ords), dtype=bool)
            for r, o in enumerate(ws.ords):
                base = ws.moff[ws.req_sess[r]]
                if mm[np.asarray(o, dtype=np.int64) + base].any():
                    req_hit[r] = True
            sess_hit = len(set(ws.req_sess[req_hit].tolist()))
            sess_hit_m = len(set(msess[mm].tolist()))
            tt = t[(t.workload == w) & (t.tag == tag) & (t.pattern == p.pattern)]
            row = dict(workload=w, tag=tag, pattern_kind=p.pattern_kind, pattern=p.pattern, answer_sessions=int(p.answer_sessions),
                       sessions_check_api=sess_hit, sessions_check_msg=sess_hit_m,
                       api_rows=len(ws.ords), msg_rows=len(mc := mm), api_rows_matched=int(req_hit.sum()),
                       msg_rows_matched=nm, api_row_frac=req_hit.mean(), msg_row_frac=mm.mean(),
                       api_bytes_total=int(ws.body_len.sum()), api_bytes_matched=int(ws.body_len[req_hit].sum()),
                       msg_bytes_total=int(mcont.sum()), msg_bytes_matched=int(mcont[mm].sum()),
                       api_gran_total_est=ng_r, api_gran_touched_est=len(set(gid_r[req_hit].tolist())),
                       msg_gran_total_est=ng_m, msg_gran_touched_est=len(set(gid_m[mm].tolist())))
            row["rows_ratio_api_over_msg"] = row["api_rows_matched"] / max(nm, 1)
            row["bytes_ratio_api_over_msg"] = row["api_bytes_matched"] / max(row["msg_bytes_matched"], 1)
            row["api_bytes_frac"] = row["api_bytes_matched"] / row["api_bytes_total"]
            row["msg_bytes_frac"] = row["msg_bytes_matched"] / row["msg_bytes_total"]
            row["api_gran_frac_est"] = row["api_gran_touched_est"] / ng_r
            row["msg_gran_frac_est"] = row["msg_gran_touched_est"] / ng_m
            for eng, var in (("clickhouse", "none"), ("clickhouse", "ngrambf"), ("clickhouse", "text"), ("postgresql", "none"), ("postgresql", "gin_trgm")):
                for v in ("api", "norm"):
                    q = tt[(tt.engine == eng) & (tt.variant == var) & (tt.view == v)]
                    if len(q) and q.p50_ms.notna().any():
                        row[f"p50_{eng}_{var}_{v}"] = float(q.p50_ms.iloc[0])
                        if v == "api" and var in ("ngrambf", "text"):
                            row[f"gran_sel_csv_{eng}_{var}_api"] = f"{q.granules_selected.iloc[0]}/{q.granules_total.iloc[0]}"
                        if v == "norm" and var in ("ngrambf", "text"):
                            row[f"gran_sel_csv_{eng}_{var}_norm"] = f"{q.granules_selected.iloc[0]}/{q.granules_total.iloc[0]}"
            for eng, var in (("clickhouse", "none"), ("clickhouse", "ngrambf"), ("postgresql", "none"), ("postgresql", "gin_trgm")):
                a, n = row.get(f"p50_{eng}_{var}_api"), row.get(f"p50_{eng}_{var}_norm")
                if a and n:
                    row[f"lat_ratio_{eng}_{var}"] = a / n
            out.append(row)
            print(w, tag, p.pattern, {k: (round(v, 3) if isinstance(v, float) else v) for k, v in row.items() if k in
                  ("answer_sessions", "sessions_check_api", "sessions_check_msg", "api_rows_matched", "msg_rows_matched", "api_gran_frac_est", "msg_gran_frac_est")}, flush=True)
    o = pd.DataFrame(out)
    o.to_csv(os.path.join(M, "h4_textindex_selectivity.csv"), index=False)


main()
