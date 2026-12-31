"""rev8 item 6: summaries of Langfuse-schema bytes (vs rev7 session-keyed CH tables) and PG pglz vs lz4. usage: python -I code/eab_rev8/i6_summarize.py"""
import os, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R = os.path.join(ROOT, "results/eab"); O = os.path.join(R, "rev8/i6_pg_lz4_langfuse")
pd.set_option("display.width", 250)
M = pd.read_csv(os.path.join(R, "rev7/matrix_all.csv"))
def m(t, view, o, l): return float(M[(M.tag == t) & (M.view == view) & (M.order == o) & (M.layout == l)].MB.iloc[0])
if os.path.exists(os.path.join(O, "langfuse_bytes.csv")):
    d = pd.read_csv(os.path.join(O, "langfuse_bytes.csv")); rows = []
    for (tag, schema, order), g in d.groupby(["tag", "schema", "order"]):
        s = g.set_index("state"); r = dict(tag=tag, schema=schema, order=order, rows_ok=int(s.loc["final", "rows_in_parts"] == s.loc["final", "rows_inserted"]), premerge_MB=s.loc["premerge", "bytes"] / 1e6, merged_MB=s.loc["merged", "bytes"] / 1e6, final_MB=s.loc["final", "bytes"] / 1e6,
                  parts_premerge=int(s.loc["premerge", "parts"]), skip_index_MB_final=float(s.loc["final", "skip_index_bytes_final"] or 0) / 1e6, server_tz=s.loc["final", "server_tz"])
        o = "bulk" if order == "bulk" else "real"
        r["ref_CH_sess_FINAL_req_MB_rev7"] = m(tag, "req", o, "CH session key, OPTIMIZE FINAL"); r["ref_zstd_default_req_MB_rev7"] = m(tag, "req", o, "zstd-3 default (2 MiB)"); r["ref_zstd_long27_req_MB_rev7"] = m(tag, "req", o, "zstd-3 long27")
        r["ref_CH_sess_FINAL_msg_MB_rev7"] = m(tag, "msg", o, "CH session key, OPTIMIZE FINAL")
        r["final_over_CH_sess_req"] = r["final_MB"] / r["ref_CH_sess_FINAL_req_MB_rev7"]; r["final_over_CH_sess_msg"] = r["final_MB"] / r["ref_CH_sess_FINAL_msg_MB_rev7"]; r["final_over_zstd_default_req"] = r["final_MB"] / r["ref_zstd_default_req_MB_rev7"]
        r["final_excl_skip_index_MB"] = r["final_MB"] - r["skip_index_MB_final"]; rows.append(r)
    o = pd.DataFrame(rows).round(3); o.to_csv(os.path.join(O, "langfuse_summary.csv"), index=False); print(o[["tag", "schema", "order", "rows_ok", "premerge_MB", "merged_MB", "final_MB", "skip_index_MB_final", "final_over_CH_sess_req", "final_over_CH_sess_msg"]].to_string())
    # order sensitivity (final real / final bulk)
    p = o.pivot_table(index=["tag", "schema"], columns="order", values="final_MB"); p["real_over_bulk"] = (p["real"] / p["bulk"]).round(3); print(p.round(2).to_string())
if os.path.exists(os.path.join(O, "pg_lz4_bytes.csv")):
    d = pd.read_csv(os.path.join(O, "pg_lz4_bytes.csv")); p = d.pivot_table(index=["tag", "view"], columns="codec", values=["total_bytes", "build_s"]); p.columns = [f"{a}_{b}" for a, b in p.columns]
    p["lz4_over_pglz_bytes"] = (p["total_bytes_lz4"] / p["total_bytes_pglz"]).round(3); p = p.reset_index(); p.to_csv(os.path.join(O, "pg_lz4_summary.csv"), index=False); print(p.to_string())
