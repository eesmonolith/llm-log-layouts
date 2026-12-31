"""rev8 item 5: summary of the query evaluation (p50/p95, index sizes, speed-ups). usage: python -I code/eab_rev8/i5_summarize.py"""
import os, glob, pandas as pd, json
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); O = os.path.join(ROOT, "results/eab/rev8/i5_queries"); pd.set_option("display.width", 300); pd.set_option("display.max_rows", 500)
fs = [f for f in sorted(glob.glob(os.path.join(O, "queries_*.csv"))) if not f.endswith("queries_all.csv")]
d = pd.concat([pd.read_csv(f).assign(file=os.path.basename(f)) for f in fs], ignore_index=True); d["window"] = d.tag
d.to_csv(os.path.join(O, "queries_all.csv"), index=False)
ok = d[d.error.isna()] if "error" in d else d
print("rows", len(d), "verified==1:", int((ok.verified == 1).sum()), "verified==0:", int((ok.verified == 0).sum()))
q = ok[ok["query"] == "q2_sub"]
t = q.pivot_table(index=["window", "system", "view", "variant"], columns="pattern_kind", values="p50_ms").round(1)
print(t.to_string())
ix = ok[(ok["query"] == "q2_sub") & (ok.variant != "none")].groupby(["window", "system", "view", "variant"]).agg(index_MB=("index_bytes", lambda x: round(x.max() / 1e6, 2)), build_s=("index_build_s", "max"), table_MB=("table_bytes", lambda x: round(x.min() / 1e6, 2))).reset_index()
ix.to_csv(os.path.join(O, "index_sizes.csv"), index=False); print(ix.to_string())
o = ok[ok["query"].isin(["q1", "q3_session", "q3_day", "q3_role"])].pivot_table(index=["window", "system", "view"], columns="query", values="p50_ms").round(2); o.to_csv(os.path.join(O, "q1_q3_p50.csv")); print(o.to_string())
# speed-up of message view over request view per (window, system, pattern), no index and best index
sp = []
for (w, s), g in q.groupby(["window", "system"]):
    for k in g.pattern_kind.unique():
        def best(view, none_only):
            h = g[(g.view == view) & (g.pattern_kind == k) & g.p50_ms.notna()]
            if none_only: h = h[h.variant == "none"]
            return (h.p50_ms.min(), h.loc[h.p50_ms.idxmin(), "variant"]) if len(h) else (None, None)
        (rn, _), (mn, _) = best("req", True), best("msg", True); (rb, rv), (mb, mv) = best("req", False), best("msg", False)
        sp.append(dict(window=w, system=s, pattern_kind=k, req_none_ms=rn, msg_none_ms=mn, speedup_none=round(rn / mn, 1) if rn and mn else None, req_best_ms=rb, req_best_variant=rv, msg_best_ms=mb, msg_best_variant=mv, speedup_best=round(rb / mb, 1) if rb and mb else None))
pd.DataFrame(sp).to_csv(os.path.join(O, "msg_over_req_speedup.csv"), index=False); print(pd.DataFrame(sp).to_string())
