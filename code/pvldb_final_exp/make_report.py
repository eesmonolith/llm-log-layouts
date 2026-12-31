"""Builds the table blocks of results/pvldb_final_exp/REPORT.md from the aggregate CSVs (no hand-copied numbers). Prints markdown to stdout; REPORT.md = header text + these blocks."""
import csv, os, sys
OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "results", "pvldb_final_exp")
def rd(n):
    p = os.path.join(OUT, n); return list(csv.DictReader(open(p))) if os.path.exists(p) else []
def md(headers, rows):
    s = "| " + " | ".join(headers) + " |\n|" + "---|" * len(headers) + "\n"
    for r in rows: s += "| " + " | ".join(str(x) for x in r) + " |\n"
    return s
def g(rows, **kw): return [r for r in rows if all(r.get(k) == v for k, v in kw.items())]
def one(rows, **kw):
    x = g(rows, **kw); return x[0] if x else None
def fm(x, d=1):
    try: return f"{float(x):,.{d}f}"
    except Exception: return "n/a"
SET = ["Default", "B16", "B128"]; sec = sys.argv[1]
if sec == "w10":
    by = rd("w10_bytes.csv"); q1 = rd("w10_q1.csv"); out = ""
    rows = []
    for lg in "BA":
        for s in SET:
            r = {l: one(by, log=lg, setting=s, layout=l) for l in ("req", "typ", "msg", "dlt")}
            if not any(r.values()): continue
            rows.append([lg, s] + [fm(int(r[l]["bytes"]) / 1e6, 2) if r[l] else "not built (error 241)" for l in ("req", "typ", "msg")] + [fm(float(r["typ"]["ratio_to_req"]), 3) if r["typ"] else "", fm(float(r["req"]["bytes"]) / float(r["msg"]["bytes"]), 2) if r["req"] else "", fm(float(r["typ"]["bytes"]) / float(r["msg"]["bytes"]), 2) if r["typ"] else ""])
    out += "**Stored bytes (MB, fully merged)**\n\n" + md(["log", "setting", "request (JSON string)", "typed request", "message (arr_msg+arr_req)", "typed/request", "request/message", "typed/message"], rows) + "\n"
    rows = []
    for lg in "BA":
        for s in SET:
            for v in ("req_py", "typ_py", "typ_sql", "msg_py"):
                r = one(q1, log=lg, setting=s, variant=v)
                if r: rows.append([lg, s, v, fm(r["mean_ms"], 2), fm(r["p50_ms"], 2), fm(r["p95_ms"], 2)])
    out += "**Q1 (50 targets x 5 reps x 3 runs; median over runs of per-run mean/p50/p95, ms)**\n\n" + md(["log", "setting", "variant", "mean", "p50", "p95"], rows) + "\n"
    for lg, fn, note in (("B", "w10_q2.csv", "default block size, 6 threads"), ("A", "w10_q2_bs256_rs.csv", "max_block_size=256, 6 threads, fresh server per layout (6 threads/default block size gave error 241 on request and typed tables)")):
        q2 = rd(fn); rows = []
        for s in SET:
            for kl in ("common", "medium", "rare"):
                r = {l: one(q2, log=lg, setting=s, layout=l, klass=kl, scope="all") for l in ("req", "typ", "msg")}
                if not any(r.values()): continue
                rows.append([s, kl] + [f"{fm(r[l]['mean_ms'], 1)} / {fm(r[l]['p50_ms'], 1)} / {fm(r[l]['p95_ms'], 1)}" if r[l] else "n/a" for l in ("req", "typ", "msg")] + [fm(float(r["req"]["mean_ms"]) / float(r["typ"]["mean_ms"]), 1) if r["req"] and r["typ"] else "", fm(float(r["typ"]["mean_ms"]) / float(r["msg"]["mean_ms"]), 1) if r["typ"] and r["msg"] else ""])
        out += f"**Q2 on log {lg} ({note}); mean / p50 / p95 ms, 3 literals x 5 reps x 3 runs pooled per class**\n\n" + md(["setting", "class", "request", "typed", "message", "request/typed", "typed/message"], rows) + "\n"
    for lg, fn in (("B", "w10_qstar.csv"), ("A", "w10_qstar_bs256_rs.csv")):
        qs = rd(fn); rows = []
        for s in SET:
            for X, Y in (("req_py", "msg_py"), ("typ_py", "msg_py"), ("typ_sql", "msg_py")):
                for kl in ("common", "rare"):
                    r = one(qs, log=lg, setting=s, X=X, Y=Y, klass=kl, scope="all")
                    if r: rows.append([s, f"{X} vs {Y}", kl, r["status"], fm(r["a_ms"], 2), fm(r["b_ms"], 1), fm(r["qstar_pct"], 2) if r["qstar_pct"] else "-"])
        out += f"**Serial break-even q* = a/(a+b) on log {lg} (Eq. 1-2; a = Q1 extra of Y over X, b = Q2 saving; literal-pooled means; 'Y_dominates' = X has no Q1 advantage)**\n\n" + md(["setting", "pair (X vs Y)", "pattern", "status", "a ms", "b ms", "q* %"], rows) + "\n"
    print(out)
if sec == "w7":
    by = rd("raw/w7_bytes.csv"); out = ""
    out += "**Stored bytes (Parquet files / native .duckdb files; message = messages + request index)**\n\n" + md(["log", "config", "request MB", "message MB", "index MB", "request/(message+index)"], [[r["log"], r["config"], fm(int(r["request_B"]) / 1e6, 2), fm(int(r["message_B"]) / 1e6, 2), fm(int(r["index_B"]) / 1e6, 3), r["req_over_msg"]] for r in by]) + "\n"
    q1 = rd("w7_q1.csv"); rows = []
    for lg in "BA":
        for cfg in ("pq_z1", "pq_z3", "pq_z19", "pq_z3_rg1k", "native", "native_zstd"):
            a, b = one(q1, log=lg, config=cfg, layout="req"), one(q1, log=lg, config=cfg, layout="msg")
            if a and b: rows.append([lg, cfg, f"{fm(a['mean_ms'], 2)} / {fm(a['p50_ms'], 2)} / {fm(a['p95_ms'], 2)}", f"{fm(b['mean_ms'], 2)} / {fm(b['p50_ms'], 2)} / {fm(b['p95_ms'], 2)}"])
    out += "**DuckDB Q1 mean / p50 / p95 ms (in-process, no HTTP)**\n\n" + md(["log", "config", "request", "message"], rows) + "\n"
    q2 = rd("w7_q2.csv"); rows = []
    for lg in "BA":
        for cfg in ("pq_z1", "pq_z3", "pq_z19", "pq_z3_rg1k", "native", "native_zstd"):
            for kl in ("common", "rare"):
                a, b = one(q2, log=lg, config=cfg, layout="req", klass=kl, scope="all"), one(q2, log=lg, config=cfg, layout="msg", klass=kl, scope="all")
                if a and b: rows.append([lg, cfg, kl, f"{fm(a['mean_ms'], 1)} / {fm(a['p50_ms'], 1)} / {fm(a['p95_ms'], 1)}", f"{fm(b['mean_ms'], 1)} / {fm(b['p50_ms'], 1)} / {fm(b['p95_ms'], 1)}", fm(float(a["mean_ms"]) / float(b["mean_ms"]), 1)])
    out += "**DuckDB Q2 mean / p50 / p95 ms (3 literals x 5 reps x 3 runs pooled per class)**\n\n" + md(["log", "config", "pattern", "request", "message", "request/message"], rows) + "\n"
    qs = rd("w7_qstar.csv"); rows = []
    for lg in "BA":
        for cfg in ("pq_z1", "pq_z3", "pq_z19", "pq_z3_rg1k", "native", "native_zstd"):
            for kl in ("common", "rare"):
                r = one(qs, log=lg, config=cfg, klass=kl, scope="all")
                if r: rows.append([lg, cfg, kl, r["status"], fm(r["a_ms"], 2), fm(r["b_ms"], 1), fm(r["qstar_pct"], 2) if r["qstar_pct"] else "-"])
    out += "**DuckDB serial break-even (a = Q1_msg - Q1_req, b = Q2_req - Q2_msg)**\n\n" + md(["log", "config", "pattern", "status", "a ms", "b ms", "q* %"], rows) + "\n"
    ex = rd("w7_apr12_explain.csv")
    out += "**Apr 12 / ohs21 level-1 diagnosis (request body column)**\n\n" + md(["log", "probe", "bytes"], [[r["log"], r["probe"], f"{int(r['file_bytes']):,}"] for r in ex if r["log"] in ("v2r0412", "ohs21") and ("duckdb" in r["probe"] or "chunkall" in r["probe"] or "chunk8" in r["probe"])]) + "\n"
    print(out)
if sec == "w8":
    out = ""
    ps = rd("w8_prefix_structure.csv")
    out += "**Prefix structure of the logs**\n\n" + md(["log", "requests", "sessions", "requests with no prefix parent", "of which after first turn", "mean depth", "max depth", "ords per request (mean)", "index ordinals / unique messages", "suffix messages / unique messages"], [[r["log"], r["requests"], r["sessions"], r["roots_without_parent"], r["roots_beyond_first_turn"], r["depth_mean"], r["depth_max"], r["ords_per_request_mean"], r["index_ordinals_over_unique_messages"], r["suffix_total_over_unique_messages"]] for r in ps]) + "\n"
    by = rd("w10_bytes.csv"); rows = []
    for lg in "BA":
        for s in SET:
            r = {l: one(by, log=lg, setting=s, layout=l) for l in ("req", "msg", "dlt")}
            if r["dlt"]: rows.append([lg, s] + [fm(int(r[l]["bytes"]) / 1e6, 2) if r[l] else "n/a" for l in ("req", "msg", "dlt")] + [fm(float(r["dlt"]["bytes"]) / float(r["req"]["bytes"]), 3) if r["req"] else "n/a", fm(float(r["dlt"]["bytes"]) / float(r["msg"]["bytes"]), 3)])
    out += "**Stored bytes (MB)**\n\n" + md(["log", "setting", "request", "message", "prefix-delta", "delta/request", "delta/message"], rows) + "\n"
    q1 = rd("w8_q1_paper50.csv"); rows = []
    for lg in "BA":
        for s in SET:
            for v in ("req_py", "msg_py", "dlt_iter", "dlt_range"):
                r = one(q1, log=lg, setting=s, variant=v)
                if r: rows.append([lg, s, v, fm(r["mean_ms"], 2), fm(r["p50_ms"], 2), fm(r["p95_ms"], 2)])
    out += "**Q1 on the paper's 50 targets (x5 reps x 3 runs), ms**\n\n" + md(["log", "setting", "variant", "mean", "p50", "p95"], rows) + "\n"
    dq = rd("w8_q1_by_depth.csv"); rows = []
    for lg in "BA":
        for s in ("B16",):
            depths = sorted({int(r["depth"]) for r in dq if r["log"] == lg and r["setting"] == s})
            for d in depths:
                row = [lg, s, d]
                for v in ("req_py", "msg_py", "dlt_iter", "dlt_range"):
                    r = one(dq, log=lg, setting=s, variant=v, depth=str(d)); row.append(f"{fm(r['p50_ms'], 1)} / {fm(r['p95_ms'], 1)}" if r else "n/a")
                rows.append(row)
    out += "**Q1 vs chain depth at B16 (depth-stratified targets, up to 10 per depth, 5 reps x 3 runs), p50 / p95 ms**\n\n" + md(["log", "setting", "depth", "request", "message", "delta iterative", "delta range"], rows) + "\n"
    q2 = rd("w8_q2.csv"); rows = []
    for lg in "BA":
        for s in SET:
            for kl in ("common", "medium", "rare"):
                r = one(q2, log=lg, setting=s, klass=kl, scope="all")
                if r: rows.append([lg, s, kl, fm(r["mean_ms"], 1), fm(r["p50_ms"], 1), fm(r["p95_ms"], 1)])
    out += "**Q2 on the prefix-delta table (mean / p50 / p95 ms)**\n\n" + md(["log", "setting", "pattern", "mean", "p50", "p95"], rows) + "\n"
    ig = rd("w8_index_growth_by_T.csv")
    if ig: out += "**Request-index ordinals per unique message by session length**\n\n" + md(["log", "requests/session", "sessions", "mean T", "index ordinals/session", "unique messages/session", "ordinals/unique message"], [[r["log"], r["requests_per_session"], r["sessions"], r["mean_T"], r["index_ordinals_per_session"], r["unique_messages_per_session"], r["ordinals_per_unique_message"]] for r in ig]) + "\n"
    ist = rd("w8_index_storage.csv")
    if ist: out += "**Stored bytes of the message layout's index (arr_req)**\n\n" + md(["log", "setting", "arr_msg MB", "arr_req MB", "ords column (compressed) MB", "arr_req share"], [[r["log"], r["setting"], fm(int(r["arr_msg_bytes"]) / 1e6, 2), fm(int(r["arr_req_bytes"]) / 1e6, 2), fm(int(r["arr_req_ords_compressed"]) / 1e6, 2), r["index_share_of_message_layout"]] for r in ist]) + "\n"
    print(out)
