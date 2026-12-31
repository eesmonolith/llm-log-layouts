"""Arrival-process statistics of traces without session or prefix linkage (Azure LLM inference 2023/2024). usage: python -I code/eab_rev5/arrival_only_stats.py
Per trace: requests, span, request rate, input tokens per request, bytes/s at b = 4 B/token, seconds of traffic that fit in a 2 MiB / 128 MiB scope,
inter-arrival coefficient of variation, peak-to-mean ratio of per-minute request counts. Writes results/eab/rev5/trace_scope/arrival_only_stats.csv.
No copy distance can be computed (no linkage): these rows do not give an in-scope fraction."""
import os as _os
import csv, os
import numpy as np, pyarrow.csv as pc, pyarrow as pa
DS = _os.environ.get("EAB_DATA", "data") + "/"
OUT = _os.environ.get("EAB_ROOT", ".") + "/results/eab/rev5/trace_scope/arrival_only_stats.csv"
files = [("azure_2023_code", DS + "AzureLLMInference2023/data/AzureLLMInferenceTrace_code.csv"), ("azure_2023_conv", DS + "AzureLLMInference2023/data/AzureLLMInferenceTrace_conv.csv"),
         ("azure_2024_code_1week", DS + "external_traces/azure_llm_2024/AzureLLMInferenceTrace_code_1week.csv"), ("azure_2024_conv_1week", DS + "external_traces/azure_llm_2024/AzureLLMInferenceTrace_conv_1week.csv")]
rows = []
for nm, f in files:
    t = pc.read_csv(f, convert_options=pc.ConvertOptions(column_types={"TIMESTAMP": pa.string()}))
    import pyarrow.compute as pcm
    s26 = pcm.utf8_slice_codeunits(pcm.replace_substring_regex(t.column("TIMESTAMP"), r"\+00:00$", ""), 0, 26)          # 'YYYY-MM-DD HH:MM:SS.ffffff' (UTC; 2023 files carry 7 fractional digits, 2024 files '+00:00')
    ts = pcm.cast(pcm.replace_substring(s26, " ", "T"), pa.timestamp("us")).cast(pa.int64()).to_numpy() / 1e6
    ctx = t.column("ContextTokens").to_numpy()
    o = np.argsort(ts, kind="stable"); ts = ts[o]; ctx = ctx[o]
    span = ts[-1] - ts[0]; gaps = np.diff(ts)
    per_min = np.bincount(((ts - ts[0]) // 60).astype(np.int64))
    bps = ctx.sum() * 4 / span
    rows.append(dict(trace=nm, requests=len(ts), span_h=round(span / 3600, 2), req_per_s=round(len(ts) / span, 3), mean_ctx_tokens=round(ctx.mean(), 1),
                     MB_per_s_b4=round(bps / 1e6, 3), fill_s_2MiB=round((2 << 20) / bps, 2), fill_s_128MiB=round((128 << 20) / bps, 1),
                     interarrival_cv=round(gaps.std() / gaps.mean(), 2), peak_over_mean_per_min=round(per_min.max() / per_min.mean(), 2)))
    print(rows[-1], flush=True)
with open(OUT, "w", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0].keys())); w.writeheader(); w.writerows(rows)
