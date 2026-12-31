"""candidate Figure: in-scope fraction of re-sent bytes (x) vs stored-bytes inflation vs N = 1 (y); API view.
-> results/eab/rev3/mechanism/fig_scope_vs_inflation.pdf (3.5 in)"""
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES  # noqa: E402

M = os.path.join(RES, "mechanism")
x = pd.read_csv(os.path.join(M, "h1_scope_vs_inflation.csv"))
x = x[x.layout != "postgresql"].dropna(subset=["inscope", "api_inflation_vs_N1"])
col = {"swe_rebench": "#0072B2", "swe_agent": "#E69F00", "studychat": "#009E73", "wildchat": "#CC79A7"}
mk = {"zstd_stream": "o", "parquet": "s", "clickhouse": "^"}
fig, ax = plt.subplots(figsize=(3.5, 2.5))
for (w, l), g in x.groupby(["workload", "layout"]):
    ax.scatter(g.inscope, g.api_inflation_vs_N1, s=9, marker=mk[l], color=col[w], alpha=0.8, linewidths=0,
               label=w if l == "zstd_stream" else None)
ax.set_yscale("log")
ax.set_xlabel("in-scope fraction of re-sent bytes")
ax.set_ylabel("stored bytes / stored bytes at N=1")
ax.set_xlim(-0.03, 1.03)
h = [plt.Line2D([], [], marker=m, ls="", color="gray", label=l) for l, m in mk.items()]
h += [plt.Line2D([], [], marker="o", ls="", color=c, label=w) for w, c in col.items()]
ax.legend(handles=h, fontsize=5.5, ncol=2, frameon=False, loc="upper right")
ax.grid(alpha=0.3, lw=0.4)
ax.tick_params(labelsize=6.5)
for a in (ax.xaxis.label, ax.yaxis.label):
    a.set_size(7)
fig.tight_layout(pad=0.3)
fig.savefig(os.path.join(M, "fig_scope_vs_inflation.pdf"))
print(len(x))
