"""rev7 figures (matplotlib, 3.5 in wide, vector PDF, colorblind-safe Okabe-Ito palette):
 fig_partbuf.pdf   stored bytes of the partitioned ingest buffer vs K (top) and vs buffer memory K*F_b (bottom), zstd default window, relative to the bulk (session-grouped) single stream of the same window;
                   measured (solid) and one-pass model (dashed), F_b = 16 MiB, unsorted and sorted flush.
 fig_compaction.pdf  bytes on disk over arrival time for sorted-compaction intervals T (Parquet 16 MiB files)
usage: python -I code/eab_rev7/plot_rev7.py"""
import csv, glob, os
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); OUT = os.path.join(ROOT, "results/eab/rev7/figs"); os.makedirs(OUT, exist_ok=True)
plt.rcParams.update({"font.size": 7, "axes.labelsize": 7, "legend.fontsize": 5.5, "xtick.labelsize": 6.5, "ytick.labelsize": 6.5, "pdf.fonttype": 42, "lines.linewidth": 1.0, "lines.markersize": 3})
PAL = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00", "#56B4E9", "#000000"]
def load(f): return list(csv.DictReader(open(f)))
# ---- partitioned buffer
runs = {os.path.basename(os.path.dirname(f)): load(f) for f in sorted(glob.glob(os.path.join(ROOT, "results/eab/rev7/partbuf/*/partbuf.csv")))}
if runs:
    fig, ax = plt.subplots(2, 1, figsize=(3.5, 4.2))
    for i, (name, R) in enumerate(runs.items()):
        ref = [r for r in R if r["backend"] == "zstd" and r["config"] == "default" and r["view_order"] == "bulk"]
        if not ref: continue
        ref = float(ref[0]["bytes"]); lab = name.replace("exgentic_", "").replace("openhands_", "").replace("swe_agent_full3g_r4", "GHCP replay").replace("_real", "")
        for srt, ls, mk in ((0, "-", "o"), (1, ":", "s")):
            S = sorted([r for r in R if r["backend"] == "zstd" and r["config"] == "default" and r["view_order"] == "arrival" and r["Fb_MiB"] == "16" and int(r["sort"]) == srt], key=lambda r: int(r["K"]))
            if not S: continue
            ks = [int(r["K"]) for r in S]
            ax[0].plot(ks, [float(r["bytes"]) / ref for r in S], ls=ls, marker=mk, color=PAL[i % 7], label=f"{lab}" + (" sorted flush" if srt else ""))
            ax[1].plot([int(r["K"]) * 16 for r in S], [float(r["bytes"]) / ref for r in S], ls=ls, marker=mk, color=PAL[i % 7])
            if srt == 0: ax[0].plot(ks, [float(r["pred_ratio"]) * 1.0 for r in S], ls="--", color=PAL[i % 7], alpha=.6)
    for a_, xl in zip(ax, ("partitions K (F_b = 16 MiB)", "buffer memory K x F_b (MiB)")):
        a_.set_xscale("log"); a_.set_yscale("log"); a_.set_xlabel(xl); a_.set_ylabel("stored bytes / bulk stream"); a_.axhline(1, color="grey", lw=.5); a_.grid(alpha=.3, lw=.3)
    ax[0].legend(ncol=1, frameon=False); fig.tight_layout(); fig.savefig(os.path.join(OUT, "fig_partbuf.pdf")); plt.close(fig)
# ---- compaction
S = sorted(glob.glob(os.path.join(ROOT, "results/eab/rev7/compaction/*/series.csv")))
if S:
    fig, axs = plt.subplots(len(S), 1, figsize=(3.5, 1.9 * len(S)), squeeze=False)
    for a_, f in zip(axs[:, 0], S):
        R = load(f); name = f.split("/")[-2].replace("exgentic_", "")
        keys = []
        for r in R:
            k = (int(r["T_min"]), r["policy"])
            if k not in keys: keys.append(k)
        for j, k in enumerate(keys):
            X = [r for r in R if (int(r["T_min"]), r["policy"]) == k]
            a_.step([float(r["t_min"]) for r in X], [float(r["live_bytes"]) / 1e6 for r in X], where="post", color=PAL[j % 7], label="never" if k[0] == 0 else f"T={k[0]} min {k[1][:4]}")
        a_.set_yscale("log"); a_.set_xlabel("arrival time (min)"); a_.set_ylabel("bytes on disk (MB)"); a_.set_title(name, fontsize=7); a_.grid(alpha=.3, lw=.3); a_.legend(frameon=False, ncol=2)
    fig.tight_layout(); fig.savefig(os.path.join(OUT, "fig_compaction.pdf")); plt.close(fig)
print("figs in", OUT)
