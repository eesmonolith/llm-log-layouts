"""Copy-scope model of stored bytes (task 3).

For a serialized stream X with repetition segments (l_s, d_s) (streams.py; d = -1 for novel bytes) and a codec
kappa = (level L, scope type, scope size), a repeated byte is removed iff its earlier copy lies inside the
codec's scope:
    window W (zstd stream, LDM)            pi(d) = 1[d <= W]
    independent blocks of B bytes          pi(d) = (1 - d/B)^+ * 1[d <= Wcap(L)]     (random block phase)
    one value (TOAST)                      pi(d) = 1[d <= offset of the byte inside its value]
with Wcap(L) = 2^wlog(L) the window zstd chooses for a large input at level L (21 for L=3, 23 for L=19):
a block codec cannot see further than its own window even if the block is larger.
    N(kappa) = sum_s l_s (1 - pi(d_s))                    (bytes the codec must actually encode)
    B_hat    = rho_L(c) * N(kappa) + overhead_f           c = effective scope size (chunk for rho)
rho_L(c) is a workload feature: compressed/raw of the stream's NOVEL bytes compressed in independent chunks of
c bytes (features.py), interpolated in log c. overhead_f is a per-family structural term (other columns, page
headers, heap tuples): a_f * requests + b_f * messages (+ c_f * pages for Parquet), non-negative least squares,
fitted only for engine families and always leave-one-workload-out (LOWO). Pure codec families (zstd stream,
zstd blocks, per-value) use NO fitted parameter.
Run: python -m eab_model.model
"""
from __future__ import annotations

import csv
import glob
import json
import math
import os
import sys

import numpy as np
import pandas as pd
from scipy.optimize import nnls
from scipy.stats import spearmanr

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from eab_model.streams import OUT_PROC, OUT_RES, ROOT  # noqa: E402

K, M = 1 << 10, 1 << 20
WCAP = {3: 21, 19: 23, 1: 19, 9: 22, 22: 27}
CH_RHO = {"4K": 4 * K, "16K": 16 * K, "64K": 64 * K, "256K": 256 * K, "1M": M, "2M": 2 * M, "8M": 8 * M,
          "32M": 32 * M, "inf": 512 * M}
LZ4_RHO = {"2K": 2 * K, "8K": 8 * K, "32K": 32 * K, "128K": 128 * K, "1M": M}
TOAST_MIN = 2032


class Stream:
    """sorted distances with prefix sums -> N(kappa) in O(log n)"""

    def __init__(self, L, D, V, has_values=False):
        self.S = int(L.sum())
        rep = D >= 0
        self.U = int(L[~rep].sum())
        d, l = D[rep].astype(np.float64), L[rep].astype(np.float64)
        o = np.argsort(d)
        self.d, self.l = d[o], l[o]
        self.cl = np.concatenate([[0], np.cumsum(self.l)])
        self.cld = np.concatenate([[0], np.cumsum(self.l * self.d)])
        self.R = float(self.cl[-1])
        # copy runs: a copy segment continues the previous run if the previous significant segment (novel
        # segments <= 8 B, i.e. separators, are skipped) is a copy with the same distance
        start = np.ones(len(L), dtype=bool)
        last_d = -2
        Dl, Ll = D.tolist(), L.tolist()
        st = []
        for i in range(len(Dl)):
            if Dl[i] < 0:
                if Ll[i] > 8:
                    last_d = -2
                continue
            st.append(Dl[i] != last_d)
            last_d = Dl[i]
        st = np.array(st, dtype=bool)
        dr = D[rep].astype(np.float64)[st]
        self.rd = np.sort(dr)
        self.crd = np.concatenate([[0], np.cumsum(self.rd)])
        self.intra = float(L[rep & (D <= V)].sum()) if has_values else 0.0  # copies inside the same value

    def _upto(self, x):
        i = np.searchsorted(self.d, x, side="right")
        return i

    def novel_window(self, W):
        i = self._upto(W)
        return self.U + (self.R - self.cl[i])

    def novel_block(self, B, cap):
        x = min(B, cap)
        i = self._upto(x)
        removed = self.cl[i] - self.cld[i] / B   # sum l (1 - d/B) over d <= min(B, cap)
        return self.U + self.R - removed

    def novel_value(self):
        return self.S - self.intra

    def runs_window(self, W):
        return float(np.searchsorted(self.rd, W, side="right"))

    def runs_block(self, B, cap):
        i = np.searchsorted(self.rd, min(B, cap), side="right")
        return float(i - self.crd[i] / B)

    def dq(self, q):
        """byte-weighted quantile of the copy distance"""
        if not self.R:
            return 0.0
        return float(self.d[min(np.searchsorted(self.cl[1:], q * self.R), len(self.d) - 1)])

    def coverage(self, novel):
        return 1.0 - (novel - self.U) / self.R if self.R else 1.0


def rho_curve(frow, stream, level):
    """-> function c -> rho (log-linear interpolation); level 19 curve borrows the level-3 shape below 16K"""
    def pts(prefix, table):
        xs, ys = [], []
        for lab, c in table.items():
            v = frow.get(f"{stream}_rho_{prefix}_{lab}")
            if v is not None and not (isinstance(v, float) and math.isnan(v)):
                xs.append(math.log(c)); ys.append(float(v))
        return np.array(xs), np.array(ys)
    if level == "lz4":
        xs, ys = pts("lz4", LZ4_RHO)
    else:
        x3, y3 = pts("z3", CH_RHO)
        if level == 3:
            xs, ys = x3, y3
        else:
            xs, ys = pts("z19", CH_RHO)
            f = ys[0] / np.interp(xs[0], x3, y3)
            lo = x3 < xs[0]
            xs, ys = np.concatenate([x3[lo], xs]), np.concatenate([y3[lo] * f, ys])
    return lambda c: float(np.interp(math.log(max(c, 1)), xs, ys))


def value_sizes(w, tag):
    """per-value byte sizes of API bodies and message contents (cached in processed/eab_model/feat)"""
    p = os.path.join(OUT_PROC, "feat", f"{w}__{tag}__values.npz")
    if os.path.exists(p):
        z = np.load(p)
        return z["api"], z["norm"], int(z["nctx"]), z["extra"]
    from eab_model.streams import load, stage_dir
    ses = load(stage_dir(w, tag), with_extra=True)
    api, norm, nctx, extra = [], [], 0, []
    for sid, ms, cs, rq, ex in ses:
        extra += [len(x.encode("utf-8")) for x in ex if x is not None]
        nctx += sum(len(o) for o in rq)
        bl = [len(m.encode("utf-8")) for m in ms]
        for o in rq:
            api.append(2 + sum(bl[i] for i in o) + max(len(o) - 1, 0))
        norm += [len(c.encode("utf-8")) for c in cs if c is not None]
    api, norm = np.array(api, dtype=np.int64), np.array(norm, dtype=np.int64)
    extra = np.array(extra, dtype=np.int64)
    np.savez_compressed(p, api=api, norm=norm, nctx=nctx, extra=extra)
    return api, norm, nctx, extra


def value_pred(sizes, rho):
    """TOAST-like: raw below the threshold, rho(c = value size) above (never larger than raw)"""
    big = sizes > TOAST_MIN
    r = np.array([min(1.0, rho(s)) for s in sizes[big]]) if big.any() else np.array([])
    return float(sizes[~big].sum() + (sizes[big] * r).sum())


# ---------------------------------------------------------------- cells
def load_sweeps():
    rows = []
    for f in sorted(glob.glob(os.path.join(OUT_PROC, "sweep_*.csv"))):
        df = pd.read_csv(f)
        if "error" in df.columns:
            df = df[df["error"].isna() | (df["error"] == "")]
        df = df[df["bytes_total"] > 0]
        if os.path.basename(f).startswith("sweep_ch"):
            df = df.assign(family="clickhouse", scope_kind=df["series"], scope_bytes=df["maxb"],
                           param=df.apply(lambda r: f"min={r.minb};max={r.maxb};g={r.gran};gb={r.granb}", axis=1))
        rows.append(df)
    df = pd.concat(rows, ignore_index=True)
    df["source"] = "sweep"
    return df


MATRIX_MAP = {
    # system: (family, view, level, extra)
    "zstd3_long31_api": ("zstd_stream", "api", 3, {"scope_kind": "window", "scope_bytes": 1 << 31}),
    "zstd3_long31_norm": ("zstd_stream", "norm", 3, {"scope_kind": "window", "scope_bytes": 1 << 31}),
    "zstd19_long31_api": ("zstd_stream", "api", 19, {"scope_kind": "window", "scope_bytes": 1 << 31}),
    "zstd19_long27_api": ("zstd_stream", "api", 19, {"scope_kind": "window", "scope_bytes": 1 << 27}),
    "zstd19_long31_norm": ("zstd_stream", "norm", 19, {"scope_kind": "window", "scope_bytes": 1 << 31}),
    "ch_api_zstd3": ("clickhouse", "api", 3, {"scope_kind": "max_block", "minb": 64 * K, "maxb": M, "gran": 8192, "granb": 10 * M}),
    "ch_api_zstd19": ("clickhouse", "api", 19, {"scope_kind": "max_block", "minb": 64 * K, "maxb": M, "gran": 8192, "granb": 10 * M}),
    "ch_norm_zstd3": ("clickhouse", "norm", 3, {"scope_kind": "max_block", "minb": 64 * K, "maxb": M, "gran": 8192, "granb": 10 * M}),
    "ch_norm_zstd19": ("clickhouse", "norm", 19, {"scope_kind": "max_block", "minb": 64 * K, "maxb": M, "gran": 8192, "granb": 10 * M}),
    "parquet_api_zstd": ("parquet_duckdb", "api", 3, {"scope_kind": "rowgroup_rows"}),
    "parquet_norm_zstd": ("parquet_duckdb", "norm", 3, {"scope_kind": "rowgroup_rows"}),
    "pg_api_lz4": ("pg", "api", 0, {"scope_kind": "value", "param": "lz4"}),
    "pg_api_pglz": ("pg", "api", 0, {"scope_kind": "value", "param": "pglz"}),
    "pg_norm_lz4": ("pg", "norm", 0, {"scope_kind": "value", "param": "lz4"}),
    "pg_norm_pglz": ("pg", "norm", 0, {"scope_kind": "value", "param": "pglz"}),
    "duckdb_api": ("duckdb_native", "api", 3, {"scope_kind": "unknown"}),
    "duckdb_norm": ("duckdb_native", "norm", 3, {"scope_kind": "unknown"}),
}


def load_matrix():
    m = pd.read_csv(os.path.join(ROOT, "results", "eab", "matrix.csv"))
    m = m[(m["bytes_total"] > 0)].drop_duplicates(["workload", "tag", "system"])
    out = []
    for _, r in m.iterrows():
        if r["system"] not in MATRIX_MAP:
            continue
        fam, view, lv, ex = MATRIX_MAP[r["system"]]
        out.append(dict(workload=r["workload"], tag=r["tag"], family=fam, view=view, level=lv,
                        bytes_total=float(r["bytes_total"]), source="matrix", system=r["system"], **ex))
    return pd.DataFrame(out)


# ---------------------------------------------------------------- core prediction
def renewal_novel(P, L, D, K, K2, CO, W):
    """renewal semantics: a copy is found only if the last LITERAL occurrence of its key lies within W; a copy
    that is not found is re-emitted as a literal and becomes the new reference (a matchfinder that indexes
    literal regions only). Key-less copies (ords prefixes) keep latest-copy semantics."""
    lit, nov = {}, 0
    for p, l, d, k, k2, co in zip(P, L, D, K, K2, CO):
        if d < 0:
            if k:
                lit[k] = p
            if k2 and co >= 0:
                lit[k2] = p + co
            nov += l
        elif k == 0:
            if d > W:
                nov += l
        else:
            lp = lit.get(k)
            if lp is None or p - lp > W:
                # a message-level copy may still be found through its content literal (content key k2)
                lc = lit.get(k2) if (k2 and co >= 0) else None
                if lc is not None and (p + co) - lc <= W:
                    continue
                nov += l
                lit[k] = p
                if k2 and co >= 0:
                    lit[k2] = p + co
    return nov


class WL:
    def __init__(self, frow):
        self.f = frow
        self.z = np.load(os.path.join(OUT_PROC, "feat", f"{frow['workload']}__{frow['tag']}.npz"))
        z = self.z
        self.st = {s: Stream(z[f"{s}_L"], z[f"{s}_D"], z[f"{s}_V"], s == "api_col") for s in
                   ("api_jsonl", "api_col", "norm_jsonl", "norm_col")}
        self.vs = value_sizes(frow["workload"], frow["tag"])
        self.nreq, self.nmsg = float(frow["requests"]), float(frow["messages"])
        self.mean_body = self.st["api_col"].S / self.nreq
        self.mean_content = self.vs[1].sum() / self.nmsg
        self._ren, self._keys = {}, {}

    def rho(self, stream, level):
        return rho_curve(self.f, stream, level)

    def renewal(self, s, W):
        if (s, W) not in self._ren:
            if s not in self._keys:
                self._keys[s] = [self.z[f"{s}_{x}"].tolist() for x in ("P", "L", "D", "K", "K2", "CO")]
            self._ren[(s, W)] = renewal_novel(*self._keys[s], W)
        return self._ren[(s, W)]


def ch_block(c, row_bytes, col_bytes):
    """effective ClickHouse compression block of a column: blocks are cut when the buffer reaches
    max_compress_block_size, or at a granule end once it holds >= min_compress_block_size"""
    g_rows = min(c["gran"], max(1.0, c["granb"] / row_bytes))
    g = g_rows * col_bytes
    if g >= c["maxb"]:
        return float(c["maxb"])
    if g >= c["minb"]:
        return float(g)
    return float(min(c["maxb"], math.ceil(c["minb"] / g) * g))


ZFAM = ("zstd_stream", "zstd_block", "clickhouse", "parquet_arrow", "parquet_duckdb")


def core(wl: WL, c):
    """-> dict of model terms for one cell (nothing fitted here)"""
    fam, view, lv = c["family"], c["view"], c.get("level")
    lv = int(lv) if lv == lv and lv is not None else 0
    if fam == "zstd_stream":
        name = "api_jsonl" if view == "api" else "norm_jsonl"
        s = wl.st[name]
        W = float(c["scope_bytes"])
        rho = wl.rho(name, lv)(min(W, s.S))
        n_lat = s.novel_window(W)
        n_ren = wl.renewal(name, W)
        return dict(rho=rho, lat=rho * n_lat, ren=rho * n_ren, nblk=s.S / (128 * K), runs=s.runs_window(W),
                    coverage=s.coverage(n_lat), scope_eff=W, units=1, window=True)
    if fam in ("zstd_block", "clickhouse", "parquet_arrow", "parquet_duckdb"):
        name = "api_col" if view == "api" else "norm_col"
        s = wl.st[name]
        cap = float(1 << WCAP.get(lv, 21))
        if fam == "zstd_block":
            B = float(c["scope_bytes"])
        elif fam == "clickhouse":
            B = ch_block(c, wl.mean_body + 40, wl.mean_body) if view == "api" else \
                ch_block(c, wl.mean_content + 120, wl.mean_content)
        elif fam == "parquet_arrow":
            B = float(c["scope_bytes"]) * (1.0 if c["scope_kind"] == "page" else (0.97 if view == "api" else 0.85))
        else:   # DuckDB writer: one page per column chunk -> scope = row group (2000 API / 20000 message rows)
            B = (2000 * wl.mean_body) if view == "api" else (20000 * wl.mean_content)
        B = min(B, float(s.S))
        n = s.novel_block(B, cap)
        rho = wl.rho(name, lv)(min(B, cap))
        return dict(rho=rho, lat=rho * n, ren=rho * n, nblk=s.S / (128 * K), runs=s.runs_block(B, cap),
                    coverage=s.coverage(n), scope_eff=min(B, cap), units=math.ceil(s.S / B), window=False)
    if fam in ("value", "pg"):
        sizes = wl.vs[0] if view == "api" else wl.vs[1]
        codec = c.get("param", "lz4")
        rho = wl.rho("api_col" if view == "api" else "norm_col", 3 if codec == "zstd3" else "lz4")
        b = value_pred(sizes, rho)
        if fam == "pg" and view == "norm" and len(wl.vs[3]):
            b += value_pred(wl.vs[3], rho)          # the extra column is a second TOASTed text value
        s = wl.st["api_col" if view == "api" else "norm_col"]
        return dict(rho=b / max(s.S, 1), lat=b, ren=b, nblk=0.0, runs=0.0, coverage=s.coverage(s.novel_value()),
                    scope_eff=float(np.mean(sizes)), units=len(sizes), window=False)
    raise ValueError(fam)


FIT_FAMILIES = {"clickhouse", "parquet_arrow", "parquet_duckdb", "pg"}


def design(wl, c, units):
    """structural-overhead regressors of engine families"""
    x = [wl.nreq, wl.nmsg if c["view"] == "norm" else 0.0]
    if c["family"] == "parquet_arrow":
        x.append(units)
    if c["family"] == "pg":
        x.append(4.0 * wl.vs[2] if c["view"] == "norm" else 0.0)   # int4[] ords of the request index
    return x


def fit_params(df):
    """all fitted constants from training cells df"""
    P = {}
    # (1) zstd framing: c_blk per 128 KB zstd block of input, c_run per copy run (match sequence + context
    #     restart); fitted on pure-zstd cells where latest == renewal (blocks, or windows >= 128 MB)
    z = df[(df["family"] == "zstd_block") | ((df["family"] == "zstd_stream") & (df["scope_bytes"] >= (1 << 27)))]
    X = np.column_stack([z["nblk"], z["runs"]])
    wts = 1.0 / z["bytes_total"].to_numpy()
    P["c"], _ = nnls(X * wts[:, None], (z["bytes_total"] - z["lat"]).to_numpy() * wts)
    # (2) matchfinder reach: blend of latest-copy and renewal semantics for window codecs, per LDM flag
    P["lam"] = {}
    for key in ((3, 0), (3, 1), (19, 1)):
        lv, ldm = key
        g = df[(df["family"] == "zstd_stream") & (df["ldm"].fillna(1) == ldm) & (df["level"] == lv) &
               (df["scope_bytes"] < (1 << 27))]
        best = (np.inf, 1.0)
        for lam in np.linspace(0, 1, 51):
            pr = lam * g["lat"] + (1 - lam) * g["ren"] + P["c"][0] * g["nblk"] + P["c"][1] * g["runs"]
            e = np.mean(np.abs(np.log(pr / g["bytes_total"]))) if len(g) else 0
            if e < best[0]:
                best = (e, lam)
        P["lam"][key] = best[1]
    # (3) engine structural overhead (NNLS per family/view/param group, weights 1/observed)
    base = base_pred(df, P)
    P["eng"] = {}
    for key, g in df.assign(base=base).groupby(["family", "view", "pgroup"]):
        if key[0] not in FIT_FAMILIES:
            continue
        X = np.array(g["X"].tolist(), dtype=np.float64)
        wts = 1.0 / g["bytes_total"].to_numpy()
        if key[0] == "pg":   # multiplicative heap/TOAST factor on the codec bytes + per-row terms
            X = np.column_stack([g["base"].to_numpy(), X])
            y = g["bytes_total"].to_numpy()
        else:
            y = (g["bytes_total"] - g["base"]).to_numpy()
        P["eng"][key], _ = nnls(X * wts[:, None], y * wts)
    return P


def base_pred(df, P):
    lam = np.array([P["lam"].get((int(l), int(d)), 1.0) for l, d in zip(df["level"].fillna(0), df["ldm"].fillna(1))])
    b = np.where(df["window"], lam * df["lat"] + (1 - lam) * df["ren"], df["lat"])
    zf = df["family"].isin(ZFAM).to_numpy()
    return b + zf * (P["c"][0] * df["nblk"] + P["c"][1] * df["runs"])


def predict(df, P):
    b = np.asarray(base_pred(df, P), dtype=np.float64)
    out = b.copy()
    for i, (_, r) in enumerate(df.iterrows()):
        key = (r["family"], r["view"], r["pgroup"])
        if key in P["eng"]:
            co, x = P["eng"][key], np.array(r["X"], dtype=np.float64)
            out[i] = co[0] * b[i] + float(np.dot(co[1:], x)) if r["family"] == "pg" else b[i] + float(np.dot(co, x))
    return out


def build_cells():
    feats = pd.read_csv(os.path.join(OUT_RES, "features.csv"))
    wls = {}
    for _, fr in feats.iterrows():
        try:
            wls[(fr["workload"], fr["tag"])] = WL(fr.to_dict())
        except FileNotFoundError:
            pass
    cells = pd.concat([load_sweeps(), load_matrix()], ignore_index=True)
    cells = cells[cells.apply(lambda r: (r["workload"], r["tag"]) in wls, axis=1)]
    duck = cells[cells["family"] == "duckdb_native"]
    cells = cells[cells["family"] != "duckdb_native"].reset_index(drop=True)
    cells["pgroup"] = cells.apply(lambda r: (r.get("param") if r["family"] == "pg" else
                                              (r["scope_kind"] if r["family"] == "parquet_arrow" else "")), axis=1)
    terms = []
    for _, c in cells.iterrows():
        cd = c.to_dict()
        wl = wls[(c["workload"], c["tag"])]
        t = core(wl, cd)
        t["X"] = design(wl, cd, t["units"])
        terms.append(t)
    T = pd.DataFrame(terms)
    cells = pd.concat([cells, T], axis=1)
    # repetition descriptors of the stream each cell compresses (decision-rule inputs)
    extra = []
    for _, c in cells.iterrows():
        wl = wls[(c["workload"], c["tag"])]
        name = ("api_jsonl" if c["view"] == "api" else "norm_jsonl") if c["family"] == "zstd_stream" else \
               ("api_col" if c["view"] == "api" else "norm_col")
        st = wl.st[name]
        extra.append(dict(stream=name, S=st.S, U=st.U, R=st.R, dq50=st.dq(0.5), dq90=st.dq(0.9), dq99=st.dq(0.99)))
    cells = pd.concat([cells, pd.DataFrame(extra)], axis=1)
    return cells, wls, duck


def main():
    cells, wls, duck = build_cells()
    # zero-parameter analytic model: latest-copy semantics, no framing, no overhead
    cells["pred_analytic"] = cells["lat"]
    P_all = fit_params(cells)
    cells["pred_all"] = predict(cells, P_all)
    cells["pred_lowo"] = np.nan
    lowo = {}
    for w in sorted(cells["workload"].unique()):
        tr, te = cells["workload"] != w, cells["workload"] == w
        P = fit_params(cells[tr])
        cells.loc[te, "pred_lowo"] = predict(cells[te], P)
        lowo[w] = dict(c_blk=float(P["c"][0]), c_run=float(P["c"][1]), lam={f"L{k[0]}_ldm{k[1]}": v for k, v in P["lam"].items()})
    nv_all, nv_none = [], []
    for _, c in cells.iterrows():
        wl = wls[(c["workload"], c["tag"])]
        name = ("api_jsonl" if c["view"] == "api" else "norm_jsonl") if c["family"] == "zstd_stream" else \
               ("api_col" if c["view"] == "api" else "norm_col")
        s = wl.st[name]
        r1 = wl.rho(name, 3 if c["family"] in ("pg", "value") else int(c["level"]))(M)
        nv_all.append(r1 * s.S)
        nv_none.append(r1 * s.U)
    cells["pred_naive_noscope"] = nv_all
    cells["pred_naive_allremoved"] = nv_none
    cells["err_lowo"] = cells["pred_lowo"] / cells["bytes_total"] - 1
    cells.drop(columns=["X"]).to_csv(os.path.join(OUT_RES, "predictions.csv"), index=False)
    params = dict(all=dict(c_blk=float(P_all["c"][0]), c_run=float(P_all["c"][1]),
                           lam={f"L{k[0]}_ldm{k[1]}": v for k, v in P_all["lam"].items()},
                           eng={"|".join(map(str, k)): [float(x) for x in v] for k, v in P_all["eng"].items()}),
                  lowo=lowo, duckdb_native_cells_excluded=int(len(duck)))
    with open(os.path.join(OUT_RES, "model_params.json"), "w") as fh:
        json.dump(params, fh, indent=1, default=str)
    report(cells)


def metrics(obs, pred):
    obs, pred = np.asarray(obs, float), np.asarray(pred, float)
    ape = np.abs(pred / obs - 1)
    return dict(n=len(obs), mape=float(np.mean(ape)), mdape=float(np.median(ape)), p90ape=float(np.percentile(ape, 90)),
                maxape=float(ape.max()), within10=float(np.mean(ape <= 0.10)), within25=float(np.mean(ape <= 0.25)),
                spearman=float(spearmanr(obs, pred)[0]), log_rmse=float(np.sqrt(np.mean(np.log(pred / obs) ** 2))))


PREDS = ("pred_lowo", "pred_analytic", "pred_naive_noscope", "pred_naive_allremoved")


def report(cells):
    res = {}
    groups = [("all", cells)] + [(f"source:{k}", g) for k, g in cells.groupby("source")] + \
             [(f"family:{k}", g) for k, g in cells.groupby("family")] + \
             [(f"family_view:{k[0]}/{k[1]}", g) for k, g in cells.groupby(["family", "view"])] + \
             [(f"wl:{k}", g) for k, g in cells.groupby("workload")]
    for name, g in groups:
        res[name] = {k: metrics(g["bytes_total"], g[k]) for k in PREDS}
    with open(os.path.join(OUT_RES, "model_metrics.json"), "w") as fh:
        json.dump(res, fh, indent=1)
    for k, v in res.items():
        m, a = v["pred_lowo"], v["pred_analytic"]
        print(f"{k:34s} n={m['n']:4d} LOWO MAPE={m['mape']:.3f} MdAPE={m['mdape']:.3f} p90={m['p90ape']:.3f} "
              f"rs={m['spearman']:.3f} | analytic MAPE={a['mape']:.3f} | naive noscope={v['pred_naive_noscope']['mape']:.2f}"
              f" allrem={v['pred_naive_allremoved']['mape']:.2f}")


if __name__ == "__main__":
    main()
