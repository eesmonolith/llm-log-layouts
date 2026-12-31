"""design5: block x window scope model on the GHCP production agent trace (no content; sizes and timing only).

Uses trace_scope.load_ghcp_npz (same filters, b = 4 bytes/token, re-sent bytes 'cached' and 'upper'). For each re-sent copy:
d = start-to-start byte distance in the arrival-ordered stream (bulk: d1 = size of parent). In-scope of a block engine with block B and
an in-block window W (product model, random phase): E_w[1[d <= min(W,B)] (1 - d/B)^+]. Eq. 5 with theta = 1, mu = 1:
I = (U + miss_N R) / (U + miss_1 R). Configurations: ClickHouse-like ZSTD(3) (W = 2 MiB), ZSTD(19) (8 MiB), ZSTD(3, 27) (128 MiB),
and a hypothetical ZSTD(3, 31) (2 GiB) for B in {1, 16, 128, 1024} MiB; plus pure windows for reference.
Timestamp semantics: the GHCP `timestamp` behaves as call END time (design5 check: consecutive calls of a session violate
start-semantics sequencing in 23% of pairs, end-semantics in 0.1%). Default = order by `timestamp` (end/write time, as in
trace_scope.py). With --start, arrival = timestamp - duration_ms (call start); the modified arrays are written to
processed/eab_rev5/ghcp_{day}_start.npz and the outputs get the suffix _start.
Outputs results/eab/rev5/design5/ghcp_blockwindow[_start].csv.  usage: python3 -I code/eab_rev5/design5_ghcp_blockwindow.py [--start]"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import numpy as np, pandas as pd
import trace_scope as TS

MIB = 1 << 20
OUT = os.path.join(TS.ROOT, "results", "eab", "rev5", "design5"); os.makedirs(OUT, exist_ok=True)
CODECS = {"ZSTD(3) W=2MiB": 2 * MIB, "ZSTD(19) W=8MiB": 8 * MIB, "ZSTD(3,27) W=128MiB": 128 * MIB, "ZSTD(3,31) W=2GiB (hypothetical)": 2048 * MIB}
BLOCKS = [1, 16, 128, 1024]
b = 4


START = "--start" in sys.argv


def npz_path(day):
    p = os.path.join(TS.ROOT, "processed", "eab_rev5", f"ghcp_{day}.npz")
    if not START:
        return p
    q = os.path.join(TS.ROOT, "processed", "eab_rev5", f"ghcp_{day}_start.npz")
    d = dict(np.load(p)); d["t"] = d["t"] - d["dur"].astype(np.float64) / 1000.0
    np.savez(q, **d)
    return q


def main():
    rows = []
    for day in ("0601", "0606"):
        for rmode in ("cached", "upper"):
            S = TS.load_ghcp_npz(npz_path(day), f"ghcp_{day}_{rmode}", rmode)
            size_b = S.size * b
            pos = np.cumsum(size_b) - size_b
            ii = np.flatnonzero((S.parent >= 0) & (S.rtok > 0)); pp = S.parent[ii]
            w = (S.rtok[ii] * b).astype(float)
            d = (pos[ii] - pos[pp]).astype(float); d1 = size_b[pp].astype(float)
            R = w.sum(); U = float(size_b.sum()) - R
            base = dict(trace=f"ghcp_{day}", rmode=rmode, F=(U + R) / U, Ew_d_MiB=float((w * d).sum() / R / MIB),
                        Ew_d1_MiB=float((w * d1).sum() / R / MIB))
            def inscope(dd, B, W):
                We = min(W, B)
                return float((w * np.where(dd <= We, np.clip(1 - dd / B, 0, None), 0.0)).sum() / R)
            for cname, W in CODECS.items():
                for Bm in BLOCKS + ["window only"]:
                    if Bm == "window only":
                        cN = float(w[d <= W].sum() / R); c1 = float(w[d1 <= W].sum() / R)
                    else:
                        B = Bm * MIB; cN = inscope(d, B, W); c1 = inscope(d1, B, W)
                    tail = float(w[d > (W if Bm == "window only" else min(W, Bm * MIB))].sum() / R)
                    rows.append(dict(base, codec=cname, block_MiB=Bm, inscope_arrival=cN, inscope_bulk=c1, miss_tail_arrival=tail,
                                     eq5_theta1=(U + (1 - cN) * R) / (U + (1 - c1) * R)))
    df = pd.DataFrame(rows)
    df.to_csv(os.path.join(OUT, "ghcp_blockwindow" + ("_start" if START else "") + ".csv"), index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
    print(df.round(3).to_string())


if __name__ == "__main__":
    main()
