"""rev7 item 4: zstd trained dictionary (zstd CLI `--train`, v1.5.7) trained on EARLIER data and applied to LATER data of one real window, request view and message view.
Split: arrival order (calls.parquet span time), the first TRAIN_FRAC of the requests (message rows: of their creation order) are the training pool; all bytes after that are the test set.
Training samples: SAMPLES random units of the training pool (seeded), written as one file each to a scratch dir (the CLI truncates every sample at 128 KiB).
Test: units compressed as independent frames (zstd-3) with and without the dictionary. Units: request view = one frame per request line, or blocks of B bytes of consecutive lines (a column-store block);
message view = one frame per message row or blocks of B bytes. References on the same test bytes: one zstd-3 stream (2 MiB window) and one long27 stream (the dictionary-free streams that need no dictionary).
usage: python -I code/eab_rev7/run_dict.py <tag> [--workload exgentic] [--dict-kib 110,1024] [--train-frac 0.25]"""
import argparse, csv, json, os, random, shutil, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--dict-kib", default="110,1024"); ap.add_argument("--train-frac", type=float, default=0.25)
ap.add_argument("--samples", type=int, default=2000); a = ap.parse_args()
env7.patch()
import numpy as np, pyarrow.parquet as pq, zstandard as zstd
from eab_arrival import core as C
from eab_rev4 import realorder as RO
import alt_views as AV, partbuf as PB
ws = C.WS(a.workload, a.tag)
ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64); perm = RO.real_order(ws, ts)[0]
OUT = os.path.join(env7.OUT, "dict"); os.makedirs(OUT, exist_ok=True); P = os.path.join(OUT, "dict.csv")
FIELDS = ["tag", "view", "dict_KiB", "train_units", "train_bytes", "dict_bytes", "train_s", "test_units", "test_raw_bytes", "unit", "bytes_nodict", "bytes_dict", "gain", "ref_stream_default", "ref_stream_long27", "loadavg"]
def emit(**r):
    new = not os.path.exists(P)
    with open(P, "a", newline="") as fh:
        w = csv.DictWriter(fh, FIELDS, restval="")
        if new: w.writeheader()
        w.writerow(r)
def units_req():
    ll = PB.line_len(ws); out = []
    for i in range(0, len(perm), 500):
        rows = perm[i:i + 500]
        sids = ws.api.column("sid").take(__import__("pyarrow").array(rows)).to_pylist(); bodies = ws.api.column("body").take(__import__("pyarrow").array(rows)).to_pylist()
        for s, t, b in zip(sids, ws.req_turn[rows].tolist(), bodies): out.append(('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, b)).encode("utf-8"))
    return out
def units_msg():
    tabs = AV.build_sess(ws, perm); t = tabs[0].tbl; names = t.column_names; d = t.to_pydict()
    return [(json.dumps(dict(zip(names, v)), ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8", "surrogatepass") for v in zip(*[d[n] for n in names])]
def blocks(units, B):
    out, cur, n = [], [], 0
    for u in units:
        cur.append(u); n += len(u)
        if n >= B: out.append(b"".join(cur)); cur, n = [], 0
    if cur: out.append(b"".join(cur))
    return out
def stream(units, wlog=None):
    c = zstd.ZstdCompressor(compression_params=(zstd.ZstdCompressionParameters.from_level(3) if wlog is None else zstd.ZstdCompressionParameters.from_level(3, window_log=wlog, enable_ldm=True))).compressobj(); n = 0
    for u in units: n += len(c.compress(u))
    return n + len(c.flush())
def frames(units, d=None):
    c = zstd.ZstdCompressor(level=3, dict_data=d) if d else zstd.ZstdCompressor(level=3)
    return sum(len(c.compress(u)) for u in units)
for view, mk in (("req", units_req), ("msg", units_msg)):
    U = mk(); n0 = int(len(U) * a.train_frac); tr, te = U[:n0], U[n0:]
    ref_d, ref_l = stream(te), stream(te, 27)
    rng = random.Random(7); smp = rng.sample(range(len(tr)), min(a.samples, len(tr)))
    for kib in [int(x) for x in a.dict_kib.split(",")]:
        d = os.path.join(env7.TMP, f"dict_{a.tag}_{view}"); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
        for j, i in enumerate(smp): open(os.path.join(d, f"s{j:05d}"), "wb").write(tr[i])
        t0 = time.time(); dp = os.path.join(d, "dict.bin")
        r = subprocess.run(["zstd", "--train", "-r", d, "-o", dp, f"--maxdict={kib * 1024}", "-q"], capture_output=True, text=True)
        if r.returncode != 0 or not os.path.exists(dp): print("TRAIN FAILED", r.stderr[:300]); continue
        zd = zstd.ZstdCompressionDict(open(dp, "rb").read()); ts_ = time.time() - t0
        tb = sum(len(tr[i]) for i in smp)
        for unit in ("frame_per_unit", "block_64KiB", "block_1MiB"):
            tu = te if unit == "frame_per_unit" else blocks(te, 64 << 10 if unit == "block_64KiB" else 1 << 20)
            b0, b1 = frames(tu), frames(tu, zd)
            emit(tag=a.tag, view=view, dict_KiB=kib, train_units=len(smp), train_bytes=tb, dict_bytes=len(zd.as_bytes()), train_s=round(ts_, 1), test_units=len(tu), test_raw_bytes=sum(len(x) for x in te), unit=unit,
                 bytes_nodict=b0, bytes_dict=b1, gain=round(b0 / b1, 4), ref_stream_default=ref_d, ref_stream_long27=ref_l, loadavg=round(os.getloadavg()[0], 2))
            print(a.tag, view, kib, unit, b0, b1, round(b0 / b1, 3), "ref", ref_d, ref_l, flush=True)
        shutil.rmtree(d, ignore_errors=True)
print("DONE")
