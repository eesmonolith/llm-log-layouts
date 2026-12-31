"""Shared setup for the PVLDB Tier-2 query-fairness experiments (local Mac, own ClickHouse server).
Reuses the rev10/rev11 harness (table DDL, loaders) so tables equal the paper's B16/B128 session-key cells.
Server: tcp 19100 / http 18223, data dir under processed/pvldb_tier2_query/ (never the default ports)."""
import os, sys, json, time, subprocess, hashlib
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CODE = os.path.join(REPO, "code")
os.environ.setdefault("EAB_ROOT", REPO)
os.environ.setdefault("EAB10_MEMGB", "18")
os.environ.setdefault("EAB10_POOL", "16")
sys.path.insert(0, os.path.join(CODE, "eab_rev10")); sys.path.insert(0, CODE)
import common10 as H  # noqa: E402

WORK = os.path.join(REPO, "processed", "pvldb_tier2_query")
OUT = os.path.join(REPO, "results", "pvldb_tier2_query")
RAW = os.path.join(OUT, "raw")
H.R10 = os.path.join(WORK, "srv"); H.CH_DATA = os.path.join(H.R10, "ch_data"); H.TMP = os.path.join(H.R10, "tmp")
H.HTTP, H.TCP = 18223, 19100
H.RES = RAW
os.makedirs(RAW, exist_ok=True)

TAGS = {"ohs21": "A", "v2r0421": "B"}
SCOPES = {"B16": dict(name="B16_W24", codec="ZSTD(3, 24)", block_MiB=16),
          "B128": dict(name="tableB128_W27", codec="ZSTD(3, 27)", block_MiB=128)}
def dbname(tag, setting, view): return f"t2_{tag}_{setting}_{view}"

# Skip-index variants (name -> DDL fragment). Added to arr_api.body and arr_msg.content.
INDEX_VARIANTS = {
    "tok_32k": "tokenbf_v1(32768, 3, 0)",
    "tok_256k": "tokenbf_v1(262144, 3, 0)",
    "ng3_256k": "ngrambf_v1(3, 262144, 3, 0)",
    "ng4_256k": "ngrambf_v1(4, 262144, 3, 0)",
    "ng4_1m": "ngrambf_v1(4, 1048576, 3, 0)",
    "ng5_1m": "ngrambf_v1(5, 1048576, 3, 0)",
}
# Nullable(String) content cannot carry a bloom-filter index; index and query both use ifNull(content, '') (NULL never matches a literal).
IDX_BY_SETTING = {"B16": ["ng3_256k", "ng4_256k", "ng4_1m", "ng5_1m", "tok_32k", "tok_256k"], "B128": ["ng4_256k", "ng5_1m", "tok_256k"]}
INDEX_COL = {"req": ("arr_api", "body"), "msg": ("arr_msg", "ifNull(content, '')")}

def df_free_gb():
    st = os.statvfs(WORK); return st.f_bavail * st.f_frsize / 1e9
def assert_disk(min_gb=1.5):
    f = df_free_gb()
    if f < min_gb: raise SystemExit(f"free disk {f:.1f} GB < {min_gb}")
def dir_gb(p):
    out = subprocess.run(["du", "-sk", p], capture_output=True, text=True).stdout.split()
    return int(out[0]) / 1e6 if out else 0.0
def sha(path): return hashlib.sha256(open(path, "rb").read()).hexdigest()

def pctl(xs, q):
    import math
    s = sorted(xs); return s[max(0, math.ceil(q / 100 * len(s)) - 1)]
