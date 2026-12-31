"""Shared setup for the PVLDB final-round experiments (W10 typed request table, W7 DuckDB, W8 prefix-delta).
Reuses the tier-2 harness (code/pvldb_tier2_query/common.py -> eab_rev10/common10.py): same ClickHouse server config, table DDL conventions,
Win loader, Q1/Q2 query code and oracles. Everything is redirected to processed/pvldb_final_exp (server data) and results/pvldb_final_exp (logs).
Run with processed/pvldb_final_exp/venv/bin/python. Server limit: max_server_memory_usage = 8.5 GiB (EAB10_MEMGB)."""
import os, sys
os.environ["EAB10_MEMGB"] = "8.5"; os.environ["EAB10_POOL"] = "16"
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(os.path.dirname(HERE))
T2 = os.path.join(REPO, "code", "pvldb_tier2_query")
sys.path.insert(0, T2)
import common as X  # tier-2 common (imports common10 as X.H)
H = X.H
WORK = os.path.join(REPO, "processed", "pvldb_final_exp"); OUT = os.path.join(REPO, "results", "pvldb_final_exp"); RAW = os.path.join(OUT, "raw")
X.WORK, X.OUT, X.RAW = WORK, OUT, RAW
H.R10 = os.path.join(WORK, "srv"); H.CH_DATA = os.path.join(H.R10, "ch_data"); H.TMP = os.path.join(H.R10, "tmp"); H.RES = RAW
os.makedirs(RAW, exist_ok=True)
TAGS = {"v2r0421": "B", "ohs21": "A"}
CFGS = {"Default": dict(name="Default", codec="ZSTD(3)"),
        "B16": dict(name="B16_W24", codec="ZSTD(3, 24)", block_MiB=16),
        "B128": dict(name="tableB128_W27", codec="ZSTD(3, 27)", block_MiB=128)}
def dbn(tag, setting, layout): return f"fx_{TAGS[tag]}_{setting}_{layout}".lower()
def free_gb():
    st = os.statvfs(WORK); return st.f_bavail * st.f_frsize / 1e9
def guard(min_gb=5.0):
    f = free_gb()
    if f < min_gb: raise SystemExit(f"STOP: free disk {f:.1f} GB < {min_gb}")

def robust_restart(M):
    """replace tier-2 restart_server: wait until the old server PROCESS has exited (data-dir lock released) before starting the next one"""
    import subprocess, time
    def restart_server():
        H.stop()
        for _ in range(240):
            if subprocess.run(["pgrep", "-f", "--", f"--http_port={H.HTTP}"], capture_output=True).returncode != 0: break
            time.sleep(0.5)
        time.sleep(1)
        t0 = time.time(); info = H.start(); return round(time.time() - t0, 2), info
    M.restart_server = restart_server
