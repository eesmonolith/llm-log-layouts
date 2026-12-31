"""Start/stop/restart the local PostgreSQL 16 and ClickHouse servers used by the EAB harness, plus the
cache-eviction step of the cold-cache protocol.

usage: python -I code/eabcli.py servers {start|stop|restart|status|evict} [pg|ch|all]

PostgreSQL: cluster processed/eab/pg_data, port 55432, TCP on 127.0.0.1 only (settings in postgresql.auto.conf).
ClickHouse: embedded default config, data processed/eab/ch_data, HTTP 58123 / TCP 59000, other ports disabled.
Cold-cache eviction (macOS): `purge` needs root here (sudo -n fails), so the documented substitute is used:
stop servers, read an unrelated file larger than RAM-minus-working-set (EVICT_FILE, created once with random
bytes) sequentially through the page cache, then restart the servers.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time

from .common import PROCESSED

PG_DATA = os.path.join(PROCESSED, "pg_data")
PG_LOG = os.path.join(PROCESSED, "pg.log")
PG_PORT = os.environ.get("EAB_PG_PORT", "55432")
CH_PORT = os.environ.get("EAB_CH_PORT", "58123")
CH_TCP = os.environ.get("EAB_CH_TCP_PORT", "59000")
PG_BIN = os.environ.get("PG_BIN", "/opt/homebrew/opt/postgresql@16/bin")   # Ubuntu: /usr/lib/postgresql/16/bin
CH_DATA = os.path.join(PROCESSED, "ch_data")
CH_OUT = os.path.join(PROCESSED, "ch_stdout.log")
EVICT_FILE = os.path.join(PROCESSED, "evict", "evict.bin")
EVICT_GB = float(os.environ.get("EAB_EVICT_GB", "4"))


def _run(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def pg_up():
    try:
        import psycopg
        with psycopg.connect("host=127.0.0.1 port=%s user=eab dbname=eab" % __import__("os").environ.get("EAB_PG_PORT", "55432"), connect_timeout=2) as c:
            c.execute("select 1")
        return True
    except Exception:
        return False


def ch_up():
    import urllib.request
    try:
        return urllib.request.urlopen("http://127.0.0.1:%s/ping" % CH_PORT, timeout=2).read().strip() == b"Ok."
    except Exception:
        return False


def pg_start():
    if pg_up():
        return
    r = _run([os.path.join(PG_BIN, "pg_ctl"), "-D", PG_DATA, "-l", PG_LOG, "-w", "-t", "120", "-o",
              "-p " + PG_PORT + " -c listen_addresses=127.0.0.1 -c unix_socket_directories=''", "start"])
    if not pg_up():
        raise RuntimeError("pg start failed: " + r.stdout + r.stderr)


def pg_stop():
    _run([os.path.join(PG_BIN, "pg_ctl"), "-D", PG_DATA, "-m", "fast", "-w", "-t", "120", "stop"])


def ch_start():
    if ch_up():
        return
    with open(CH_OUT, "a") as fh:
        subprocess.Popen(["clickhouse", "server", "--", f"--path={CH_DATA}/", "--http_port=" + CH_PORT,
                          "--tcp_port=" + CH_TCP, "--mysql_port=", "--postgresql_port=", "--listen_host=127.0.0.1",
                          f"--logger.log={CH_DATA}/ch.log", f"--logger.errorlog={CH_DATA}/ch.err.log",
                          "--logger.level=warning", "--logger.console=0"],
                         cwd=CH_DATA, stdout=fh, stderr=subprocess.STDOUT, start_new_session=True)
    for _ in range(240):
        if ch_up():
            return
        time.sleep(0.5)
    raise RuntimeError("clickhouse did not come up; see " + CH_OUT)


def ch_pids():
    import psutil
    out = []
    for p in psutil.process_iter(["name", "cmdline"]):
        try:
            if p.info["name"] and p.info["name"].startswith("clickhouse") and any(
                    ("--http_port=" + CH_PORT) in a for a in (p.info["cmdline"] or [])):
                out.append(p)
        except Exception:
            pass
    return out


def ch_stop():
    import psutil
    ps = ch_pids()
    for p in ps:
        p.terminate()
    gone, alive = psutil.wait_procs(ps, timeout=60)
    for p in alive:
        p.kill()
    for _ in range(60):
        if not ch_up():
            return
        time.sleep(0.5)


# ---- per-file page-cache invalidation without root: mmap + msync(MS_INVALIDATE), residency via mincore
def _libc():
    import ctypes, ctypes.util
    libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
    libc.mmap.restype = ctypes.c_void_p
    libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_longlong]
    libc.msync.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p]
    return libc


def invalidate(paths, do=True):
    """-> (resident_pages, total_pages) after invalidation (do=False: only measure residency)"""
    import ctypes
    libc = _libc()
    PG = os.sysconf("SC_PAGE_SIZE")
    res = tot = 0
    for p in paths:
        try:
            n = os.path.getsize(p)
            if n == 0:
                continue
            fd = os.open(p, os.O_RDONLY)
        except OSError:
            continue
        try:
            a = libc.mmap(None, n, 1, 1, fd, 0)  # PROT_READ, MAP_SHARED
            if a in (None, ctypes.c_void_p(-1).value):
                continue
            if do:
                libc.msync(a, n, 2)  # MS_INVALIDATE
            npg = (n + PG - 1) // PG
            vec = ctypes.create_string_buffer(npg)
            libc.mincore(a, n, vec)
            res += sum(1 for b in vec.raw if b & 1)
            tot += npg
            libc.munmap(a, n)
        finally:
            os.close(fd)
    return res, tot


def evict():
    """Page-cache eviction without root: sequentially read EVICT_FILE (EVICT_GB GB of random bytes)."""
    os.makedirs(os.path.dirname(EVICT_FILE), exist_ok=True)
    need = int(EVICT_GB * (1 << 30))
    if not os.path.exists(EVICT_FILE) or os.path.getsize(EVICT_FILE) < need:
        with open(EVICT_FILE, "wb") as fh:
            blk = os.urandom(1 << 24)
            for _ in range(need // len(blk)):
                fh.write(blk)
    t0 = time.perf_counter()
    n = 0
    with open(EVICT_FILE, "rb", buffering=0) as fh:
        while True:
            b = fh.read(1 << 24)
            if not b:
                break
            n += len(b)
    return {"method": f"read {n} B unrelated file (purge needs sudo)", "evict_s": round(time.perf_counter() - t0, 2)}


def purge_or_evict():
    r = _run(["sudo", "-n", "purge"])
    if r.returncode == 0:
        return {"method": "purge"}
    return evict()


def cold_cycle(which=("pg", "ch")):
    t0 = time.perf_counter()
    if "pg" in which:
        pg_stop()
    if "ch" in which:
        ch_stop()
    ev = purge_or_evict()
    if "pg" in which:
        pg_start()
    if "ch" in which:
        ch_start()
    ev["cycle_s"] = round(time.perf_counter() - t0, 2)
    return ev


def main():
    act = sys.argv[1]
    which = sys.argv[2] if len(sys.argv) > 2 else "all"
    w = ("pg", "ch") if which == "all" else (which,)
    if act == "start":
        if "pg" in w: pg_start()
        if "ch" in w: ch_start()
    elif act == "stop":
        if "pg" in w: pg_stop()
        if "ch" in w: ch_stop()
    elif act == "restart":
        if "pg" in w: pg_stop(); pg_start()
        if "ch" in w: ch_stop(); ch_start()
    elif act == "evict":
        print(purge_or_evict())
    print({"pg": pg_up(), "ch": ch_up()})


if __name__ == "__main__":
    main()
