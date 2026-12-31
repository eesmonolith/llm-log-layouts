"""rev8 environment: private servers (PG 55732, CH 58423/59300, data under processed/eab/rev8/) so that runs never touch the shared dev servers
(PG 55432, CH 58123) used by other sessions. Importing this module patches the ports/scratch of the rev3-rev6 harness in-process only.
usage: python -I code/eab_rev8/env8.py {start|stop|status}"""
from __future__ import annotations
import os, subprocess, sys, time, json, platform
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); ROOT = os.path.dirname(CODE)
sys.path.insert(0, CODE)
SLOT = int(os.environ.get("EAB8_SLOT", "0"))   # Linux rerun: several private server pairs side by side (slot k: PG 55732+10k, CH 58423+10k, data processed/eab/rev8s<k>)
ROOT = os.environ.get("EAB_ROOT") or ROOT
R8 = os.path.join(ROOT, "processed", "eab", "rev8" if SLOT == 0 else f"rev8s{SLOT}")
PG_DATA = os.path.join(R8, "pg_data"); CH_DATA = os.path.join(R8, "ch_data"); TMP = os.path.join(R8, "tmp")
PG_PORT, CH_HTTP, CH_TCP = 55732 + 10 * SLOT, 58423 + 10 * SLOT, 59300 + 10 * SLOT
CFG_XML = os.path.join(HERE, "ch_config8.xml")   # enables system.part_log / query_log (absent in the no-config-file default)
PG_BIN = os.environ.get("PG_BIN", "/opt/homebrew/opt/postgresql@16/bin")
OUT = os.environ.get("EAB8_OUT") or os.path.join(ROOT, "results", "eab", "rev8")


def patch():
    from eab_arrival import layouts as LY
    from eab.systems import pg as PG
    import clickhouse_connect
    PG.DSN = f"host=127.0.0.1 port={PG_PORT} user=eab dbname=eab"
    LY.SCRATCH = TMP
    def chc():
        return clickhouse_connect.get_client(host="127.0.0.1", port=CH_HTTP, username="default", send_receive_timeout=7200, compress=False,
                                             settings={"max_memory_usage": 6_000_000_000})
    LY.ch_client = chc
    from eab.systems import ch as CHS
    CHS.client = lambda: clickhouse_connect.get_client(host="127.0.0.1", port=CH_HTTP, username="default", send_receive_timeout=3600, compress=False)
    import psycopg
    c = chc(); dp = c.query("select path from system.disks limit 1").result_rows[0][0]; c.close()
    with psycopg.connect(PG.DSN) as pc: pd = pc.execute("show data_directory").fetchone()[0]
    assert "rev8" in dp and "rev8" in pd, f"not my servers: {dp} {pd}"   # guard against talking to someone else's server on the same port
    return LY, PG


def pg_up():
    try:
        import psycopg
        with psycopg.connect(f"host=127.0.0.1 port={PG_PORT} user=eab dbname=eab", connect_timeout=2) as c: c.execute("select 1")
        return True
    except Exception: return False


def ch_up():
    import urllib.request
    try: return urllib.request.urlopen(f"http://127.0.0.1:{CH_HTTP}/ping", timeout=2).read().strip() == b"Ok."
    except Exception: return False


def start():
    os.makedirs(CH_DATA, exist_ok=True); os.makedirs(TMP, exist_ok=True)
    if not os.path.exists(os.path.join(PG_DATA, "PG_VERSION")):
        subprocess.run([PG_BIN + "/initdb", "-D", PG_DATA, "-U", "eab", "--auth=trust", "-E", "UTF8"], check=True, capture_output=True)
        conf = open(os.path.join(ROOT, "processed/eab/pg_data/postgresql.auto.conf")).read()
        open(os.path.join(PG_DATA, "postgresql.auto.conf"), "a").write(conf)
    if not pg_up():
        subprocess.run([PG_BIN + "/pg_ctl", "-D", PG_DATA, "-l", os.path.join(R8, "pg.log"), "-w", "-t", "120", "-o",
                        f"-p {PG_PORT} -c listen_addresses=127.0.0.1 -c unix_socket_directories=''", "start"], check=True, capture_output=True)
        subprocess.run([PG_BIN + "/createdb", "-h", "127.0.0.1", "-p", str(PG_PORT), "-U", "eab", "eab"], capture_output=True)
    if not ch_up():
        with open(os.path.join(R8, "ch_stdout.log"), "a") as fh:
            subprocess.Popen(["clickhouse", "server", f"--config-file={CFG_XML}", "--", f"--path={CH_DATA}/", f"--http_port={CH_HTTP}", f"--tcp_port={CH_TCP}", "--mysql_port=", "--postgresql_port=",
                              "--listen_host=127.0.0.1", f"--logger.log={CH_DATA}/ch.log", f"--logger.errorlog={CH_DATA}/ch.err.log", "--logger.level=warning", "--logger.console=0",
                              ],
                             cwd=CH_DATA, stdout=fh, stderr=subprocess.STDOUT, start_new_session=True)
        for _ in range(240):
            if ch_up(): break
            time.sleep(0.5)
    print("pg", pg_up(), "ch", ch_up())


def stop():
    subprocess.run([PG_BIN + "/pg_ctl", "-D", PG_DATA, "-m", "fast", "-w", "stop"], capture_output=True)
    subprocess.run(["pkill", "-f", "--", f"--http_port={CH_HTTP} "], capture_output=True)


def env_json():
    import zstandard, duckdb, pyarrow, numpy
    ch = subprocess.run(["clickhouse", "--version"], capture_output=True, text=True).stdout.strip()
    d = dict(date=time.strftime("%Y-%m-%d %H:%M:%S %Z"), machine=platform.platform(), cpu=subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip(),
             ncpu=os.cpu_count(), mem_bytes=(int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout) if sys.platform == "darwin" else os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")), python=platform.python_version(),
             zstandard=zstandard.__version__, zstd_cli=subprocess.run(["zstd", "--version"], capture_output=True, text=True).stdout.strip(), duckdb=duckdb.__version__,
             pyarrow=pyarrow.__version__, numpy=numpy.__version__, clickhouse=ch, postgres=subprocess.run([PG_BIN + "/postgres", "--version"], capture_output=True, text=True).stdout.strip(),
             loadavg=os.getloadavg(), note="macOS laptop, desktop background load present; private servers PG 55732 / CH 58423")
    os.makedirs(OUT, exist_ok=True); json.dump(d, open(os.path.join(OUT, "env.json"), "w"), indent=1); return d


if __name__ == "__main__":
    {"start": start, "stop": stop, "status": lambda: print("pg", pg_up(), "ch", ch_up())}[sys.argv[1]]()
    if sys.argv[1] == "start": print(env_json())
