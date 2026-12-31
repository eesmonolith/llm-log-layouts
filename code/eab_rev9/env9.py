"""rev9 environment: private ClickHouse only (CH 58523 / 59400, data processed/eab/rev9/ch_data). No PostgreSQL. Never touches the rev7/rev8 servers.
usage: python -I code/eab_rev9/env9.py {start|stop|status}"""
from __future__ import annotations
import os, subprocess, sys, time, json, platform
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); ROOT = os.path.dirname(CODE)
sys.path.insert(0, CODE)
R9 = os.path.join(ROOT, "processed", "eab", "rev9"); CH_DATA = os.path.join(R9, "ch_data"); TMP = os.path.join(R9, "tmp")
CH_HTTP, CH_TCP = 58523, 59400
CFG_XML = os.path.join(HERE, "ch_config9.xml")
OUT = os.path.join(ROOT, "results", "eab", "rev9")

def patch():
    from eab_arrival import layouts as LY
    import clickhouse_connect
    LY.SCRATCH = TMP
    def chc():
        return clickhouse_connect.get_client(host="127.0.0.1", port=CH_HTTP, username="default", send_receive_timeout=7200, compress=False, settings={"max_memory_usage": 6_000_000_000})
    LY.ch_client = chc
    c = chc(); dp = c.query("select path from system.disks limit 1").result_rows[0][0]; c.close()
    assert "rev9" in dp, f"not my server: {dp}"
    return LY

def ch_up():
    import urllib.request
    try: return urllib.request.urlopen(f"http://127.0.0.1:{CH_HTTP}/ping", timeout=2).read().strip() == b"Ok."
    except Exception: return False

def start():
    os.makedirs(CH_DATA, exist_ok=True); os.makedirs(TMP, exist_ok=True)
    if not ch_up():
        with open(os.path.join(R9, "ch_stdout.log"), "a") as fh:
            subprocess.Popen(["clickhouse", "server", f"--config-file={CFG_XML}", "--", f"--path={CH_DATA}/", f"--http_port={CH_HTTP}", f"--tcp_port={CH_TCP}", "--mysql_port=", "--postgresql_port=",
                              "--listen_host=127.0.0.1", f"--logger.log={CH_DATA}/ch.log", f"--logger.errorlog={CH_DATA}/ch.err.log", "--logger.level=warning", "--logger.console=0"],
                             cwd=CH_DATA, stdout=fh, stderr=subprocess.STDOUT, start_new_session=True)
        for _ in range(240):
            if ch_up(): break
            time.sleep(0.5)
    print("ch", ch_up())

def stop():
    subprocess.run(["pkill", "-f", "--", f"--http_port={CH_HTTP} "], capture_output=True)

def env_json():
    import zstandard, duckdb, pyarrow, numpy
    sh = lambda *a: subprocess.run(list(a), capture_output=True, text=True).stdout.strip()
    d = dict(date=time.strftime("%Y-%m-%d %H:%M:%S %Z"), machine=platform.platform(), cpu=sh("sysctl", "-n", "machdep.cpu.brand_string"), ncpu=os.cpu_count(), mem_bytes=int(sh("sysctl", "-n", "hw.memsize")),
             python=platform.python_version(), zstandard=zstandard.__version__, pyarrow=pyarrow.__version__, numpy=numpy.__version__, clickhouse=sh("clickhouse", "--version"), loadavg=os.getloadavg(),
             note="macOS laptop, desktop background load; private CH 58523/59400 (rev9), bytes-only experiments")
    os.makedirs(OUT, exist_ok=True); json.dump(d, open(os.path.join(OUT, "env.json"), "w"), indent=1); return d

if __name__ == "__main__":
    {"start": start, "stop": stop, "status": lambda: print("ch", ch_up())}[sys.argv[1]]()
    if sys.argv[1] == "start": print(env_json())
