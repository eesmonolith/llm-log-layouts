"""Record hardware / software versions and the live PostgreSQL and ClickHouse configuration for rev5 -> results/eab/rev5/env.json (python -I)."""
import os as _os
import json, os, platform, subprocess, sys, time
import psutil, psycopg, numpy, pyarrow, duckdb, zstandard, clickhouse_connect
ROOT = _os.environ.get("EAB_ROOT", ".") + ""
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
pg = psycopg.connect("host=127.0.0.1 port=%s user=eab dbname=eab" % __import__("os").environ.get("EAB_PG_PORT", "55432"), autocommit=True)
nd = pg.execute("select name, setting, unit, source from pg_settings where source not in ('default','override') order by name").fetchall()
ver = pg.execute("select version()").fetchone()[0]
ch = clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default")
chv = ch.query("select version()").result_rows[0][0]
chs = ch.query("select name, value from system.settings where changed order by name").result_rows
chm = ch.query("select name, value from system.merge_tree_settings where changed order by name").result_rows
env = dict(time=time.strftime("%Y-%m-%dT%H:%M:%S%z"), platform=platform.platform(), machine=platform.machine(), python=platform.python_version(), cpu=sh("sysctl -n machdep.cpu.brand_string"),
           cores_logical=os.cpu_count(), ram_bytes=psutil.virtual_memory().total, os=sh("sw_vers | tr '\\n' ';'"), disk_free_bytes=psutil.disk_usage(ROOT).free,
           libs=dict(duckdb=duckdb.__version__, pyarrow=pyarrow.__version__, zstandard=zstandard.__version__, zstd_lib=".".join(map(str, zstandard.ZSTD_VERSION)), psycopg=psycopg.__version__,
                     clickhouse_connect=clickhouse_connect.__version__, numpy=numpy.__version__, psutil=psutil.__version__),
           postgresql=dict(version=ver, non_default_settings=[dict(name=a, setting=b, unit=c, source=d) for a, b, c, d in nd],
                           postgresql_auto_conf=open(os.path.join(ROOT, "processed/eab/pg_data/postgresql.auto.conf")).read()),
           clickhouse=dict(version=chv, changed_settings=dict(chs), changed_merge_tree_settings=dict(chm)),
           loadavg=os.getloadavg(), note="PG config: see results/eab/rev5/REPORT.md Task 2 (resolution of the 2GB/256MB vs 1GB/64MB discrepancy)")
os.makedirs(os.path.join(ROOT, "results/eab/rev5"), exist_ok=True)
json.dump(env, open(os.path.join(ROOT, "results/eab/rev5/env.json"), "w"), indent=1)
print(json.dumps({k: env[k] for k in ("cpu", "ram_bytes", "libs")}), [x for x in env["postgresql"]["non_default_settings"] if x["name"] in ("shared_buffers", "work_mem", "maintenance_work_mem", "max_parallel_workers_per_gather", "synchronous_commit", "jit", "default_toast_compression")])
