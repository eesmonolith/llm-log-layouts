"""Diagnostic for rev6 Task B: EXPLAIN (ANALYZE, BUFFERS) of the like query on the PG request view with pg_trgm GIN (lz4): candidate rows from the index vs rows that contain the pattern.
usage: python -I code/eab_rev6/dbexpert_pg_explain.py  -> results/eab/rev6/dbexpert/raw/pg_api_trgm_explain.txt"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import dbexpert_common as K
from eab.systems import pg as PG
obj = PG.PGApi("lz4"); x = obj.x; x("set maintenance_work_mem = '4GB'"); obj.build(K.D)
x(f"create index dbx_trgm on {obj.t} using gin (body gin_trgm_ops)"); x(f"analyze {obj.t}")
out = []
try:
    for k, p in K.PATS.items():
        out.append(f"=== {k}: {p}")
        out.append("rows whose body contains the pattern (exact): %d of %d" % (x(f"select count(*) from {obj.t} where strpos(body, '{p}') > 0")[0][0], x(f"select count(*) from {obj.t}")[0][0]))
        for r in x(f"explain (analyze, buffers, costs off, timing off) select distinct sid from {obj.t} where body like '%{p}%' and exists (select 1 from json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e where strpos(e->>'content', '{p}') > 0)"):
            out.append(r[0])
finally:
    x(f"drop table if exists {obj.t}")
open(os.path.join(K.RAW, "pg_api_trgm_explain.txt"), "w").write("\n".join(out)); print("\n".join(out))
