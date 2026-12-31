from common import *
p,out=init(sys.argv[1])
assert not p.exists() and not out.exists()
p.mkdir(mode=0o700);out.mkdir()
with server() as spec:
    c=H.chc()
    print(spec['version'],flush=True)
    for v in VIEWS:
        db='fact_'+v
        c.command('CREATE DATABASE '+db)
        H.make_tables(c,v,'sess',CFG,db)
        t,expr=COLS[v]
        c.command(f"ALTER TABLE {db}.{t} ADD INDEX ix {expr} TYPE {IX} GRANULARITY 1")
        if v=='req':
            c.command(f"""INSERT INTO {db}.{t}(sid,body) VALUES ('s','[{{"content":"abcdefghijkl"}}]')""")
        elif v=='typ':
            c.command(f"INSERT INTO {db}.{t}(sid,msgs) VALUES ('s',[('a','abcdefghijkl',NULL,1,1,'')])")
        else:
            c.command(f"INSERT INTO {db}.{t}(sid,content) VALUES ('s','abcdefghijkl')")
        for idx in (0,1):
            print(v,idx,plans(c,v,idx,'bcdefg'))
            assert c.query(sql(v),parameters={'p':'bcdefg'},settings=cfg(idx)).result_rows==[('s',)]
    c.close()
