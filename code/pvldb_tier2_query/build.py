"""Build request/message tables for query logs A (ohs21) and B (v2r0421), session key, timestamp ('real') input order,
fully merged, with the paper's B16 (ZSTD(3,24), 16 MiB) and B128 (ZSTD(3,27), 128 MiB) configurations, then add skip indexes.
One database per (log, setting, view) because make_tables() drops sibling tables in its database.
Usage: python build.py [tag ...]"""
import sys, os, json, time
import common as X
H = X.H
def add_indexes(c, db, view, names):
    t, col = X.INDEX_COL[view]
    have = {r[0] for r in c.query(f"select name from system.data_skipping_indices where database='{db}' and table='{t}'").result_rows}
    for name in names:
        spec = X.INDEX_VARIANTS[name]
        if "ix_" + name in have: continue
        t0 = time.time()
        c.command(f"alter table {db}.{t} add index ix_{name} {col} type {spec} granularity 1")
        c.command(f"alter table {db}.{t} materialize index ix_{name}", settings={"mutations_sync": 2})
        print("  index", db, t, name, round(time.time() - t0, 1), "s", flush=True)
def main(tags):
    X.assert_disk()
    H.start()
    csv_path = os.path.join(X.RAW, "build_cells.csv")
    for tag in tags:
        W = H.Win(tag, orders=("real",))
        for setting, cfg in X.SCOPES.items():
            for view in ("req", "msg"):
                db = X.dbname(tag, setting, view)
                c = H.chc(); exists = int(c.command(f"select count() from system.tables where database='{db}'")) > 0; c.close()
                if not exists:
                    rows = H.run_cell(None, W, "real", view, "sess", dict(cfg), csv_path, {}, DBN=db, keep=True)
                    print("built", db, rows[-1]["bytes"], "parts", rows[-1]["parts"], "failed", rows[-1]["failed_all"], flush=True)
                c = H.chc(); add_indexes(c, db, view, X.IDX_BY_SETTING[setting]); c.close()
                X.assert_disk(1.5)
    print("work dir GB", X.dir_gb(X.WORK), "free GB", X.df_free_gb())
if __name__ == "__main__":
    main(sys.argv[1:] or list(X.TAGS))
