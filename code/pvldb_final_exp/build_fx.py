"""Build request (req), message (msg) and typed-request (typ) tables for a log at Default/B16/B128, session key, timestamp ('real') input order, fully merged.
One database per (log, setting, layout). Usage: build_fx.py TAG LAYOUTS SETTINGS   e.g. build_fx.py v2r0421 req,msg,typ Default,B16,B128"""
import sys, os
import common_fx as F, typed  # noqa
H = F.H
def main(tag, layouts, settings):
    F.guard(); H.start(); W = H.Win(tag, orders=("real",)); csvp = os.path.join(F.RAW, "build_cells.csv")
    for s in settings:
        for lay in layouts:
            F.guard(); db = F.dbn(tag, s, lay); c = H.chc(); ex = int(c.command(f"select count() from system.tables where database='{db}'")); c.close()
            if ex: print("exists", db); continue
            try:
                rows = H.run_cell(None, W, "real", lay if lay in ("msg", "typ", "dlt") else "req", "sess", dict(F.CFGS[s]), csvp, dict(layout=lay, setting=s), DBN=db, keep=True)
                print("built", db, "bytes", rows[-1]["bytes"], "parts", rows[-1]["parts"], "failed_merges", rows[-1]["failed_all"], "free GB", round(F.free_gb(), 1), flush=True)
            except Exception as e:
                print("BUILD FAILED", db, type(e).__name__, str(e)[:300], flush=True)
                with open(os.path.join(F.RAW, "build_failures.txt"), "a") as f: f.write(f"{db}\t{type(e).__name__}\t{str(e)[:400]}\n")
                import time; time.sleep(3)
                if not H.ch_up(): H.start()
if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2].split(","), sys.argv[3].split(","))
