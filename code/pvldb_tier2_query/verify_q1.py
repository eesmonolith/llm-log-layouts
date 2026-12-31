"""Full-table check that the server-side reassembly is byte-identical to the request table for EVERY request (not just the 50 probes):
compares sipHash128(rebuilt) with sipHash128(body) per (sid, turn), entirely inside ClickHouse. Writes results/pvldb_tier2_query/q1_full_verify.csv"""
import sys, csv, os, time
import common as X, q1sql
H = X.H
def main(tags, settings):
    H.start(); out = os.path.join(X.OUT, "q1_full_verify.csv"); new = not os.path.exists(out)
    f = open(out, "a", newline=""); w = csv.writer(f)
    if new: w.writerow(["tag", "setting", "requests_request_table", "requests_rebuilt", "joined", "identical", "seconds"])
    for tag in tags:
        for st in settings:
            dbr, dbm = X.dbname(tag, st, "req"), X.dbname(tag, st, "msg"); c = H.chc()
            t0 = time.time()
            nreq = int(c.command(f"select count() from {dbr}.arr_api")); nrb = int(c.command(f"select count() from {dbm}.arr_req"))
            K = 16; tot = 0; same = 0
            for k in range(K):
                flt = f"mod(cityHash64(sid), {K}) = {k}"
                sql = f"""select count(), countIf(x.h = a.h) from (
  select sid, turn, sipHash128(concat('[', arrayStringConcat(arrayMap(p -> p.2, arraySort(p -> p.1, groupArray((pos, j)))), ','), ']')) as h from (
    select r.sid as sid, r.turn as turn, r.pos as pos, m.j as j from (
      select sid, turn, arrayJoin(arrayEnumerate(ords)) as pos, ords[pos] as ord from {dbm}.arr_req where {flt}) as r
    inner join (select sid, ord, {q1sql.MSG(dbm)} as j from {dbm}.arr_msg where {flt}) as m on r.sid = m.sid and r.ord = m.ord)
  group by sid, turn) as x
  inner join (select sid, turn, sipHash128(body) as h from {dbr}.arr_api where {flt}) as a on a.sid = x.sid and a.turn = x.turn"""
                r = c.query(sql, settings=dict(q1sql.JSETTINGS, max_memory_usage=5_000_000_000, max_execution_time=1800)).result_rows[0]
                tot += int(r[0]); same += int(r[1])
            r = (tot, same)
            w.writerow([tag, st, nreq, nrb, int(r[0]), int(r[1]), round(time.time() - t0, 1)]); f.flush()
            print(tag, st, nreq, nrb, r, flush=True)
if __name__ == "__main__":
    main(sys.argv[1].split(","), sys.argv[2].split(","))
