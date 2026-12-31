"""Validate completeness and summarize independent concurrent episodes (no overwrite)."""
import argparse
import csv
import json
from pathlib import Path
import statistics


def rows(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("directory",type=Path)
    a=ap.parse_args()
    manifest=json.loads((a.directory/"manifest.json").read_text())
    args=manifest["arguments"]
    expected={(t,v,s) for t in args["tags"].split(",") for v in args["views"].split(",") for s in args["configs"].split(",")}
    key=lambda r:(r["tag"],r["view"],r["scope"])
    complete=rows(a.directory/"completed.csv")
    assert len(complete)==len(expected) and {key(r) for r in complete}==expected,"incomplete/duplicate cells"
    queries=rows(a.directory/"queries.csv")
    concurrent=rows(a.directory/"concurrent.csv")
    assert len(queries)==8*len(expected),"incomplete serial query grid"
    assert all(r["verified"]=="1" for r in queries+concurrent),"unverified results"
    query_keys={(key(r),r["query"],r["mode"]) for r in queries}
    assert len(query_keys)==len(queries),"duplicate serial query keys"
    threads=[int(x) for x in args["threads"].split(",")]
    concurrent_keys={(key(r),int(r["threads"]),int(r["episode"])) for r in concurrent}
    expected_concurrent={(k,t,e) for k in expected for t in threads for e in range(args["episodes"])}
    assert len(concurrent_keys)==len(concurrent) and concurrent_keys==expected_concurrent,"incomplete/duplicate episodes"
    assert all(r["errors"]=="0" and r["hwm_reset_verified"]=="1" for r in concurrent)
    out=[]
    for cell in sorted(expected):
        for t in threads:
            selected=[r for r in concurrent if key(r)==cell and int(r["threads"])==t]
            rec=dict(zip(["tag","view","scope"],cell),threads=t,episodes=len(selected))
            for metric in ["ops_per_s","p50_ms","p95_ms","sampled_peak_rss_B","kernel_hwm_B","idle_rss_B","query_mem_max_B"]:
                vals=[float(r[metric]) for r in selected]
                rec.update({metric+"_median":statistics.median(vals),metric+"_min":min(vals),metric+"_max":max(vals)})
            out.append(rec)
    with (a.directory/"concurrent_summary.csv").open("x",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(out[0]))
        w.writeheader()
        w.writerows(out)
    print(json.dumps(dict(validated_cells=len(expected),serial_rows=len(queries),concurrent_episodes=len(concurrent))))


if __name__=="__main__":
    main()
