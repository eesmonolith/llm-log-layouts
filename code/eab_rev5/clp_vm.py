"""Run inside the Lima VM (python3): compress one exported view with clp-s, time it, measure archive bytes, run the Q2-sub equivalent search and compare with the oracle.
usage: python3 clp_vm.py <indir> <view req|msg|idx> <workdir>
Q2-sub equivalent: sessions with a message whose content contains the pattern (KQL substring: messages.content / m.content : "*pat*"), distinct sid, compared with q2_sub_oracle.json."""
import json, os, subprocess, sys, time, shutil
indir, view, work = sys.argv[1:4]
arch = os.path.join(work, "arch_" + view); shutil.rmtree(arch, ignore_errors=True); os.makedirs(work, exist_ok=True)
src = os.path.join(indir, view + ".jsonl")
t0 = time.perf_counter(); r = subprocess.run(["clp-s", "c", arch, src], capture_output=True, text=True); ct = time.perf_counter() - t0
if r.returncode: print(json.dumps(dict(view=view, error="compress rc=%d %s" % (r.returncode, r.stderr[-300:])))); sys.exit(0)
size = sum(os.path.getsize(os.path.join(dp, f)) for dp, _, fs in os.walk(arch) for f in fs)
res = dict(view=view, input_bytes=os.path.getsize(src), archive_bytes=size, compress_s=round(ct, 2), archives=len([f for f in os.listdir(arch)]))
if view in ("req", "msg"):
    o = json.load(open(os.path.join(indir, "q2_sub_oracle.json"))); pat = o["pattern"]
    esc = pat.replace("\\", "\\\\").replace('"', '\\"').replace("*", "\\*").replace("?", "\\?")
    col = "messages.content" if view == "req" else "m.content"
    q = '%s: "*%s*"' % (col, esc)
    times = []; got = None
    for rep in range(4):
        t0 = time.perf_counter()
        p = subprocess.Popen(["clp-s", "s", arch, q], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        sids = set(); n = 0
        for line in p.stdout:
            n += 1
            try: sids.add(json.loads(line)["sid"])
            except Exception: pass
        p.wait(); times.append(time.perf_counter() - t0)
        if got is None: got = (sids, n, p.returncode, p.stderr.read()[-200:])
    res.update(q2_sub_rc=got[2], q2_matches_records=got[1], q2_sub_sessions=len(got[0]), oracle_sessions=len(o["sids"]), q2_sub_equal=sorted(got[0]) == o["sids"],
               q2_first_ms=round(times[0] * 1000, 1), q2_warm_p50_ms=round(sorted(times[1:])[1] * 1000, 1), q2_warm_max_ms=round(max(times[1:]) * 1000, 1), q2_err=got[3])
print(json.dumps(res))
