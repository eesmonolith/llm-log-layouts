"""Assemble results/eab/rev6/a0/a0_rates.csv from part_*.json and per_session_*.csv written by a0_violation.py.
usage: python -I code/eab_rev6/a0_assemble.py"""
import json, csv, os
D = os.path.join(os.environ["EAB_ROOT"], "results", "eab", "rev6", "a0")   # work tree, never the released artifact/results
order = ["exgentic_d0224", "exgentic_d0128", "exgentic_v2d0224", "exgentic_v2d0503", "exgentic_v2d0128", "openhands_ohs21", "openhands_ohs22",
         "studychat_full_pop", "wildchat_real_day_20231029", "wildchat_real_week_20230605", "wildchat_real_week_20240331"]
rs = []
for t in order:
    if not os.path.exists(f"{D}/part_{t}.json"): continue   # window not staged
    r = json.load(open(f"{D}/part_{t}.json"))
    ps = list(csv.DictReader(open(f"{D}/per_session_{t}.csv")))
    r["frac_requests_excl_echo"] = (r["mutated_requests"] - r["n_echo"]) / r["requests"]
    r["frac_requests_excl_echo_interleave_disjoint"] = r["mutated_nonecho_nonint"] / r["requests"]
    r["sessions_mut_excl_echo"] = sum(1 for x in ps if int(x["n_mut"]) - int(x["n_echo"]) > 0)
    r["frac_sessions_excl_echo"] = r["sessions_mut_excl_echo"] / r["sessions"]
    r["sessions_mut_excl_echo_int_disj"] = sum(1 for x in ps if int(x["n_mut"]) - int(x["n_echo"]) - int(x["n_interleave"]) - int(x["n_disjoint"]) > 0)
    r["frac_sessions_excl_echo_int_disj"] = r["sessions_mut_excl_echo_int_disj"] / r["sessions"]
    rs.append(r)
w = csv.DictWriter(open(f"{D}/a0_rates.csv", "w", newline=""), fieldnames=list(rs[0])); w.writeheader(); w.writerows(rs)
for r in rs: print(r["workload"], r["frac_sessions"], r["frac_sessions_excl_echo"], r["frac_sessions_excl_echo_int_disj"])
