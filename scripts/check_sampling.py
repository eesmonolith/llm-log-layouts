"""Audit the S1 UTC-day aggregates. The optional original RNG draw needs NumPy."""
import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path


def check(root, redraw):
    data = root / "supplement/data"
    audit = json.loads((data / "sampling.json").read_text(encoding="utf-8"))
    source = data / "S1_screening_days.csv"
    text = source.read_text(encoding="utf-8")
    digest = sha256(text.replace("\n", "\r\n").encode()).hexdigest()
    assert digest == audit["input_hashes"]["results/eab/rev7/windows/day_table.csv"]
    days = list(csv.DictReader(text.splitlines()))
    assert len(days) == len({row["day"] for row in days}) == 21
    assert days == sorted(days, key=lambda r: r["day"])
    ranked = sorted(days, key=lambda r: -int(r["peak_concurrent_sessions"]))
    for rank, row in enumerate(ranked, 1):
        assert rank == int(row["rank_by_peak_concurrency"])
    initial = {r["day"] for r in days if r["staged_as"]}
    eligible = [r["day"] for r in days if not r["staged_as"]
                and int(r["sessions"]) >= 20 and float(r["api_GB_est"]) <= 3.5]
    selected = {r["day"]: r for r in audit["selected"]}
    picked = sorted(d for d, r in selected.items() if r["stratum"] == "random")
    assert len(initial) == 4 and len(eligible) == 13
    assert len(picked) == 3 and set(picked) <= set(eligible)
    assert initial | set(picked) == set(selected) and len(audit["selected"]) == 7
    assert audit["seed"] == 20261102
    windows = json.loads((root / "data/exgentic/windows.json").read_text(encoding="utf-8"))["windows"]
    with (data / "S14_samples.csv").open(encoding="utf-8", newline="") as fp:
        samples = {r["sample"]: r for r in csv.DictReader(fp)}
    for row in days:
        day = row["day"]
        if day not in selected:
            continue
        s = selected[day]
        assert s["stratum"] == ("initial" if day in initial else "random")
        assert s["peak_rank"] == int(row["rank_by_peak_concurrency"])
        assert s["raw_peak"] == int(row["peak_concurrent_sessions"])
        assert s["sessions"] == int(row["sessions"])
        tag = row["staged_as"] or ("v2r" + day[5:].replace("-", ""))
        window = windows[tag]
        assert window["subset"] == "day:" + day
        assert window["sessions"] == s["sessions"] - s["excluded"]
        for key in ("sessions", "requests"):
            assert window[key] == int(samples[tag][key])
    print("S1 verified 21 day ranks, 13 eligible dates and counts for seven staged samples.")
    if redraw:
        import numpy as np
        rng = np.random.default_rng(audit["seed"])
        assert sorted(rng.choice(eligible, 3, replace=False).tolist()) == picked
        print("S1 reproduced the three sampled dates with NumPy", np.__version__)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions must be enabled.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--redraw", action="store_true", help="repeat the original NumPy draw")
    args = parser.parse_args()
    check(args.root, args.redraw)
