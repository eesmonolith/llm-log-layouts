"""Serial VM supervisor for the explicitly authorized rev11 experiments.

Only aggregate results/logs under --out are collected. Private staged inputs
and query patterns remain on the VM. Run under an outer timeout.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--plan-only", action="store_true")
    args = ap.parse_args()
    here = Path(__file__).resolve().parent
    py = Path.home() / "llm-log-layouts/artifact/.venv/bin/python"
    root = Path.home() / "llm-log-layouts/work"
    out = args.out.resolve()
    practical_env = dict(os.environ, EAB_ROOT=str(root), EAB11_OUT=str(out / "practical"),
                         EAB11_PATTERN_DIR=str(root / "rev11/private_patterns"),
                         EAB10_MEMGB="60", EAB10_POOL="16", EAB10_POOL_ZERO="0",
                         PRACTICAL_CPUS="0-15", PRACTICAL_TIMEOUT="10800")
    byte_env = dict(os.environ, EAB_ROOT=str(root), EAB10_OUT=str(out),
                    EAB10_SLOT="7", EAB10_POOL="4", EAB10_POOL_ZERO="1", EAB10_MEMGB="30")
    datasets = ["swe_agent:full3g_r4", "swe_rebench:full10g_v2"]
    stages = [("preflight", [str(py), "-I", str(here / "practical.py"),
               "--run-id", args.run_id, "--prepare-patterns", "--validate-only"], practical_env),
              ("practical", ["bash", str(here / "practical_run.sh"),
               "--run-id", args.run_id, "--max-runtime-seconds", "10200"], practical_env)]
    # Predictions are frozen before any new E7 database measurements.
    for dataset in datasets:
        tag = dataset.split(":")[1]
        stages.append(("model_" + tag, ["taskset", "-c", "0-15", str(py), "-I",
                       str(here / "model_e7.py"), "predict", dataset, "--wins", "27",
                       "--out", str(out / "model_e7")], byte_env))
    for dataset in datasets:
        tag = dataset.split(":")[1]
        stages.append(("e7_" + tag, ["taskset", "-c", "0-15", str(py), "-I",
                       str(here / "e7_robustness.py"), dataset, "--skip-bulk",
                       "--out", str(out / "e7")], byte_env))
    stages.append(("model_summary", [str(py), "-I", str(here / "model_e7.py"), "summarize",
                   "--predictions", *[str(out / "model_e7" / ("model_predictions_" + d.split(":")[1] + ".csv")) for d in datasets],
                   "--cells", str(out / "e7/e7_cells_slot7.csv"),
                   "--out", str(out / "model_e7")], byte_env))
    if args.plan_only:
        print(json.dumps([dict(stage=n, command=c) for n, c, _ in stages], indent=2))
        return
    out.mkdir(parents=True, exist_ok=True)
    status_path = out / "suite_status.json"
    if status_path.exists():
        raise SystemExit("Suite status already exists; choose a new run directory")
    logs = out / "logs"
    logs.mkdir()
    state = dict(run_id=args.run_id, state="running", started_utc=utcnow(), stages=[],
                 order="P0 timed work first; predictions before E7 measurements",
                 source_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                for p in here.glob("*") if p.is_file()})

    def save():
        temp = status_path.with_suffix(".tmp")
        temp.write_text(json.dumps(state, indent=2) + "\n")
        temp.replace(status_path)

    def terminate(signum, _frame):
        raise RuntimeError("supervisor received signal " + str(signum))

    signal.signal(signal.SIGTERM, terminate)
    save()
    try:
        for name, command, env in stages:
            state["stage"] = name
            record = dict(stage=name, started_utc=utcnow(), state="running")
            state["stages"].append(record)
            save()
            print(utcnow(), "START", name, flush=True)
            with (logs / (name + ".log")).open("x") as log:
                result = subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT)
            record.update(returncode=result.returncode, ended_utc=utcnow(),
                          state="complete" if result.returncode == 0 else "failed")
            save()
            if name.startswith("e7_"):
                subprocess.run([str(py), "-I", str(here.parent / "eab_rev10/common10.py"), "stop"],
                               env=byte_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if result.returncode != 0:
                raise RuntimeError("stage failed: " + name)
            print(utcnow(), "COMPLETE", name, flush=True)
        with (out / "e7/e7_cells_slot7.csv").open() as handle:
            finals = [r for r in csv.DictReader(handle) if r["state"] == "final"]
        keys = [(r["tag"], int(float(r["seed"])), float(r["target_Na"]), r["key"]) for r in finals]
        expected = {(d.split(":")[1], seed, target, key) for d in datasets
                    for seed in (1, 2, 3) for target in (100.0, 400.0) for key in ("sess", "time")}
        if len(keys) != 24 or set(keys) != expected:
            raise RuntimeError("Incomplete or duplicate E7 cells")
        with (out / "model_e7/model_e7_relative.csv").open() as handle:
            relative = list(csv.DictReader(handle))
        if len(relative) != 18:
            raise RuntimeError("Incomplete E7 model comparison")
        state["validation"] = dict(e7_final_cells=len(finals), model_relative_rows=len(relative),
                                   e7_failed_merge_events=sum(int(r["failed_all"]) for r in finals))
        state.update(state="complete", ended_utc=utcnow())
        save()
    except BaseException as exc:
        state.update(state="failed", ended_utc=utcnow(), error_type=type(exc).__name__)
        save()
        raise
    finally:
        # SLOT7 is allocated exclusively to this suite by the root preflight.
        subprocess.run([str(py), "-I", str(here.parent / "eab_rev10/common10.py"), "stop"],
                       env=byte_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
