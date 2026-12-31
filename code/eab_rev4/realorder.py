"""Real-timestamp arrival order for a staged workload whose requests.parquet carries real per-request event times
(StudyChat: `timestamp` = Unix ms of the user prompt). Replaces the synthetic Exp(1) slot model of
eab_arrival/core.py when N == 0. `active` is defined as in core.arrival_order: number of sessions that have started
(first request <= t) and are not finished (last request >= t) at the moment a request is emitted (including itself)."""
from __future__ import annotations
import numpy as np


def real_order(ws, ts=None):
    ts = np.asarray(ws.req.column("ts").to_numpy(), dtype=np.float64) if ts is None else ts
    assert not np.isnan(ts).any()
    R = len(ts)
    perm = np.lexsort((np.arange(R), ts))
    # within a session the real order must equal the turn order (the API view of turn t contains turns < t)
    pos = np.empty(R, dtype=np.int64)
    pos[perm] = np.arange(R)
    bad = 0
    for s in range(len(ws.n_req)):
        a, b = int(ws.off[s]), int(ws.off[s + 1])
        if b - a > 1 and not (np.diff(pos[a:b]) > 0).all():
            bad += 1
    assert bad == 0, f"{bad} sessions with real order != turn order"
    s_first = np.array([ts[ws.off[s]:ws.off[s + 1]].min() for s in range(len(ws.n_req)) if ws.n_req[s] > 0])
    s_last = np.array([ts[ws.off[s]:ws.off[s + 1]].max() for s in range(len(ws.n_req)) if ws.n_req[s] > 0])
    tt = ts[perm]
    started = np.searchsorted(np.sort(s_first), tt, side="right")
    finished = np.searchsorted(np.sort(s_last), tt, side="left")
    active = (started - finished).astype(np.int32)
    return perm, tt, active


def n_tied(ts):
    return int(len(ts) - len(np.unique(ts)))


def folded_ts(ws, period_s):
    """Session-level time folding of the real trace: every session is shifted back by a whole number of periods so that
    its first request lies in [t0, t0 + period); within-session gaps and the within-period start-time pattern (burstiness,
    diurnal / weekly cycle for period = 1 d / 7 d) stay real, only the density of sessions rises by span / period.
    SEMI-SYNTHETIC (a trace of overlapping periods), reported separately from the real replay."""
    ts = np.asarray(ws.req.column("ts").to_numpy(), dtype=np.float64)
    t0 = ts.min()
    out = ts.copy()
    for s in range(len(ws.n_req)):
        a, b = int(ws.off[s]), int(ws.off[s + 1])
        if b > a:
            k = np.floor((ts[a:b].min() - t0) / period_s)
            out[a:b] = ts[a:b] - k * period_s
    # break ties deterministically by row id (lexsort in real_order)
    return out
