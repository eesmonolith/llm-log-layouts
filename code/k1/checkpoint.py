"""Optimal checkpoint placement on one session's edit chain (Theorem 2 in design_K1.md).

Request t is stored either as a full checkpoint (cost full[t]) or as an edit script against
request t-1 (cost delta[t]). Reconstructing t from the nearest checkpoint c <= t costs
rc(c, t) = sum_{k=c..t} n[k] (each replay step materialises a list of n[k] ids).
Problem MinStorage-MaxRecon: choose C (0 in C) minimising sum_{c in C} full[c] +
sum_{t not in C} delta[t] subject to rc(c(t), t) <= R for all t.

Segments between consecutive checkpoints are independent, so a 1-D DP is exact.
"""
from __future__ import annotations

import itertools
from collections import deque


def place_checkpoints(full, delta, n, R):
    """Exact DP. O(T) amortised with a monotone deque. Returns sorted checkpoint list.
    If some n[t] > R the bound is infeasible at t; we then allow rc(t,t)=n[t] (forced
    checkpoint), i.e. R_eff(t) = max(R, n[t])."""
    T = len(full)
    if T == 0:
        return []
    if R is None:
        return [0]
    P = [0] * (T + 1)  # P[i] = sum delta[0..i-1]
    N = [0] * (T + 1)
    for i in range(T):
        P[i + 1] = P[i] + delta[i]
        N[i + 1] = N[i] + n[i]
    INF = float("inf")
    opt = [INF] * (T + 1)
    arg = [-1] * (T + 1)
    opt[0] = 0
    # key(c) = opt[c] + full[c] - P[c+1]; cost(c,e) = key(c) + P[e+1]
    dq: deque = deque()
    lo = 0
    for e in range(T):
        kc = opt[e] + full[e] - P[e + 1]
        while dq and dq[-1][0] >= kc:
            dq.pop()
        dq.append((kc, e))
        while N[e + 1] - N[lo] > R and lo < e:
            lo += 1
        while dq[0][1] < lo:
            dq.popleft()
        k, c = dq[0]
        opt[e + 1] = k + P[e + 1]
        arg[e + 1] = c
    cks = []
    e = T
    while e > 0:
        c = arg[e]
        cks.append(c)
        e = c
    return sorted(cks)


def storage_cost(C, full, delta):
    S = set(C)
    return sum(full[t] if t in S else delta[t] for t in range(len(full)))


def max_recon(C, n):
    S = sorted(C)
    worst = 0
    acc = 0
    for t in range(len(n)):
        if t in S:
            acc = 0
        acc += n[t]
        worst = max(worst, acc)
    return worst


def brute_force(full, delta, n, R):
    T = len(full)
    best, bestC = float("inf"), None
    for mask in range(1 << (T - 1)):
        C = [0] + [t for t in range(1, T) if mask >> (t - 1) & 1]
        ok = True
        acc = 0
        S = set(C)
        for t in range(T):
            acc = n[t] if t in S else acc + n[t]
            if acc > R and t not in S:
                ok = False
                break
        if ok:
            c = storage_cost(C, full, delta)
            if c < best:
                best, bestC = c, C
    return best, bestC


def min_sum_recon_under_budget(full, delta, n, S):
    """Dual problem: minimise sum_t rc(c(t),t) s.t. storage <= S. Pseudo-polynomial DP
    O(T^2 * S) over integer costs (reference implementation; small T only)."""
    T = len(full)
    INF = float("inf")
    # F[e][s] = min sum-recon for requests 0..e-1 with storage s, last segment ends at e-1
    F = [dict() for _ in range(T + 1)]
    F[0][0] = 0
    for c in range(T):
        for s0, v0 in F[c].items():
            st, rcsum, run = s0 + full[c], v0, 0
            for e in range(c, T):
                if e > c:
                    st += delta[e]
                run += n[e]
                rcsum += run
                if st > S:
                    break
                if rcsum < F[e + 1].get(st, INF):
                    F[e + 1][st] = rcsum
    return min(F[T].values()) if F[T] else None


__all__ = ["place_checkpoints", "brute_force", "storage_cost", "max_recon",
           "min_sum_recon_under_budget", "itertools"]
