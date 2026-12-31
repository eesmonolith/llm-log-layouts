"""Deterministic schedules for the local Apr 21 follow-up."""
import itertools
import random

SEED = 20261227
N = 160
Q2 = (0, 8, 16, 28, 40, 80, 160)
CLIENTS = (1, 4, 32)
VIEWS = ('typ', 'msg')
ROUNDS = (1, 2, 3)
GRID = list(itertools.product(CLIENTS, Q2))


def order(round_number):
    first = GRID.copy()
    random.Random(SEED).shuffle(first)
    cells = GRID.copy()
    random.Random(SEED + round_number).shuffle(cells)
    for pair, (clients, count) in enumerate(cells, 1):
        reverse = (first.index((clients, count)) + round_number) % 2
        yield pair, clients, count, VIEWS[::-1] if reverse else VIEWS


def serial(round_number):
    rng = random.Random(SEED + 100 * round_number)
    calls = [('Q1', j) for j in range(50)] + [('Q2', j % 3) for j in range(9)]
    rng.shuffle(calls)
    return calls


def schedule(round_number, count):
    probes = list(range(50))
    random.Random(SEED + 500).shuffle(probes)
    start = (round_number - 1) * (N - count)
    calls = [('Q1', probes[j % 50]) for j in range(start, start + N - count)]
    calls += [('Q2', (j + round_number - 1) % 3) for j in range(count)]
    random.Random(SEED + 1000 * round_number + count).shuffle(calls)
    return calls


def validate():
    from collections import Counter
    for run in ROUNDS:
        assert sorted((n, q) for _, n, q, _ in order(run)) == GRID
        assert Counter(k for k, _ in serial(run)) == {'Q1': 50, 'Q2': 9}
    for n, count in GRID:
        assert N % n == 0
        frequencies = [0] * 3
        for run in ROUNDS:
            calls = schedule(run, count)
            assert len(calls) == N and sum(k == 'Q2' for k, _ in calls) == count
            for kind, size in [('Q1', 50), ('Q2', 3)]:
                totals = [calls.count((kind, i)) for i in range(size)]
                assert max(totals) - min(totals) <= 1
                if kind == 'Q2':
                    frequencies = [x + y for x, y in zip(frequencies, totals)]
        assert frequencies == [count] * 3


if __name__ == '__main__':
    validate()
    print('Schedules validated')
