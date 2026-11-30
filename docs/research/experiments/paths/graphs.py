"""Small directed multigraphs, the same for every database. Every generator is deterministic.

A graph is a node count and a list of (relationship id, source, destination).
"""

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class Graph:
    name: str
    n: int
    edges: tuple

    @property
    def m(self):
        return len(self.edges)


def _graph(name, n, pairs):
    return Graph(name, n, tuple((i, a, b) for i, (a, b) in enumerate(pairs)))


def chain(n):
    return _graph(f"chain-{n}", n, [(i, i + 1) for i in range(n - 1)])


def ring(n):
    return _graph(f"ring-{n}", n, [(i, (i + 1) % n) for i in range(n)])


def complete(n):
    """Every ordered pair of different nodes."""
    return _graph(f"complete-{n}", n, [(a, b) for a in range(n) for b in range(n) if a != b])


def diamonds(k):
    """k diamonds in a row: 2**k paths from node 0 to the last node, all of length 2k."""
    pairs = []
    top = 0
    nxt = 1
    for _ in range(k):
        left, right, bottom = nxt, nxt + 1, nxt + 2
        pairs += [(top, left), (top, right), (left, bottom), (right, bottom)]
        top, nxt = bottom, nxt + 3
    return _graph(f"diamonds-{k}", nxt, pairs)


def parallel(length, width):
    """A chain where every step has `width` parallel relationships."""
    return _graph(f"parallel-{length}x{width}", length + 1, [(i, i + 1) for i in range(length) for _ in range(width)])


def grid(side):
    """A side x side grid with relationships to the right and down (no cycles)."""
    pairs = []
    for r in range(side):
        for c in range(side):
            v = r * side + c
            if c + 1 < side:
                pairs.append((v, v + 1))
            if r + 1 < side:
                pairs.append((v, v + side))
    return _graph(f"grid-{side}", side * side, pairs)


def hub(degree):
    """Node 0 is a hub with a relationship to and from each of `degree` other nodes."""
    pairs = []
    for v in range(1, degree + 1):
        pairs += [(0, v), (v, 0)]
    return _graph(f"hub-{degree}", degree + 1, pairs)


def social(n, out_degree, seed=7):
    """Each node has `out_degree` relationships to skewed targets (parallel ones allowed, no self loops)."""
    rng = random.Random(seed)
    weights = [1 / (i + 10) ** 0.8 for i in range(n)]
    order = list(range(n))
    rng.shuffle(order)
    targets = rng.choices(order, weights=weights, k=out_degree * n)
    pairs = []
    for a in range(n):
        for j in range(out_degree):
            b = targets[a * out_degree + j]
            if b == a:
                b = (b + 1) % n
            pairs.append((a, b))
    return _graph(f"social-{n}x{out_degree}", n, pairs)


def random_multi(seed):
    """A tiny random graph with self loops, parallel relationships and unreachable parts."""
    rng = random.Random(1000 + seed)
    n = rng.randint(2, 7)
    m = rng.randint(1, 12)
    pairs = [(rng.randrange(n), rng.randrange(n)) for _ in range(m)]
    return _graph(f"random-{seed}", n, pairs)
