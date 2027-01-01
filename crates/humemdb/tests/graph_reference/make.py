# /// script
# requires-python = ">=3.12"
# dependencies = ["networkx==3.7", "scipy"]
# ///
"""The graph of tests/graph_algorithms.rs and what networkx says about it.

Run: uv run crates/humemdb/tests/graph_reference/make.py
"""

import random
from pathlib import Path

import networkx as nx

here = Path(__file__).parent
rng = random.Random(1369)
nodes = [("person", i) for i in range(60)] + [("post", i) for i in range(30)]


def block(label, i):
    """Two blocks that no relationship joins; the last three of each label are isolated."""
    if i >= (57 if label == "person" else 27):
        return None
    return i % 3 == 0


edges = []
while len(edges) < 150:
    a, b = rng.choice(nodes), rng.choice(nodes)
    # the pairs that the type `link` joins, and no post to post
    if a[0] == "post" and b[0] == "post":
        continue
    if block(*a) is None or block(*a) != block(*b):
        continue
    edges.append((a, b))
# a self-loop and a relationship that is there twice
edges += [(("person", 1), ("person", 1)), edges[0], edges[0]]

graph = nx.MultiDiGraph()
graph.add_nodes_from(nodes)
graph.add_edges_from(edges)
rank = nx.pagerank(graph, alpha=0.85, tol=1e-14, max_iter=1000)
first = {n: i for i, n in enumerate(nodes)}
components = sorted(nx.weakly_connected_components(graph), key=lambda c: min(first[n] for n in c))
group = {n: g for g, members in enumerate(components) for n in members}

(here / "edges.csv").write_text("".join(f"{a},{i},{b},{j}\n" for (a, i), (b, j) in edges))
(here / "expected.csv").write_text("".join(f"{n[0]},{n[1]},{rank[n]:.12f},{group[n]}\n" for n in nodes))
