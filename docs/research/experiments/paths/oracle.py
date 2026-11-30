"""The reference answers: plain breadth-first searches in Python, no SQL.

direction "out" follows a relationship from source to destination. direction "any" follows it either
way, and a self loop counts once (as an undirected Cypher pattern does).

semantics:
  walk     nodes and relationships may repeat
  trail    no relationship twice (Cypher's default)
  acyclic  no node twice (GQL ACYCLIC)
"""

from collections import Counter, deque


class TooMany(Exception):
    pass


def adjacency(graph, direction="out"):
    adj = [[] for _ in range(graph.n)]
    for eid, a, b in graph.edges:
        adj[a].append((eid, b))
        if direction == "any" and a != b:
            adj[b].append((eid, a))
    return adj


def walk_counts(graph, start, depth, direction="out"):
    """[Counter(end -> number of walks) for lengths 0..depth]. Exact and cheap for any depth."""
    adj = adjacency(graph, direction)
    levels = [Counter({start: 1})]
    for _ in range(depth):
        nxt = Counter()
        for node, count in levels[-1].items():
            for _eid, other in adj[node]:
                nxt[other] += count
        levels.append(nxt)
    return levels


def paths(graph, start, lo, hi, semantics, direction="out", budget=3_000_000):
    """Counter((end, length) -> number of paths) for lengths lo..hi, level by level."""
    if semantics == "walk":
        levels = walk_counts(graph, start, hi, direction)
        return Counter({(node, d): c for d in range(lo, hi + 1) for node, c in levels[d].items()})
    adj = adjacency(graph, direction)
    out = Counter()
    # A state is (node, bit set of used relationships or nodes). One state per path.
    level = [(start, 1 << start if semantics == "acyclic" else 0)]
    seen = 1
    for d in range(0, hi + 1):
        if d >= lo:
            for node, _used in level:
                out[(node, d)] += 1
        if d == hi:
            break
        nxt = []
        for node, used in level:
            for eid, other in adj[node]:
                bit = 1 << (other if semantics == "acyclic" else eid)
                if not used & bit:
                    nxt.append((other, used | bit))
            if seen + len(nxt) > budget:
                raise TooMany(f"more than {budget} paths")
        seen += len(nxt)
        level = nxt
        if not level:
            break
    return out


def rows_per_depth(graph, start, hi, semantics, direction="out", budget=3_000_000):
    """Number of paths of each length 0..hi: the rows a recursive query has to build.

    Stops early (shorter list) when the total passes the budget; walks are exact at any size."""
    if semantics == "walk":
        return [sum(c.values()) for c in walk_counts(graph, start, hi, direction)]
    adj = adjacency(graph, direction)
    level = [(start, 1 << start if semantics == "acyclic" else 0)]
    out = [1]
    total = 1
    for _ in range(hi):
        nxt = []
        for node, used in level:
            for eid, other in adj[node]:
                bit = 1 << (other if semantics == "acyclic" else eid)
                if not used & bit:
                    nxt.append((other, used | bit))
            if total + len(nxt) > budget:
                return out
        level = nxt
        out.append(len(level))
        total += len(level)
    return out


def count_trails(graph, start, direction="out", budget=50_000_000):
    """(number of trails of any length from start, length of the longest), by depth-first search."""
    adj = adjacency(graph, direction)
    total = 0
    longest = 0
    stack = [(start, 0, 0)]
    while stack:
        node, used, d = stack.pop()
        for eid, other in adj[node]:
            if not used >> eid & 1:
                total += 1
                longest = max(longest, d + 1)
                if total > budget:
                    raise TooMany(f"more than {budget} trails")
                stack.append((other, used | 1 << eid, d + 1))
    return total, longest


def reach_depth_rows(graph, start, hi, direction="out"):
    """Distinct (node, depth) pairs for depths 0..hi: the rows of the reach form, per depth."""
    adj = adjacency(graph, direction)
    level = {start}
    out = [1]
    for _ in range(hi):
        level = {other for node in level for _eid, other in adj[node]}
        out.append(len(level))
    return out


def distances(graph, start, direction="out"):
    """Plain breadth-first search: node -> length of the shortest path from start."""
    adj = adjacency(graph, direction)
    dist = {start: 0}
    queue = deque([start])
    while queue:
        node = queue.popleft()
        for _eid, other in adj[node]:
            if other not in dist:
                dist[other] = dist[node] + 1
                queue.append(other)
    return dist


def shortest_counts(graph, start, direction="out"):
    """node -> number of different shortest paths from start (parallel relationships count)."""
    adj = adjacency(graph, direction)
    dist = distances(graph, start, direction)
    count = Counter({start: 1})
    for node in sorted(dist, key=dist.get):
        for _eid, other in adj[node]:
            if dist[other] == dist[node] + 1:
                count[other] += count[node]
    return {node: count[node] for node in dist}


def is_path(graph, start, end, rel_ids, direction="out"):
    """True when the relationship ids lead from start to end without using one twice."""
    by_id = {eid: (a, b) for eid, a, b in graph.edges}
    node = start
    if len(set(rel_ids)) != len(rel_ids):
        return False
    for eid in rel_ids:
        a, b = by_id[eid]
        if node == a:
            node = b
        elif direction == "any" and node == b:
            node = a
        else:
            return False
    return node == end
