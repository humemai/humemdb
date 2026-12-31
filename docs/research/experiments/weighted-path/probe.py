"""Minimum total cost on SQLite (#1179): recursive CTE forms against a Dijkstra loop, counted.

Run: uv run --no-project --with apsw==3.55.0.0 python probe.py > results.txt

Counts are SQLite VM instructions, so they repeat exactly. Nothing is timed. The loop keeps its
queue outside SQLite, so its count holds the neighbour lookups only, as a Rust loop's would.
"""

import heapq
import random

import apsw

CAP = 5_000_000  # VM instructions, after which a run is stopped

# a: every walk. b: UNION on (node, cost). c: the depth trick of today's search (a collation that
# finds every cost equal) applied to the cost. d: b, and a function with state that lets a node
# expand at its first cost only.
CTE = {
    "walks": ("UNION ALL", "", ""),
    "node_cost": ("UNION", "", ""),
    "any_cost": ("UNION", "COLLATE any_value", ""),
    "settle": ("UNION", "", "WHERE settle(r.node, r.cost)"),
}


def cte(arm):
    union, collate, where = CTE[arm]
    cost = "CAST(r.cost AS INTEGER) + e.w"
    if collate:
        first, step = "printf('%020d', 0) COLLATE any_value", f"printf('%020d', {cost})"
        order = "2 COLLATE BINARY"
    else:
        first, step, order = "0", "r.cost + e.w", "2"
    return (
        f"WITH RECURSIVE r(node, cost) AS (SELECT :s, {first} {union} "
        f"SELECT e.dst, {step} FROM r JOIN e ON e.src = r.node {where} ORDER BY {order}) "
        "SELECT CAST(cost AS INTEGER) FROM r WHERE node = :t LIMIT 1"
    )


class Db:
    def __init__(self, edges):
        self.db = apsw.Connection(":memory:")
        self.db.execute("CREATE TABLE e(src INTEGER, dst INTEGER, w); CREATE INDEX e_src ON e(src, dst, w)")
        with self.db:
            self.db.executemany("INSERT INTO e VALUES (?, ?, ?)", edges)
        self.db.create_collation("any_value", lambda a, b: 0)
        self.settled = {}
        self.db.create_scalar_function("settle", lambda n, c: self.settled.setdefault(n, c) == c, 2)
        self.steps = 0
        self.db.set_progress_handler(self._tick, 1)

    def _tick(self):
        self.steps += 1
        return self.steps > CAP

    def run(self, arm, s, t):
        self.steps, self.settled = 0, {}
        try:
            cost = self.loop(s, t) if arm == "loop" else self.one(cte(arm), {"s": s, "t": t})
        except apsw.InterruptError:
            return "stopped", f">{CAP:,}"
        return cost, f"{self.steps:,}"

    def one(self, sql, args):
        row = self.db.execute(sql, args).fetchone()
        return None if row is None else row[0]

    def loop(self, s, t):
        best, done, queue = {s: 0}, set(), [(0, s)]
        while queue:
            cost, node = heapq.heappop(queue)
            if node == t:
                return cost
            if node in done:
                continue
            done.add(node)
            for dst, w in self.db.execute("SELECT dst, w FROM e WHERE src = ?", (node,)):
                if dst not in done and (dst not in best or cost + w < best[dst]):
                    best[dst] = cost + w
                    heapq.heappush(queue, (cost + w, dst))
        return None


def layered(k, distinct):
    """Start 0, k layers of 2 nodes joined completely, and an end: 2^k paths. With `distinct`,
    every path has its own cost, and the last step is dearer than any of them, so that a search
    in cost order meets every partial path before the end."""

    def node(i, j):
        return 2 * i + j - 1  # layer 1..k, j 0..1

    def w(i, j):
        return j << i if distinct else 1

    end = 2 * k + 1
    edges = [(0, node(1, j), w(1, j)) for j in (0, 1)]
    for i in range(2, k + 1):
        edges += [(node(i - 1, a), node(i, j), w(i, j)) for a in (0, 1) for j in (0, 1)]
    edges += [(node(k, j), end, (1 << (k + 2)) if distinct else 1) for j in (0, 1)]
    return edges, end


def brute(edges, s, t):
    best = {s: 0}
    for _ in range(len(edges) + 1):
        for a, b, w in edges:
            if a in best and (b not in best or best[a] + w < best[b]):
                best[b] = best[a] + w
    return best.get(t)


def table(head, rows):
    print("| " + " | ".join(head) + " |\n|" + "---|" * len(head))
    for r in rows:
        print("| " + " | ".join(str(c) for c in r) + " |")
    print()


ARMS = [*CTE, "loop"]
print(f"SQLite {apsw.sqlite_lib_version()}\n")

for title, distinct, reachable in [
    ("equal weights", False, True),
    ("every path its own cost", True, True),
    ("every path its own cost, no path to the end", True, False),
]:
    rows = []
    for k in (5, 10, 15):
        edges, end = layered(k, distinct)
        db = Db(edges)
        t = end if reachable else -1
        want = brute(edges, 0, t)
        cells = [k, len(edges), f"{2**k:,}"]
        for arm in ARMS:
            got, steps = db.run(arm, 0, t)
            cells.append(steps if got in (want, "stopped") else f"{steps} WRONG {got}, not {want}")
        rows.append(cells)
    print(f"VM instructions, layered graph, {title}:\n")
    table(["k", "edges", "paths", *ARMS], rows)

print("Cycles (1 -> 2 -> 1, cost 1 each) and an end that nothing reaches:\n")
rows = []
for label, w in [("positive cycle", 1), ("zero-cost cycle", 0)]:
    db = Db([(1, 2, w), (2, 1, w)])
    runs = (db.run(a, 1, 9) for a in ARMS)
    rows.append([label, *(f"{'no row' if g is None else g}, {steps}" for g, steps in runs)])
table(["answer, instructions", *ARMS], rows)

print("The example of the issue (direct 9, through node 3 2):\n")
db = Db([(1, 2, 9), (1, 3, 1), (3, 2, 1)])
table(ARMS, [[db.run(a, 1, 2)[0] for a in ARMS]])

# a negative weight that the early stop never reads: s -> t costs 1, s -> x -> t costs 2 - 5
edges = [(1, 2, 1), (1, 3, 2), (3, 2, -5)]
db = Db(edges)
print(f"A negative weight past the end: the loop gives {db.run('loop', 1, 2)[0]}, Bellman-Ford {brute(edges, 1, 2)}.\n")

# the test that runs before the search, on 100,000 relationships, without and with an index. A
# text and a blob sort above every number, so `w >= 9e999` finds them with the infinite weights
BAD = "(w IS NULL OR w < 0 OR w >= 9e999) AND src IS NOT NULL AND dst IS NOT NULL"
check = f"SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'bad weight' FROM e WHERE {BAD} LIMIT 1"
db = Db([(i, i + 1, 1) for i in range(100_000)])
rows = []
for label in ("no index on the weight", "index on the weight"):
    if label.startswith("index"):
        db.db.execute("CREATE INDEX e_w ON e(w)")
    plan = "; ".join(r[3] for r in db.db.execute("EXPLAIN QUERY PLAN " + check))
    db.steps = 0
    found = db.one(check, ())
    rows.append([label, f"{db.steps:,}", plan, "none" if found is None else "found"])
print("The check step over 100,000 relationships:\n")
table(["", "VM instructions", "plan", "bad weights"], rows)

rows = []
for label, src, w in [
    ("null", 1, None),
    ("negative", 1, -1),
    ("infinite", 1, float("inf")),
    ("text", 1, "abc"),
    ("blob", 1, b"1"),
    ("zero", 1, 0),
    ("negative, a row with no start", None, -1),
]:
    db = Db([(src, 2, w)])
    rows.append([label, "no" if db.one(check, ()) is None else "yes"])
print("What the check step stops:\n")
table(["weight", "stopped"], rows)

# random graphs with zero weights, self loops, parallel relationships, and cycles
rng = random.Random(1179)
checked, wrong, stopped = 0, dict.fromkeys(ARMS, 0), dict.fromkeys(ARMS, 0)
for _ in range(400):
    n = rng.randint(2, 7)
    edges = [(rng.randrange(n), rng.randrange(n), rng.randint(0, 4)) for _ in range(rng.randint(1, 2 * n))]
    db = Db(edges)
    for t in range(n):
        want = brute(edges, 0, t)
        checked += 1
        for arm in ARMS:
            # an end that nothing reaches does not end on a cycle: kept out of the walks
            if arm in ("walks", "node_cost") and want is None:
                continue
            got, _ = db.run(arm, 0, t)
            stopped[arm] += got == "stopped"
            wrong[arm] += got not in (want, "stopped")
print(f"400 random graphs, {checked} pairs, against Bellman-Ford (walks and node_cost on reachable pairs only):\n")
table(["", *ARMS], [["wrong", *wrong.values()], ["stopped", *stopped.values()]])

print("What SQLite does with a weight that is not a nonnegative number:\n")
q = "SELECT quote({})"
db = apsw.Connection(":memory:")
table(
    ["expression", "value"],
    [
        [f"`{x}`", db.execute(q.format(x)).fetchone()[0]]
        for x in (
            "1 + NULL",
            "1 + 'abc'",
            "1 + '2x'",
            "1 + x'01'",
            "9223372036854775807 + 1",
            "1 + 9e999",
            "9e999 - 9e999",
        )
    ],
)
print(
    "`ORDER BY` of a null, a number, and a text, ascending:",
    [r[0] for r in db.execute("SELECT column1 FROM (VALUES ('1'), (2), (NULL)) ORDER BY 1")],
)
