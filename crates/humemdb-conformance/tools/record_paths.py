"""Record the path-length and shortestPath cases of humemdb#668 once from a throwaway Neo4j.

usage: record_paths.py BOLT_URL PASSWORD   (tools/record_paths.sh starts and removes the container)

This file holds the three fixtures (graphs with cycles, self loops, parallel relationships, an
isolated node, labels that span two tables, and composite keys), writes them under
fixtures/paths/<name>/{schema.sql,data.sql,mapping.json}, loads the same graph into Neo4j, runs every
case in a read transaction, and writes fixtures/paths/cases.jsonl with what Neo4j answered.
"""

import json
import sys
from pathlib import Path

from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError
from neo4j.graph import Path as GraphPath
from neo4j.graph import Relationship

OUT = Path(__file__).resolve().parent.parent / "fixtures" / "paths"

# -- the graphs: nodes are (table, labels, key columns, rows as dicts), relationships are
# (type, table, from table, to table, from columns, to columns, rows as (from key, to key))

CYC_EDGES = [
    # a ring 1 -> 2 -> 3 -> 1, a self loop on 1, two parallel 1 -> 2, a chain 4 -> 5 -> 6, a
    # self loop on 5, node 7 alone, 3 -> 4 over another type, 8 -> 2 and 2 -> 8 (a two-cycle)
    ("KNOWS", 1, 2),
    ("KNOWS", 1, 2),
    ("KNOWS", 2, 3),
    ("KNOWS", 3, 1),
    ("KNOWS", 1, 1),
    ("KNOWS", 4, 5),
    ("KNOWS", 5, 6),
    ("KNOWS", 5, 5),
    ("LIKES", 3, 4),
    ("KNOWS", 8, 2),
    ("KNOWS", 2, 8),
]


def cyc():
    persons = [{"id": i, "name": f"p{i}"} for i in range(1, 10)]
    schema = [
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
        "CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id));",
        "CREATE INDEX knows_a ON knows(a);",
        "CREATE INDEX knows_b ON knows(b);",
        "CREATE TABLE likes(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id));",
        "CREATE INDEX likes_a ON likes(a);",
        "CREATE INDEX likes_b ON likes(b);",
    ]
    data = [f"INSERT INTO person VALUES ({p['id']}, '{p['name']}');" for p in persons]
    rels = {"KNOWS": [], "LIKES": []}
    for t, a, b in CYC_EDGES:
        rels[t].append((a, b))
    for t, table in (("KNOWS", "knows"), ("LIKES", "likes")):
        data += [f"INSERT INTO {table} VALUES ({i}, {a}, {b});" for i, (a, b) in enumerate(rels[t], 1)]

    def props(*cols):
        return [{"name": c, "column": c, "type": ty} for c, ty in cols]

    mapping = {
        "nodes": [
            {
                "table": "person",
                "labels": ["Person"],
                "key": ["id"],
                "properties": props(("id", "integer"), ("name", "string")),
            }
        ],
        "relationships": [
            {
                "type": t,
                "kind": "junction",
                "table": table,
                "key": ["id"],
                "from": {"table": "person", "columns": ["a"]},
                "to": {"table": "person", "columns": ["b"]},
                "properties": props(("id", "integer")),
            }
            for t, table in (("KNOWS", "knows"), ("LIKES", "likes"))
        ],
        "needs": [],
    }
    neo = {
        "nodes": [("Person", ["Person"], {"id": p["id"], "name": p["name"]}) for p in persons],
        # Use the same per-type IDs as the SQLite tables so parallel edges are distinguishable.
        "edge_ids": True,
        "rels": [(t, ("Person", {"id": a}), ("Person", {"id": b})) for t, a, b in CYC_EDGES],
    }
    return "\n".join(schema), "\n".join(data), mapping, neo


def multi():
    # the label Actor is on two tables, and a person and a bot may share an id
    schema = [
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
        "CREATE TABLE bot(id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
        "CREATE TABLE follows_pp(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id));",
        "CREATE TABLE follows_pb(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES bot(id));",
        "CREATE TABLE follows_bp(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES bot(id), b INTEGER NOT NULL REFERENCES person(id));",
        "CREATE TABLE follows_bb(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES bot(id), b INTEGER NOT NULL REFERENCES bot(id));",
        "CREATE INDEX pp_a ON follows_pp(a);",
        "CREATE INDEX pb_a ON follows_pb(a);",
        "CREATE INDEX bp_a ON follows_bp(a);",
        "CREATE INDEX bb_a ON follows_bb(a);",
    ]
    persons = [(1, "p1"), (2, "p2"), (3, "p3")]
    bots = [(1, "b1"), (2, "b2"), (3, "b3")]
    pp = [(1, 2), (2, 1)]
    pb = [(2, 1), (3, 3)]
    bp = [(1, 3), (2, 3)]
    bb = [(1, 2), (2, 1), (2, 2)]
    data = [f"INSERT INTO person VALUES ({i}, '{n}');" for i, n in persons]
    data += [f"INSERT INTO bot VALUES ({i}, '{n}');" for i, n in bots]
    for table, rows in (("follows_pp", pp), ("follows_pb", pb), ("follows_bp", bp), ("follows_bb", bb)):
        data += [f"INSERT INTO {table} VALUES ({i}, {a}, {b});" for i, (a, b) in enumerate(rows, 1)]

    def props(*cols):
        return [{"name": c, "column": c, "type": ty} for c, ty in cols]

    def rel(table, f, t):
        return {
            "type": "FOLLOWS",
            "kind": "junction",
            "table": table,
            "key": ["id"],
            "from": {"table": f, "columns": ["a"]},
            "to": {"table": t, "columns": ["b"]},
            "properties": props(("id", "integer")),
        }

    mapping = {
        "nodes": [
            {
                "table": "person",
                "labels": ["Person", "Actor"],
                "key": ["id"],
                "properties": props(("id", "integer"), ("name", "string")),
            },
            {
                "table": "bot",
                "labels": ["Bot", "Actor"],
                "key": ["id"],
                "properties": props(("id", "integer"), ("name", "string")),
            },
        ],
        "relationships": [
            rel("follows_pp", "person", "person"),
            rel("follows_pb", "person", "bot"),
            rel("follows_bp", "bot", "person"),
            rel("follows_bb", "bot", "bot"),
        ],
        "needs": [],
    }
    neo = {
        "nodes": [("Person", ["Person", "Actor"], {"id": i, "name": n}) for i, n in persons]
        + [("Bot", ["Bot", "Actor"], {"id": i, "name": n}) for i, n in bots],
        "rels": [("FOLLOWS", ("Person", {"id": a}), ("Person", {"id": b})) for a, b in pp]
        + [("FOLLOWS", ("Person", {"id": a}), ("Bot", {"id": b})) for a, b in pb]
        + [("FOLLOWS", ("Bot", {"id": a}), ("Person", {"id": b})) for a, b in bp]
        + [("FOLLOWS", ("Bot", {"id": a}), ("Bot", {"id": b})) for a, b in bb],
    }
    return "\n".join(schema), "\n".join(data), mapping, neo


def comp():
    # composite keys: an item is (k1, k2), a link holds both
    items = [(1, "a"), (1, "b"), (2, "a"), (2, "b"), (3, "a"), (4, "z")]
    links = [
        ((1, "a"), (1, "b")),
        ((1, "b"), (2, "a")),
        ((2, "a"), (2, "b")),
        ((2, "b"), (1, "a")),
        ((1, "a"), (2, "b")),
        ((3, "a"), (3, "a")),
    ]
    schema = [
        "CREATE TABLE item(k1 INTEGER NOT NULL, k2 TEXT NOT NULL, PRIMARY KEY (k1, k2));",
        "CREATE TABLE link(id INTEGER PRIMARY KEY, a1 INTEGER NOT NULL, a2 TEXT NOT NULL, b1 INTEGER NOT NULL, b2 TEXT NOT NULL, "
        "FOREIGN KEY (a1, a2) REFERENCES item(k1, k2), FOREIGN KEY (b1, b2) REFERENCES item(k1, k2));",
        "CREATE INDEX link_a ON link(a1, a2);",
        "CREATE INDEX link_b ON link(b1, b2);",
    ]
    data = [f"INSERT INTO item VALUES ({a}, '{b}');" for a, b in items]
    data += [f"INSERT INTO link VALUES ({i}, {a[0]}, '{a[1]}', {b[0]}, '{b[1]}');" for i, (a, b) in enumerate(links, 1)]

    def props(*cols):
        return [{"name": c, "column": c, "type": ty} for c, ty in cols]

    mapping = {
        "nodes": [
            {
                "table": "item",
                "labels": ["Item"],
                "key": ["k1", "k2"],
                "properties": props(("k1", "integer"), ("k2", "string")),
            }
        ],
        "relationships": [
            {
                "type": "LINK",
                "kind": "junction",
                "table": "link",
                "key": ["id"],
                "from": {"table": "item", "columns": ["a1", "a2"]},
                "to": {"table": "item", "columns": ["b1", "b2"]},
                "properties": props(("id", "integer")),
            }
        ],
        "needs": [],
    }
    neo = {
        "nodes": [("Item", ["Item"], {"k1": a, "k2": b}) for a, b in items],
        "rels": [("LINK", ("Item", {"k1": a[0], "k2": a[1]}), ("Item", {"k1": b[0], "k2": b[1]})) for a, b in links],
    }
    return "\n".join(schema), "\n".join(data), mapping, neo


FIXTURES = {"cyc": cyc, "multi": multi, "comp": comp}


def sp(a, r, b, ret="RETURN length(path) AS n", d="->"):
    arrow = {"->": f"-[{r}]->", "-": f"-[{r}]-", "<-": f"<-[{r}]-"}[d]
    return f"MATCH path = shortestPath(({a}){arrow}({b})) " + ret


def P(i):
    return f"(:Person {{id: {i}}})"


CASES = []


def case(id, group, fixture, statement, params=None, ordered=False):
    CASES.append((id, group, fixture, statement, params or {}, ordered))


# length of a named path, trails listed (one row per path)
for hi in (1, 2, 3):
    case(
        f"len.list.{hi}",
        "length",
        "cyc",
        f"MATCH path = (a:Person {{id: 1}})-[:KNOWS*1..{hi}]->(b:Person) RETURN b.id AS b, length(path) AS n ORDER BY b, n",
    )
case(
    "len.size",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b, size(relationships(path)) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "len.zero",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*0..2]->(b:Person) RETURN b.id AS b, length(path) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "len.fixed",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN b.id AS b, c.id AS c, length(path) AS n ORDER BY b, c",
    ordered=True,
)
case(
    "len.mixed",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS]->(b:Person)-[:KNOWS*1..2]->(c:Person) RETURN c.id AS c, length(path) AS n ORDER BY c, n",
    ordered=True,
)
case(
    "len.types",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 3})-[:KNOWS|LIKES*1..3]->(b:Person) RETURN b.id AS b, length(path) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "len.undirected",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 2})-[:KNOWS*1..3]-(b:Person) RETURN b.id AS b, length(path) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "len.backward",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})<-[:KNOWS*1..3]-(b:Person) RETURN b.id AS b, length(path) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "len.where",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..4]->(b:Person) WHERE length(path) = 2 RETURN b.id AS b ORDER BY b",
    ordered=True,
)
case(
    "len.order_by",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b ORDER BY length(path) DESC, b LIMIT 5",
    ordered=True,
)
case(
    "len.with",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) WITH length(path) AS n RETURN n, count(*) AS c ORDER BY n",
    ordered=True,
)
case(
    "len.sum_max",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN max(length(path)) AS mx, sum(length(path)) AS s, count(*) AS c",
)
case(
    "len.expr",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person {id: 3}) RETURN length(path) * 10 + 1 AS n ORDER BY n",
    ordered=True,
)
case(
    "len.start_is_end",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person {id: 1}) RETURN length(path) AS n ORDER BY n",
    ordered=True,
)
case(
    "len.undirected_self",
    "length",
    "cyc",
    "MATCH path = (a:Person {id: 2})-[:KNOWS*1..3]-(b:Person {id: 2}) RETURN length(path) AS n ORDER BY n",
    ordered=True,
)
case(
    "len.optional",
    "length",
    "cyc",
    "MATCH (x:Person {id: 7}) OPTIONAL MATCH path = (x)-[:KNOWS*1..3]->(b:Person) RETURN x.id AS x, length(path) AS n",
)
case(
    "len.no_rows", "length", "cyc", "MATCH path = (a:Person {id: 7})-[:KNOWS*1..3]->(b:Person) RETURN length(path) AS n"
)
case(
    "len.bound_start",
    "length",
    "cyc",
    "MATCH (a:Person {id: 1}) MATCH path = (a)-[:KNOWS*1..2]->(b:Person) RETURN b.id AS b, length(path) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "len.two_paths",
    "length",
    "cyc",
    "MATCH p1 = (a:Person {id: 4})-[:KNOWS*1..2]->(b:Person), p2 = (b)-[:KNOWS]->(c:Person) RETURN b.id AS b, c.id AS c, length(p1) AS l1, length(p2) AS l2 ORDER BY b, c, l1",
    ordered=True,
)

# the shortest length, as min() over the paths (the search form where it is exact)
for lo, hi, d in ((1, 3, "->"), (0, 3, "->"), (1, 4, "->"), (1, 3, "-"), (1, 3, "<-")):
    arrow = {"->": f"-[:KNOWS*{lo}..{hi}]->", "-": f"-[:KNOWS*{lo}..{hi}]-", "<-": f"<-[:KNOWS*{lo}..{hi}]-"}[d]
    name = {"->": "out", "-": "any", "<-": "in"}[d]
    case(
        f"min.{name}.{lo}_{hi}",
        "min",
        "cyc",
        f"MATCH path = (a:Person {{id: 1}}){arrow}(b:Person) RETURN b.id AS b, min(length(path)) AS n ORDER BY b",
        ordered=True,
    )
case(
    "min.size",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b, min(size(relationships(path))) AS n ORDER BY b",
    ordered=True,
)
case(
    "min.types",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS|LIKES*1..5]->(b:Person) RETURN b.id AS b, min(length(path)) AS n ORDER BY b",
    ordered=True,
)
case(
    "min.where_end",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..4]->(q:Person) WHERE q.name = 'p3' AND q.id <> 1 RETURN q.id AS q, min(length(path)) AS n ORDER BY n, q",
    ordered=True,
)
case(
    "min.where_start",
    "min",
    "cyc",
    "MATCH path = (a:Person)-[:KNOWS*1..3]->(b:Person {id: 6}) WHERE a.id > 3 RETURN a.id AS a, min(length(path)) AS n ORDER BY a",
    ordered=True,
)
case(
    "min.all_pairs",
    "min",
    "cyc",
    "MATCH path = (a:Person)-[:KNOWS*1..2]->(b:Person) RETURN a.id AS a, b.id AS b, min(length(path)) AS n ORDER BY a, b",
    ordered=True,
)
case(
    "min.scalar",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..8]->(b:Person {id: 6}) RETURN min(length(path)) AS n",
)
case(
    "min.scalar_none",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 6})-[:KNOWS*1..8]->(b:Person {id: 1}) RETURN min(length(path)) AS n",
)
case(
    "min.with_count",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b, min(length(path)) AS n, count(*) AS c ORDER BY b",
    ordered=True,
)
case(
    "min.max",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b, min(length(path)) AS n, max(length(path)) AS x ORDER BY b",
    ordered=True,
)
case(
    "min.distinct",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b, min(length(path)) AS n, count(DISTINCT b) AS c ORDER BY b",
    ordered=True,
)
case(
    "min.then_where",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) WITH b, min(length(path)) AS n WHERE n > 1 RETURN b.id AS b, n ORDER BY b",
    ordered=True,
)
case(
    "min.limit",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS b, min(length(path)) AS n ORDER BY n DESC, b LIMIT 2",
    ordered=True,
)
case(
    "min.second_match",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 4})-[:KNOWS*1..3]->(b:Person) MATCH (b)-[:KNOWS]->(c:Person) RETURN b.id AS b, c.id AS c, min(length(path)) AS n ORDER BY b, c",
    ordered=True,
)
case(
    "min.start_is_end",
    "min",
    "cyc",
    "MATCH path = (a:Person {id: 5})-[:KNOWS*1..3]->(b:Person {id: 5}) RETURN min(length(path)) AS n",
)

# shortestPath
case(
    "sp.basic",
    "shortest",
    "cyc",
    sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 6}")
    if False
    else "MATCH path = shortestPath((a:Person {id: 4})-[:KNOWS*..8]->(b:Person {id: 6})) RETURN length(path) AS n",
)
case("sp.ring", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 3}"))
case(
    "sp.size",
    "shortest",
    "cyc",
    sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 3}", "RETURN size(relationships(path)) AS n"),
)
case("sp.back_edge", "shortest", "cyc", sp("a:Person {id: 3}", ":KNOWS*..8", "b:Person {id: 1}"))
case("sp.no_path", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 6}"))
case("sp.no_path_other_type", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 4}"))
case("sp.two_types", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS|LIKES*..8", "b:Person {id: 6}"))
case("sp.any_type", "shortest", "cyc", sp("a:Person {id: 1}", "*..8", "b:Person {id: 6}"))
case("sp.too_short", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..1", "b:Person {id: 3}"))
case("sp.exact_bound", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..2", "b:Person {id: 3}"))
case(
    "sp.one_short",
    "shortest",
    "cyc",
    sp("a:Person {id: 4}", ":KNOWS*..4", "b:Person {id: 6}", "RETURN length(path) AS n"),
)
case("sp.undirected", "shortest", "cyc", sp("a:Person {id: 6}", ":KNOWS*..8", "b:Person {id: 4}", d="-"))
case("sp.undirected_long", "shortest", "cyc", sp("a:Person {id: 6}", ":KNOWS|LIKES*..8", "b:Person {id: 1}", d="-"))
case("sp.undirected_none", "shortest", "cyc", sp("a:Person {id: 7}", ":KNOWS*..8", "b:Person {id: 1}", d="-"))
case("sp.backward", "shortest", "cyc", sp("a:Person {id: 3}", ":KNOWS*..8", "b:Person {id: 1}", d="<-"))
case("sp.two_cycle", "shortest", "cyc", sp("a:Person {id: 8}", ":KNOWS*..8", "b:Person {id: 3}"))
case("sp.fixed_one", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS", "b:Person {id: 2}"))
case("sp.lo0_same", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*0..8", "b:Person {id: 1}"))
case("sp.lo0_other", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*0..8", "b:Person {id: 3}"))
case("sp.lo1_explicit", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*1..8", "b:Person {id: 3}"))
case("sp.same_error", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 1}"))
case("sp.same_error_undirected", "shortest", "cyc", sp("a:Person {id: 7}", ":KNOWS*..8", "b:Person {id: 7}", d="-"))
case("sp.same_selfloop", "shortest", "cyc", sp("a:Person {id: 5}", ":KNOWS*..8", "b:Person {id: 5}"))
case(
    "sp.many_ends",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*0..8]->(b:Person)) RETURN b.id AS b, length(path) AS n ORDER BY b",
    ordered=True,
)
case(
    "sp.many_ends_where",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person)) WHERE b.id <> 1 RETURN b.id AS b, length(path) AS n ORDER BY b",
    ordered=True,
)
case(
    "sp.many_starts",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person)-[:KNOWS*..8]->(b:Person {id: 6})) WHERE a.id <> 6 RETURN a.id AS a, length(path) AS n ORDER BY a",
    ordered=True,
)
case(
    "sp.all_pairs_error",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person)-[:KNOWS*..3]->(b:Person)) RETURN a.id AS a, b.id AS b, length(path) AS n",
)
case(
    "sp.all_pairs_lo0",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person)-[:KNOWS*0..2]->(b:Person)) RETURN a.id AS a, b.id AS b, length(path) AS n ORDER BY a, b",
    ordered=True,
)
case(
    "sp.aggregate",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*0..8]->(b:Person)) RETURN count(*) AS c, max(length(path)) AS mx, min(length(path)) AS mn",
)
case(
    "sp.optional_none",
    "shortest",
    "cyc",
    "OPTIONAL MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 6})) RETURN length(path) AS n",
)
case(
    "sp.optional_found",
    "shortest",
    "cyc",
    "OPTIONAL MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 3})) RETURN length(path) AS n",
)
case("sp.no_such_node", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*..8", "b:Person {id: 99}"))
case(
    "sp.with_next",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 3})) WITH b, length(path) AS n MATCH (b)-[:KNOWS]->(c:Person) RETURN c.id AS c, n ORDER BY c",
    ordered=True,
)
case(
    "sp.param",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: $a})-[:KNOWS*..8]->(b:Person {id: $b})) RETURN length(path) AS n",
    {"a": 4, "b": 6},
)
case(
    "sp.bound_param",
    "shortest",
    "cyc",
    "MATCH (a:Person {id: 4}), (b:Person {id: 6}) MATCH path = shortestPath((a)-[:KNOWS*..8]->(b)) RETURN length(path) AS n",
)
case(
    "sp.too_long_bound",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..100]->(b:Person {id: 3})) RETURN length(path) AS n",
)
case("sp.high_bound", "shortest", "cyc", sp("a:Person {id: 4}", ":KNOWS*..30", "b:Person {id: 6}"))
case("sp.lo2", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*2..8", "b:Person {id: 3}"))
case("sp.unbounded", "shortest", "cyc", sp("a:Person {id: 1}", ":KNOWS*", "b:Person {id: 3}"))
case(
    "sp.returns_path",
    "shortest",
    "cyc",
    "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 3})) RETURN nodes(path) AS n",
)
case(
    "sp.all_shortest",
    "shortest",
    "cyc",
    "MATCH path = allShortestPaths((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 3})) RETURN length(path) AS n",
)
case(
    "sp.unnamed",
    "shortest",
    "cyc",
    "MATCH shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 3})) RETURN a.id AS a",
)
case("len.returns_path", "length", "cyc", "MATCH path = (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) RETURN path")
case(
    "len.nodes",
    "refused",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) RETURN size(nodes(path)) AS n",
)
case(
    "len.rels",
    "refused",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) RETURN relationships(path) AS r",
)
case(
    "len.carried",
    "refused",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) WITH path RETURN length(path) AS n",
)
case(
    "len.unbounded",
    "refused",
    "cyc",
    "MATCH path = (a:Person {id: 1})-[:KNOWS*1..]->(b:Person) RETURN length(path) AS n",
)

# labels that span two tables, ids that repeat across them
case(
    "multi.len",
    "multi",
    "multi",
    "MATCH path = (a:Person {id: 1})-[:FOLLOWS*1..3]->(b:Actor) RETURN b.name AS b, length(path) AS n ORDER BY b, n",
    ordered=True,
)
case(
    "multi.min",
    "multi",
    "multi",
    "MATCH path = (a:Person {id: 1})-[:FOLLOWS*1..4]->(b:Actor) RETURN b.name AS b, min(length(path)) AS n ORDER BY b",
    ordered=True,
)
case(
    "multi.min_both_labels",
    "multi",
    "multi",
    "MATCH path = (a:Actor {name: 'p1'})-[:FOLLOWS*1..4]->(b:Actor) RETURN b.name AS b, min(length(path)) AS n ORDER BY b",
    ordered=True,
)
case(
    "multi.min_all",
    "multi",
    "multi",
    "MATCH path = (a:Actor)-[:FOLLOWS*1..3]->(b:Actor) RETURN a.name AS a, b.name AS b, min(length(path)) AS n ORDER BY a, b",
    ordered=True,
)
case(
    "multi.sp_person_bot",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Person {id: 1})-[:FOLLOWS*..8]->(b:Bot {id: 1})) RETURN length(path) AS n",
)
case(
    "multi.sp_bot_person",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Bot {id: 1})-[:FOLLOWS*..8]->(b:Person {id: 1})) RETURN length(path) AS n",
)
case(
    "multi.sp_same_id",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Person {id: 2})-[:FOLLOWS*..8]->(b:Bot {id: 2})) RETURN length(path) AS n",
)
case(
    "multi.sp_actor",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Actor {name: 'p1'})-[:FOLLOWS*..8]->(b:Actor {name: 'b3'})) RETURN length(path) AS n",
)
case(
    "multi.sp_actor_all",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Actor {name: 'p1'})-[:FOLLOWS*..8]->(b:Actor)) WHERE b.name <> 'p1' RETURN b.name AS b, length(path) AS n ORDER BY b",
    ordered=True,
)
case(
    "multi.sp_same",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Bot {id: 2})-[:FOLLOWS*..8]->(b:Bot {id: 2})) RETURN length(path) AS n",
)
case(
    "multi.sp_same_lo0",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Bot {id: 2})-[:FOLLOWS*0..8]->(b:Bot {id: 2})) RETURN length(path) AS n",
)
case(
    "multi.sp_same_id_other_table",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Person {id: 1})-[:FOLLOWS*..8]->(b:Actor {name: 'b1'})) RETURN length(path) AS n",
)
case(
    "multi.sp_undirected",
    "multi",
    "multi",
    "MATCH path = shortestPath((a:Bot {id: 3})-[:FOLLOWS*..8]-(b:Person {id: 2})) RETURN length(path) AS n",
)

# composite keys
case(
    "comp.len",
    "composite",
    "comp",
    "MATCH path = (a:Item {k1: 1, k2: 'a'})-[:LINK*1..3]->(b:Item) RETURN b.k1 AS k1, b.k2 AS k2, length(path) AS n ORDER BY k1, k2, n",
    ordered=True,
)
case(
    "comp.min",
    "composite",
    "comp",
    "MATCH path = (a:Item {k1: 1, k2: 'a'})-[:LINK*1..4]->(b:Item) RETURN b.k1 AS k1, b.k2 AS k2, min(length(path)) AS n ORDER BY k1, k2",
    ordered=True,
)
case(
    "comp.min_all",
    "composite",
    "comp",
    "MATCH path = (a:Item)-[:LINK*1..2]->(b:Item) RETURN a.k1 AS a1, a.k2 AS a2, b.k1 AS b1, b.k2 AS b2, min(length(path)) AS n ORDER BY a1, a2, b1, b2",
    ordered=True,
)
case(
    "comp.sp",
    "composite",
    "comp",
    "MATCH path = shortestPath((a:Item {k1: 1, k2: 'a'})-[:LINK*..8]->(b:Item {k1: 2, k2: 'b'})) RETURN length(path) AS n",
)
case(
    "comp.sp_one_half_key",
    "composite",
    "comp",
    "MATCH path = shortestPath((a:Item {k1: 1, k2: 'b'})-[:LINK*..8]->(b:Item {k1: 1})) WHERE b.k2 = 'a' RETURN length(path) AS n",
)
case(
    "comp.sp_none",
    "composite",
    "comp",
    "MATCH path = shortestPath((a:Item {k1: 1, k2: 'a'})-[:LINK*..8]->(b:Item {k1: 4, k2: 'z'})) RETURN length(path) AS n",
)
case(
    "comp.sp_same",
    "composite",
    "comp",
    "MATCH path = shortestPath((a:Item {k1: 3, k2: 'a'})-[:LINK*..8]->(b:Item {k1: 3, k2: 'a'})) RETURN length(path) AS n",
)
case(
    "comp.sp_all",
    "composite",
    "comp",
    "MATCH path = shortestPath((a:Item {k1: 1, k2: 'a'})-[:LINK*0..8]->(b:Item)) RETURN b.k1 AS k1, b.k2 AS k2, length(path) AS n ORDER BY k1, k2",
    ordered=True,
)
case(
    "comp.sp_undirected",
    "composite",
    "comp",
    "MATCH path = shortestPath((a:Item {k1: 1, k2: 'a'})-[:LINK*..8]-(b:Item {k1: 1, k2: 'b'})) RETURN length(path) AS n",
)


def tag(v):
    if isinstance(v, bool) or v is None or isinstance(v, (int, float, str)):
        return v
    if isinstance(v, list):
        return [tag(x) for x in v]
    if isinstance(v, GraphPath):
        return {
            "$path": {
                "nodes": [{"$node": {"labels": sorted(n.labels), "properties": dict(n)}} for n in v.nodes],
                "relationships": [tag(r) for r in v.relationships],
            }
        }
    if isinstance(v, Relationship):
        return {"$relationship": {"type": v.type, "properties": dict(v)}}
    return {"$other": type(v).__name__}


def load(session, neo):
    session.run("MATCH (n) DETACH DELETE n").consume()
    for _, labels, props in neo["nodes"]:
        session.run(f"CREATE (n:{':'.join(labels)}) SET n = $p", p=props).consume()
    ids = {}
    for t, (fl, fk), (tl, tk) in neo["rels"]:
        fw = " AND ".join(f"a.{k} = $f_{k}" for k in fk)
        tw = " AND ".join(f"b.{k} = $t_{k}" for k in tk)
        params = {**{f"f_{k}": v for k, v in fk.items()}, **{f"t_{k}": v for k, v in tk.items()}}
        ids[t] = ids.get(t, 0) + 1
        params["props"] = {"id": ids[t]} if neo.get("edge_ids") else {}
        session.run(
            f"MATCH (a:{fl}), (b:{tl}) WHERE {fw} AND {tw} CREATE (a)-[r:{t}]->(b) SET r = $props", params
        ).consume()


# a relationship without a dash on one or both sides is not Cypher: a syntax error (#679)
for name, arrow in (
    ("gt", ">"),
    ("lt", "<"),
    ("lt_gt", "<>"),
    ("one_dash", "-"),
    ("dash_gt", "->"),
    ("lt_dash", "<-"),
    ("detail_gt", "-[:KNOWS]>"),
    ("lt_detail", "<[:KNOWS]-"),
    ("detail_only", "-[:KNOWS]"),
    ("lt_dash_detail", "<-[:KNOWS]"),
    ("star_gt", ">*"),
    ("dash_star", "-*"),
):
    case(
        f"arrow.{name}",
        "malformed",
        "cyc",
        f"MATCH (a:Person {{id: 1}}){arrow}(b:Person) RETURN b.id AS b",
    )
case(
    "arrow.after_hop",
    "malformed",
    "cyc",
    "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person)>(c:Person) RETURN b.id AS b, c.id AS c",
)
case(
    "arrow.valid_control",
    "malformed",
    "cyc",
    "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person)-->(c:Person) RETURN b.id AS b, c.id AS c",
)


def main():
    url, password = sys.argv[1], sys.argv[2]
    OUT.mkdir(parents=True, exist_ok=True)
    driver = GraphDatabase.driver(url, auth=("neo4j", password))
    driver.verify_connectivity()
    # load() deletes every node: run only on a database that holds nothing yet
    with driver.session(default_access_mode="READ") as s:
        if s.run("MATCH (n) RETURN count(n) AS n").single()["n"]:
            sys.exit("the target database is not empty: record_paths.sh starts a fresh one")
    neos = {}
    for name, build in FIXTURES.items():
        schema, data, mapping, neo = build()
        d = OUT / name
        d.mkdir(exist_ok=True)
        (d / "schema.sql").write_text(schema + "\n")
        (d / "data.sql").write_text(data + "\n")
        (d / "mapping.json").write_text(json.dumps(mapping, indent=1) + "\n")
        neos[name] = neo
    lines = []
    loaded = None
    for id, group, fixture, statement, params, ordered in CASES:
        if loaded != fixture:
            with driver.session() as s:
                load(s, neos[fixture])
            loaded = fixture
        try:
            with driver.session(default_access_mode="READ") as s:
                result = s.run(statement, params)
                columns = list(result.keys())
                rows = [[tag(v) for v in r.values()] for r in result]
            expected = {"ok": True, "columns": columns, "rows": rows}
        except Neo4jError as e:
            code = e.code or ""
            if "TransientError" in code:
                # not an answer to the query: do not publish it as one
                sys.exit(f"{id}: transient error from Neo4j, record again: {code}")
            expected = {"ok": False, "class": code.rsplit(".", 1)[-1], "code": code, "message": (e.message or "")[:300]}
        lines.append(
            json.dumps(
                {
                    "id": id,
                    "suite": "paths",
                    "group": group,
                    "fixture": fixture,
                    "statement": statement,
                    "params": params,
                    "ordered": ordered,
                    "expected": expected,
                },
                sort_keys=True,
            )
        )
    (OUT / "cases.jsonl").write_text("\n".join(lines) + "\n")
    print(len(lines), "cases")


main()
