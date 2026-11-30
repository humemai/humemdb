"""The workload: writes /out/cases.json.

memory   the twenty statements of the graph storage experiment, in order (each one starts from the
         graph the reference holds after the statements before it).
awkward  cases on a small graph with cycles, a self loop, parallel relationships and nulls.
own      reads of the agent memory's own starting tables.

`sql` is the hand-written SQLite of the baseline arm, over the application's tables.
`adapted` holds rewrites in one arm's dialect. They were added after the verbatim run of that arm.
"""

import json
import sys

sys.path.insert(0, "/exp/graph-storage")
from statements import STATEMENTS, seed  # noqa: E402

CITY = [(1, "Amsterdam"), (2, "Utrecht"), (3, "Delft")]
PERSON = [(1, "Alice", 30, 1), (2, "bob", None, 2), (3, "Émile", 25, None), (4, "Dana_100%", 30, 1),
          (5, "Eve", 41, None), (6, "Fay", 50, 3)]
KNOWS = [(10, 1, 2, 2020), (11, 1, 2, 2021), (12, 2, 3, 2019), (13, 3, 1, None), (14, 3, 3, 2022),
         (15, 4, 1, 2018), (16, 2, 1, 2023)]
CHAIN = 40


def N(key, label, **props):
    return {"id": key, "labels": [label], "props": {k: v for k, v in props.items() if v is not None}}


def R(type_, src, dst, **props):
    return {"type": type_, "src": src, "dst": dst, "props": {k: v for k, v in props.items() if v is not None}}


TOY = {
    "nodes": [N(f"c{i}", "City", id=i, name=n) for i, n in CITY]
    + [N(f"p{i}", "Person", id=i, name=n, age=a) for i, n, a, _ in PERSON],
    "rels": [R("LIVES_IN", f"p{i}", f"c{c}") for i, _, _, c in PERSON if c]
    + [R("KNOWS", f"p{a}", f"p{b}", id=i, since=s) for i, a, b, s in KNOWS],
}
CHAIN_GRAPH = {"nodes": [N(f"s{i}", "Step", i=i) for i in range(CHAIN)],
               "rels": [R("NEXT", f"s{i}", f"s{i + 1}") for i in range(CHAIN - 1)]}

# Trails over `knows`: one row per path that uses no relationship twice.
OUT = ("WITH RECURSIVE w(n,d,u) AS (SELECT {s},0,',' UNION ALL SELECT k.b,w.d+1,w.u||k.id||',' FROM w "
       "JOIN knows k ON k.a=w.n WHERE {cond} instr(w.u, ','||k.id||',')=0) ")
UND_E = "(SELECT id, a, b FROM knows UNION ALL SELECT id, b, a FROM knows WHERE a <> b)"


def A(cid, rule, cypher, sql=None, params=None, ordered=False, start="toy", bools=(), json_cols=(), label_columns=()):
    statements = [cypher] if isinstance(cypher, str) else list(cypher)
    if isinstance(sql, str):
        sql = [[sql]]
    return {"id": cid, "group": "awkward", "title": rule, "statements": statements, "sql": sql,
            "params": params or {}, "ordered": ordered, "start": start, "bools": list(bools),
            "json_cols": list(json_cols), "label_columns": list(label_columns)}


def W(cid, rule, cypher, *sql, **kw):
    case = A(cid, rule, cypher, None, **kw)
    case["sql"] = [list(sql)] if sql else None
    return case


TWO = "FROM knows r1 JOIN knows r2 ON r2.b = r1.b"
AWKWARD = [
    A("var.cycle", "variable length over cycles, directed *1..3", "MATCH (p:Person {id: 1})-[:KNOWS*1..3]->(q) RETURN q.id",
      OUT.format(s=1, cond="w.d<3 AND") + "SELECT n FROM w WHERE d>=1"),
    A("var.undirected", "variable length over cycles, undirected *1..2", "MATCH (p:Person {id: 3})-[:KNOWS*1..2]-(q) RETURN q.id",
      f"WITH RECURSIVE e(id,a,b) AS {UND_E}, w(n,d,u) AS (SELECT 3,0,',' UNION ALL SELECT e.b,w.d+1,w.u||e.id||',' FROM w JOIN e ON e.a=w.n WHERE w.d<2 AND instr(w.u, ','||e.id||',')=0) SELECT n FROM w WHERE d>=1"),
    A("var.unbounded", "unbounded * over cycles ends and counts trails", "MATCH (p:Person {id: 1})-[:KNOWS*]->(q) RETURN count(*)",
      OUT.format(s=1, cond="") + "SELECT count(*) FROM w WHERE d>=1"),
    A("var.zero", "*0..1 includes the start node", "MATCH (p:Person {id: 5})-[:KNOWS*0..1]->(q) RETURN q.id",
      "SELECT 5 UNION ALL SELECT b FROM knows WHERE a = 5"),
    A("var.rel_list", "the relationships of a variable-length match", "MATCH (p:Person {id: 3})-[rs:KNOWS*2]->(q) RETURN [r IN rs | r.id], q.id",
      "SELECT json_array(r1.id, r2.id), r2.b FROM knows r1 JOIN knows r2 ON r2.a = r1.b AND r2.id <> r1.id WHERE r1.a = 3", json_cols=(0,)),
    A("var.long_chain", "unbounded * on a chain of 39 relationships", "MATCH (:Step {i: 0})-[:NEXT*]->(x) RETURN count(*), max(x.i)",
      "WITH RECURSIVE w(n,d) AS (SELECT 0,0 UNION ALL SELECT n.b,w.d+1 FROM w JOIN next n ON n.a=w.n) SELECT count(*), max(n) FROM w WHERE d>=1", start="chain"),
    A("uniq.one_pattern", "a relationship is used once per pattern", "MATCH (a:Person)-[:KNOWS]->(b:Person)<-[:KNOWS]-(c:Person) RETURN a.id, b.id, c.id",
      f"SELECT r1.a, r1.b, r2.a {TWO} AND r2.id <> r1.id"),
    A("uniq.comma", "uniqueness across comma-separated patterns", "MATCH (a)-[:KNOWS]->(b), (c)-[:KNOWS]->(d) RETURN count(*)",
      "SELECT count(*) FROM knows r1, knows r2 WHERE r1.id <> r2.id"),
    A("uniq.two_clauses", "two MATCH clauses may reuse a relationship", "MATCH (a)-[:KNOWS]->(b) MATCH (c)-[:KNOWS]->(d) RETURN count(*)",
      "SELECT count(*) FROM knows r1, knows r2"),
    A("uniq.nodes_repeat", "nodes may repeat inside a pattern", "MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN a.id, b.id, c.id",
      "SELECT r1.a, r1.b, r2.b FROM knows r1 JOIN knows r2 ON r2.a = r1.b AND r2.id <> r1.id"),
    A("dir.selfloop", "an undirected pattern matches a self loop once", "MATCH (p:Person {id: 3})-[r:KNOWS]-(q) RETURN r.id, q.id",
      "SELECT id, b FROM knows WHERE a = 3 UNION ALL SELECT id, a FROM knows WHERE b = 3 AND a <> b"),
    A("dir.two_hop", "two undirected hops never reuse a relationship", "MATCH (a:Person {id: 1})-[:KNOWS]-()-[:KNOWS]-(c) RETURN c.id",
      f"WITH e(id,a,b) AS {UND_E} SELECT r2.b FROM e r1 JOIN e r2 ON r2.a = r1.b AND r2.id <> r1.id WHERE r1.a = 1"),
    A("opt.whole", "OPTIONAL MATCH binds the whole pattern or nothing", "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(f)-[:LIVES_IN]->(c) RETURN p.id, f.id, c.id",
      "SELECT p.id, x.fid, x.cid FROM person p LEFT JOIN (SELECT r.a AS src, f.id AS fid, c.id AS cid FROM knows r JOIN person f ON f.id = r.b JOIN city c ON c.id = f.city_id) x ON x.src = p.id"),
    A("opt.where", "WHERE of an OPTIONAL MATCH filters the optional part", "MATCH (p:Person) OPTIONAL MATCH (p)-[r:KNOWS]->(f) WHERE r.since > 2020 RETURN p.id, f.id",
      "SELECT p.id, r.b FROM person p LEFT JOIN knows r ON r.a = p.id AND r.since > 2020"),
    A("opt.count", "count(x) skips unmatched rows, count(*) does not", "MATCH (p:Person) OPTIONAL MATCH (p)-[r:KNOWS]->() RETURN p.id, count(r), count(*)",
      "SELECT p.id, count(r.id), count(*) FROM person p LEFT JOIN knows r ON r.a = p.id GROUP BY p.id"),
    A("null.neq", "<> never matches null", "MATCH (p:Person) WHERE p.age <> 30 RETURN p.id", "SELECT id FROM person WHERE age <> 30"),
    A("null.in", "IN over a list with null is unknown", "MATCH (p:Person) RETURN p.id, p.age IN [30, null]",
      "SELECT id, age IN (30, NULL) FROM person", bools=(1,)),
    A("null.order", "descending order puts null first", "MATCH (p:Person) RETURN p.id ORDER BY p.age DESC, p.id",
      "SELECT id FROM person ORDER BY age DESC NULLS FIRST, id", ordered=True),
    A("null.literals", "comparisons with null are null", "RETURN null = null AS a, null <> null AS b, 1 < null AS c",
      "SELECT NULL = NULL, NULL <> NULL, 1 < NULL"),
    A("type.int_string", "a number never equals a string", "MATCH (p:Person) WHERE p.age = '30' RETURN p.id",
      "SELECT id FROM person WHERE FALSE"),
    A("type.cross", "ordering across types is null, equality is false", "RETURN 1 < '2' AS a, '1' = 1 AS b, 1 = 1.0 AS c",
      "SELECT NULL, 0, 1 = 1.0", bools=(1, 2)),
    A("num.arithmetic", "integer division, remainder sign, float power", "RETURN 7 / 2 AS a, -7 / 2 AS b, -7 % 3 AS c, 7.0 / 2 AS d, 2 ^ 3 AS e",
      "SELECT 7 / 2, -7 / 2, -7 % 3, 7.0 / 2, pow(2, 3)"),
    A("num.div_zero", "integer division by zero raises", "MATCH (p:Person {id: 1}) RETURN p.age / 0",
      "SELECT age / 0 FROM person WHERE id = 1"),
    A("str.contains", "CONTAINS takes % and _ literally", "MATCH (p:Person) WHERE p.name CONTAINS '_100%' RETURN p.id",
      "SELECT id FROM person WHERE instr(name, '_100%') > 0"),
    A("agg.empty", "aggregates over no rows", "MATCH (p:Person) WHERE p.id > 99 RETURN sum(p.age), avg(p.age), count(p), collect(p.age)",
      "SELECT coalesce(sum(age), 0), avg(age), count(id), json_group_array(age) FILTER (WHERE age IS NOT NULL) FROM person WHERE id > 99", json_cols=(3,)),
    A("unknown.label", "a label that does not exist", "MATCH (x:Persn) RETURN x.name", "SELECT name FROM persn"),
    A("unknown.type", "a relationship type that does not exist", "MATCH (:Person {id: 1})-[:KNOW]->(q) RETURN q.id",
      "SELECT b FROM know WHERE a = 1"),
    A("unknown.property", "a property that does not exist", "MATCH (p:Person) WHERE p.agee > 1 RETURN p.id",
      "SELECT id FROM person WHERE agee > 1"),
    A("param.list", "a list parameter", "MATCH (p:Person) WHERE p.id IN $ids RETURN p.id",
      "SELECT id FROM person WHERE id IN (SELECT value FROM json_each($ids))", params={"ids": [1, 3, 99]}),
    A("param.quote", "a parameter that holds quotes stays a value", "MATCH (p:Person {name: $n}) RETURN p.id",
      "SELECT id FROM person WHERE name = $n", params={"n": "x' OR '1'='1"}),
    A("param.missing", "a missing parameter raises", "MATCH (p:Person {id: $missing}) RETURN p.id",
      "SELECT id FROM person WHERE id = $missing"),
    W("merge.match", "MERGE that matches", "MERGE (c:City {name: 'Delft'}) ON CREATE SET c.id = 4 ON MATCH SET c.name = 'Delft!'",
      "INSERT INTO city(id, name) VALUES (4, 'Delft') ON CONFLICT (name) DO UPDATE SET name = 'Delft!'"),
    W("merge.create", "MERGE that creates", "MERGE (c:City {name: 'Leiden'}) ON CREATE SET c.id = 4 ON MATCH SET c.name = 'x'",
      "INSERT INTO city(id, name) VALUES (4, 'Leiden') ON CONFLICT (name) DO UPDATE SET name = 'x'"),
    W("merge.rows", "MERGE over several input rows creates once", "UNWIND ['Leiden', 'Leiden', 'Delft'] AS n MERGE (c:City {name: n}) ON CREATE SET c.id = 4",
      "INSERT INTO city(id, name) SELECT 4, n FROM (SELECT DISTINCT value AS n FROM json_each('[\"Leiden\",\"Leiden\",\"Delft\"]')) WHERE true ON CONFLICT (name) DO NOTHING"),
    W("merge.rel", "MERGE a relationship between bound nodes", "MATCH (a:Person {id: 4}), (b:Person {id: 5}) MERGE (a)-[r:KNOWS {since: 2026}]->(b) ON CREATE SET r.id = 200",
      "INSERT INTO knows(id, a, b, since) SELECT 200, 4, 5, 2026 WHERE NOT EXISTS (SELECT 1 FROM knows WHERE a = 4 AND b = 5 AND since = 2026)"),
    W("merge.whole", "MERGE of a partly existing path creates the whole path", "MERGE (a:Person {id: 1})-[:KNOWS {since: 1999}]->(b:City {name: 'Delft'})"),
    W("merge.null", "MERGE on a null property raises", "MERGE (c:City {name: null})", "INSERT INTO city(name) VALUES (NULL)"),
    W("set.null", "SET to null removes the property", "MATCH (p:Person {id: 1}) SET p.age = null",
      "UPDATE person SET age = NULL WHERE id = 1"),
    W("set.order", "SET items apply from left to right", "MATCH (a:Person {id: 1}), (b:Person {id: 3}) SET a.age = b.age, b.age = a.age",
      "UPDATE person SET age = (SELECT age FROM person WHERE id = 3) WHERE id = 1",
      "UPDATE person SET age = (SELECT age FROM person WHERE id = 1) WHERE id = 3"),
    W("create.rel", "CREATE one relationship per matched row", "MATCH (a:Person {id: 5}), (b:Person) WHERE b.id < 3 CREATE (a)-[:KNOWS {id: 100 + b.id, since: 2026}]->(b)",
      "INSERT INTO knows(id, a, b, since) SELECT 100 + b.id, 5, b.id, 2026 FROM person b WHERE b.id < 3"),
    W("create.new_label", "CREATE with a label that does not exist yet", "CREATE (:Allergen {name: 'peanut'})",
      "INSERT INTO allergen(name) VALUES ('peanut')"),
    W("write.error_midway", "a statement that fails on its third row writes nothing", "UNWIND [1, 2, 0] AS x CREATE (:City {id: 10 + x, name: toString(10 / x)})",
      "INSERT INTO city(id, name) SELECT 10 + value, CAST(10 / value AS TEXT) FROM json_each('[1,2,0]')"),
    W("delete.detach", "DETACH DELETE removes the node and its relationships", "MATCH (p:Person {id: 1}) DETACH DELETE p",
      "DELETE FROM knows WHERE a = 1 OR b = 1", "DELETE FROM person WHERE id = 1"),
    W("delete.connected", "DELETE of a connected node raises", "MATCH (p:Person {id: 1}) DELETE p",
      ["guard", "SELECT 1 FROM knows WHERE a = 1 OR b = 1 UNION ALL SELECT 1 FROM person WHERE id = 1 AND city_id IS NOT NULL"],
      "DELETE FROM person WHERE id = 1"),
    W("delete.fk_only", "a node whose only relationship is its own foreign key is connected", "MATCH (p:Person {id: 6}) DELETE p",
      ["guard", "SELECT 1 FROM knows WHERE a = 6 OR b = 6 UNION ALL SELECT 1 FROM person WHERE id = 6 AND city_id IS NOT NULL"],
      "DELETE FROM person WHERE id = 6"),
    W("delete.target", "DETACH DELETE of the target of a foreign key", "MATCH (c:City {id: 1}) DETACH DELETE c",
      "UPDATE person SET city_id = NULL WHERE city_id = 1", "DELETE FROM city WHERE id = 1"),
]


def memory_start():
    g = seed()
    return {"nodes": [{"id": f"n{i}", "labels": sorted(l), "props": p} for i, (l, p) in g.nodes.items()],
            "rels": [{"type": t, "src": f"n{s}", "dst": f"n{d}", "props": p} for t, s, d, p in g.edges.values()]}


def own_cases():
    by_key = {s["key"]: s for s in STATEMENTS}
    out = []
    for cid, cypher, ordered, label_columns, sql in [
        ("own.s12", by_key["s12"]["cypher"], True, [],
         "SELECT f.predicate, f.object FROM person p JOIN fact f ON f.subject_id = p.id WHERE p.name = 'Ada' AND f.superseded_by IS NULL ORDER BY 1, 2"),
        ("own.s13", by_key["s13"]["cypher"], False, [1],
         "SELECT 'AUTHOR', json_array('Message'), m.text FROM person p JOIN message m ON m.author_id = p.id WHERE p.name = 'Ada' UNION ALL SELECT 'ABOUT', json_array('Fact'), f.object FROM person p JOIN fact f ON f.subject_id = p.id WHERE p.name = 'Ada'"),
        ("own.s14", by_key["s14"]["cypher"], False, [],
         "WITH RECURSIVE w(id, d, used) AS (SELECT f.superseded_by, 1, ',' || f.id || ',' FROM fact f JOIN fact g ON g.id = f.superseded_by WHERE f.id = 4 UNION ALL SELECT f.superseded_by, w.d + 1, w.used || f.id || ',' FROM w JOIN fact f ON f.id = w.id JOIN fact g ON g.id = f.superseded_by WHERE w.d < 5 AND instr(w.used, ',' || f.id || ',') = 0) SELECT g.id, g.object FROM w JOIN fact g ON g.id = w.id"),
        ("own.used", "MATCH (m:Message)-[u:USED]->(t:Tool) RETURN m.id, t.name, u.ok", False, [],
         "SELECT u.message_id, t.name, u.ok FROM message_tool u JOIN tool t ON t.id = u.tool_id"),
    ]:
        case = A(cid, "a read of the application's own tables", cypher, sql, ordered=ordered, start="memory0",
                 label_columns=label_columns, bools=(2,) if cid == "own.used" else (), json_cols=(1,) if cid == "own.s13" else ())
        case["group"] = "own"
        out.append(case)
    return out


def main():
    memory = [{"id": s["key"], "group": "memory", "title": s["title"], "start": "memory",
               "statements": [c.strip() for c in s["cypher"].split(";")] * s["times"], "params": {},
               "ordered": s["ordered"], "label_columns": {"s10": [1], "s13": [1], "s15": [0]}.get(s["key"], []),
               "needs_full": s["key"] in ("s10", "s17")} for s in STATEMENTS]
    graphs = {"toy": TOY, "chain": CHAIN_GRAPH, "memory0": memory_start(), "empty": {"nodes": [], "rels": []}}
    with open("/out/cases.json", "w") as f:
        json.dump({"graphs": graphs, "cases": memory + AWKWARD + own_cases()}, f, ensure_ascii=False, indent=1)
    print(len(memory), "memory,", len(AWKWARD), "awkward,", len(own_cases()), "own")


if __name__ == "__main__":
    main()
