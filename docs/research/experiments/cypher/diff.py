"""First differential test: Cypher on a graph engine against hand-written SQL on mapped tables.

There is no translator yet, so the SQL side is the translation the notes propose, written by hand.
Each read case has the Cypher text, the proposed SQL per dialect, and where useful the naive SQL
that a simple translator would emit. Rows are compared as a multiset (or in order, when the case
orders them). Each write case runs the Cypher statement and the proposed SQL statements on a fresh
copy of the toy data and compares the whole resulting graph.

Mapping of the toy schema: city and person are vertex tables; knows is an edge table with its own
key; person.city_id is the edge type LIVES_IN (identity = the person row).

Run:
  docker run -d --rm --name hdb2-neo4j -p 127.0.0.1:55687:7687 -e NEO4J_AUTH=none neo4j:2026.10.2
  uv run --with "apsw==3.54.1.0" --with "duckdb==2.0.1" --with "psycopg[binary]" --with neo4j python diff.py out.json
"""

import json
import math
import sys
from collections import Counter

PG = "host=127.0.0.1 port=55319 user=postgres password=hdb2 dbname=postgres"
REFS = {"neo4j": "bolt://127.0.0.1:55687", "memgraph": "bolt://127.0.0.1:55688"}
ENGINES = ("sqlite", "duckdb", "postgres")

CITY = [(1, "Amsterdam"), (2, "Utrecht"), (3, "Delft")]
PERSON = [(1, "Alice", 30, 1), (2, "bob", None, 2), (3, "Émile", 25, None), (4, "Dana_100%", 30, 1), (5, "Eve", 41, None), (6, "Fay", 50, 3)]
KNOWS = [(10, 1, 2, 2020), (11, 1, 2, 2021), (12, 2, 3, 2019), (13, 3, 1, None), (14, 3, 3, 2022), (15, 4, 1, 2018), (16, 2, 1, 2023)]


def ddl(engine):
    ref = lambda t: "" if engine == "duckdb" else f" REFERENCES {t}(id)"
    return ["CREATE TABLE city(id BIGINT PRIMARY KEY, name TEXT NOT NULL UNIQUE)" if engine != "sqlite" else "CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
            f"CREATE TABLE person({'id INTEGER' if engine == 'sqlite' else 'id BIGINT'} PRIMARY KEY, name TEXT NOT NULL, age BIGINT, city_id BIGINT{ref('city')})",
            f"CREATE TABLE knows({'id INTEGER' if engine == 'sqlite' else 'id BIGINT'} PRIMARY KEY, a BIGINT NOT NULL{ref('person')}, b BIGINT NOT NULL{ref('person')}, since BIGINT)"]


def inserts():
    v = lambda x: "NULL" if x is None else ("'" + x.replace("'", "''") + "'" if isinstance(x, str) else str(x))
    for t, rows in (("city", CITY), ("person", PERSON), ("knows", KNOWS)):
        for r in rows:
            yield f"INSERT INTO {t} VALUES ({','.join(v(x) for x in r)})"


def cypher_setup():
    v = lambda x: "null" if x is None else json.dumps(x, ensure_ascii=False)
    for i, n in CITY:
        yield f"CREATE (:City {{id:{i}, name:{v(n)}}})"
    for i, n, a, _ in PERSON:
        yield f"CREATE (:Person {{id:{i}, name:{v(n)}, age:{v(a)}}})"
    for i, _, _, c in PERSON:
        if c:
            yield f"MATCH (p:Person {{id:{i}}}), (c:City {{id:{c}}}) CREATE (p)-[:LIVES_IN]->(c)"
    for i, a, b, s in KNOWS:
        yield f"MATCH (a:Person {{id:{a}}}), (b:Person {{id:{b}}}) CREATE (a)-[:KNOWS {{id:{i}, since:{v(s)}}}]->(b)"


def S(all_=None, naive=None, **per):
    return {e: per.get(e, all_) for e in ENGINES}


def case(cid, rule, cypher, sql, naive=None, ordered=False, js=(), bools=(), params=None):
    return {"id": cid, "rule": rule, "cypher": cypher, "sql": sql, "naive": naive, "ordered": ordered, "js": js, "bools": bools, "params": params or {}}


TWO = "FROM knows r1 JOIN knows r2 ON r2.b = r1.b"
LIST = {"sqlite": "json_group_array({x}{o}) FILTER (WHERE {x} IS NOT NULL)",
        "duckdb": "coalesce(list({x}{o}) FILTER (WHERE {x} IS NOT NULL), [])",
        "postgres": "coalesce(array_agg({x}{o}) FILTER (WHERE {x} IS NOT NULL), ARRAY[]::bigint[])"}
UND = "SELECT {c} FROM knows r WHERE r.a = 1 UNION ALL SELECT {d} FROM knows r WHERE r.b = 1 AND r.a <> r.b"

READS = [
    case("uniq.one_pattern", "a relationship is used once per MATCH pattern",
         "MATCH (a:Person)-[:KNOWS]->(b:Person)<-[:KNOWS]-(c:Person) RETURN a.id, b.id, c.id",
         S(f"SELECT r1.a, r1.b, r2.a {TWO} AND r2.id <> r1.id"), S(f"SELECT r1.a, r1.b, r2.a {TWO}")),
    case("uniq.comma_patterns", "uniqueness covers all comma-separated patterns of one MATCH",
         "MATCH (a)-[:KNOWS]->(b), (c)-[:KNOWS]->(d) RETURN count(*)",
         S("SELECT count(*) FROM knows r1, knows r2 WHERE r1.id <> r2.id"), S("SELECT count(*) FROM knows r1, knows r2")),
    case("uniq.two_clauses", "two MATCH clauses may reuse a relationship",
         "MATCH (a)-[:KNOWS]->(b) MATCH (c)-[:KNOWS]->(d) RETURN count(*)",
         S("SELECT count(*) FROM knows r1, knows r2"), S("SELECT count(*) FROM knows r1, knows r2 WHERE r1.id <> r2.id")),
    case("uniq.nodes_repeat", "nodes may repeat inside a pattern",
         "MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN a.id, b.id, c.id",
         S("SELECT r1.a, r1.b, r2.b FROM knows r1 JOIN knows r2 ON r2.a = r1.b AND r2.id <> r1.id"),
         S("SELECT r1.a, r1.b, r2.b FROM knows r1 JOIN knows r2 ON r2.a = r1.b AND r2.id <> r1.id AND r1.a <> r2.b")),
    case("dir.undirected", "an undirected pattern matches both directions and a self loop once",
         "MATCH (p:Person {id:1})-[r:KNOWS]-(q) RETURN r.id, q.id",
         S(UND.format(c="r.id, r.b", d="r.id, r.a")), S("SELECT r.id, r.b FROM knows r WHERE r.a = 1 UNION SELECT r.id, r.a FROM knows r WHERE r.b = 1")),
    case("dir.undirected_selfloop", "self loop in an undirected pattern",
         "MATCH (p:Person {id:3})-[r:KNOWS]-(q) RETURN r.id, q.id",
         S("SELECT r.id, r.b FROM knows r WHERE r.a = 3 UNION ALL SELECT r.id, r.a FROM knows r WHERE r.b = 3 AND r.a <> r.b"),
         S("SELECT r.id, r.b FROM knows r WHERE r.a = 3 UNION ALL SELECT r.id, r.a FROM knows r WHERE r.b = 3")),
    case("multi.parallel", "parallel relationships give one row each",
         "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.id, b.id",
         S("SELECT a, b FROM knows"), S("SELECT DISTINCT a, b FROM knows")),
    case("opt.whole_pattern", "OPTIONAL MATCH binds the whole pattern or nothing",
         "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(f)-[:LIVES_IN]->(c) RETURN p.id, f.id, c.id",
         S("SELECT p.id, x.fid, x.cid FROM person p LEFT JOIN (SELECT r.a AS src, f.id AS fid, c.id AS cid FROM knows r JOIN person f ON f.id = r.b JOIN city c ON c.id = f.city_id) x ON x.src = p.id"),
         S("SELECT p.id, f.id, c.id FROM person p LEFT JOIN knows r ON r.a = p.id LEFT JOIN person f ON f.id = r.b LEFT JOIN city c ON c.id = f.city_id")),
    case("opt.where_inside", "WHERE of an OPTIONAL MATCH filters the optional part only",
         "MATCH (p:Person) OPTIONAL MATCH (p)-[r:KNOWS]->(f) WHERE r.since > 2020 RETURN p.id, f.id",
         S("SELECT p.id, r.b FROM person p LEFT JOIN knows r ON r.a = p.id AND r.since > 2020"),
         S("SELECT p.id, r.b FROM person p LEFT JOIN knows r ON r.a = p.id WHERE r.since > 2020")),
    case("opt.count", "count(x) skips unmatched rows, count(*) does not",
         "MATCH (p:Person) OPTIONAL MATCH (p)-[r:KNOWS]->() RETURN p.id, count(r), count(*)",
         S("SELECT p.id, count(r.id), count(*) FROM person p LEFT JOIN knows r ON r.a = p.id GROUP BY p.id")),
    case("null.neq", "<> never matches null", "MATCH (p:Person) WHERE p.age <> 30 RETURN p.id",
         S("SELECT id FROM person WHERE age <> 30")),
    case("null.in_list", "IN over a list with null is unknown", "MATCH (p:Person) RETURN p.id, p.age IN [30, null]",
         S("SELECT id, age IN (30, NULL) FROM person"), bools=(1,)),
    case("order.asc", "ascending order puts null last", "MATCH (p:Person) RETURN p.id ORDER BY p.age ASC, p.id",
         S("SELECT id FROM person ORDER BY age ASC NULLS LAST, id"), S("SELECT id FROM person ORDER BY age ASC, id"), ordered=True),
    case("order.desc", "descending order puts null first", "MATCH (p:Person) RETURN p.id ORDER BY p.age DESC, p.id",
         S("SELECT id FROM person ORDER BY age DESC NULLS FIRST, id"), S("SELECT id FROM person ORDER BY age DESC, id"), ordered=True),
    case("agg.collect_nulls", "collect() drops nulls", "MATCH (p:Person) WITH p ORDER BY p.id RETURN collect(p.age)",
         {e: "SELECT " + LIST[e].format(x="age", o=" ORDER BY id") + " FROM person" for e in ENGINES},
         {"sqlite": "SELECT json_group_array(age ORDER BY id) FROM person", "duckdb": "SELECT list(age ORDER BY id) FROM person", "postgres": "SELECT array_agg(age ORDER BY id) FROM person"}, js=(0,)),
    case("agg.collect_empty", "collect() over no rows is an empty list", "MATCH (p:Person) WHERE p.id > 99 RETURN collect(p.age)",
         {e: "SELECT " + LIST[e].format(x="age", o="") + " FROM person WHERE id > 99" for e in ENGINES},
         {"sqlite": "SELECT json_group_array(age) FROM person WHERE id > 99", "duckdb": "SELECT list(age) FROM person WHERE id > 99", "postgres": "SELECT array_agg(age) FROM person WHERE id > 99"}, js=(0,)),
    case("agg.sum_empty", "sum() over no rows is 0, avg() is null", "MATCH (p:Person) WHERE p.id > 99 RETURN sum(p.age), avg(p.age), count(p)",
         S("SELECT coalesce(sum(age), 0), avg(age), count(id) FROM person WHERE id > 99"), S("SELECT sum(age), avg(age), count(id) FROM person WHERE id > 99")),
    case("agg.group_by_node", "the grouping key is the node, not its printed properties",
         "MATCH (p:Person)-[:LIVES_IN]->(c:City) RETURN c.name, count(p)",
         S("SELECT c.name, count(p.id) FROM person p JOIN city c ON c.id = p.city_id GROUP BY c.id, c.name")),
    case("agg.distinct", "count(DISTINCT node)", "MATCH (a:Person)-[:KNOWS]->(b) RETURN count(DISTINCT b)",
         S("SELECT count(DISTINCT b) FROM knows")),
    case("num.int_div", "integer divided by integer is an integer", "MATCH (p:Person) WHERE p.age IS NOT NULL RETURN p.id, p.age / 4, -7 / 2",
         S("SELECT id, age / 4, -7 / 2 FROM person WHERE age IS NOT NULL", duckdb="SELECT id, age // 4, -7 // 2 FROM person WHERE age IS NOT NULL"),
         S("SELECT id, age / 4, -7 / 2 FROM person WHERE age IS NOT NULL")),
    case("num.div_zero", "integer division by zero is an error", "MATCH (p:Person {id:1}) RETURN p.age / 0",
         S("SELECT age / 0 FROM person WHERE id = 1", duckdb="SELECT age // 0 FROM person WHERE id = 1")),
    case("num.mod_power", "% keeps the sign of the dividend, ^ gives a float", "RETURN -7 % 3, 2 ^ 3, 7.0 / 2",
         S("SELECT -7 % 3, pow(2, 3), 7.0 / 2", duckdb="SELECT -7 % 3, pow(2, 3), CAST(7 AS DOUBLE) / 2", postgres="SELECT -7 % 3, power(2::float8, 3), 7.0::float8 / 2")),
    case("num.round", "round() on a negative half", "RETURN round(-2.5), round(2.5), round(-1.5)",
         S("SELECT floor(-2.5 + 0.5), floor(2.5 + 0.5), floor(-1.5 + 0.5)",
           duckdb="SELECT floor(CAST(-2.5 AS DOUBLE) + 0.5), floor(CAST(2.5 AS DOUBLE) + 0.5), floor(CAST(-1.5 AS DOUBLE) + 0.5)",
           postgres="SELECT floor(-2.5::float8 + 0.5), floor(2.5::float8 + 0.5), floor(-1.5::float8 + 0.5)"),
         S("SELECT round(-2.5), round(2.5), round(-1.5)", postgres="SELECT round(-2.5::float8), round(2.5::float8), round(-1.5::float8)")),
    case("type.int_vs_string", "a number never equals a string", "MATCH (p:Person) WHERE p.age = '30' RETURN p.id",
         S("SELECT id FROM person WHERE FALSE"), S("SELECT id FROM person WHERE age = '30'")),
    case("type.to_integer", "toInteger() of text that is not a number is null", "RETURN toInteger('abc'), toInteger('42')",
         S(sqlite="SELECT CASE WHEN 'abc' GLOB '[0-9]*' AND 'abc' NOT GLOB '*[^0-9]*' THEN CAST('abc' AS INTEGER) END, CAST('42' AS INTEGER)",
           duckdb="SELECT TRY_CAST('abc' AS BIGINT), TRY_CAST('42' AS BIGINT)",
           postgres="SELECT CASE WHEN 'abc' ~ '^-?[0-9]+$' THEN CAST(NULLIF('abc','abc') AS BIGINT) END, CAST('42' AS BIGINT)"),
         S("SELECT CAST('abc' AS INTEGER), CAST('42' AS INTEGER)")),
    case("str.starts_with", "STARTS WITH is case sensitive", "MATCH (p:Person) WHERE p.name STARTS WITH 'a' RETURN p.id",
         S("SELECT id FROM person WHERE substr(name, 1, length('a')) = 'a'", postgres="SELECT id FROM person WHERE starts_with(name, 'a')"),
         S("SELECT id FROM person WHERE name LIKE 'a%'")),
    case("str.contains_wildcard", "CONTAINS takes % and _ literally", "MATCH (p:Person) WHERE p.name CONTAINS '_100%' RETURN p.id",
         S("SELECT id FROM person WHERE instr(name, '_100%') > 0", postgres="SELECT id FROM person WHERE strpos(name, '_100%') > 0"),
         S("SELECT id FROM person WHERE name LIKE '%' || 'a%' || '%'")),
    case("str.upper", "toUpper() is Unicode", "MATCH (p:Person {id:3}) RETURN toUpper(p.name)",
         S("SELECT upper(name) FROM person WHERE id = 3")),
    case("str.substring", "substring() counts from 0", "MATCH (p:Person {id:1}) RETURN substring(p.name, 0, 2), substring(p.name, 2), size(p.name)",
         S("SELECT substr(name, 0 + 1, 2), substr(name, 2 + 1), length(name) FROM person WHERE id = 1"),
         S("SELECT substr(name, 0, 2), substr(name, 2), length(name) FROM person WHERE id = 1")),
    case("str.concat_number", "+ joins a string and a number", "MATCH (p:Person {id:1}) RETURN p.name + p.age",
         S("SELECT name || CAST(age AS TEXT) FROM person WHERE id = 1")),
    case("list.unwind", "UNWIND keeps null elements", "UNWIND [3, null, 1] AS x RETURN x",
         S(sqlite="SELECT value FROM json_each('[3,null,1]')", duckdb="SELECT unnest([3, NULL, 1])", postgres="SELECT unnest(ARRAY[3, NULL, 1])")),
    case("list.unwind_null", "UNWIND null gives no row", "UNWIND null AS x RETURN x",
         S(sqlite="SELECT value FROM json_each(NULL)", duckdb="SELECT unnest(CAST(NULL AS BIGINT[]))", postgres="SELECT unnest(NULL::bigint[])")),
    case("list.in_param", "IN with one list parameter", "MATCH (p:Person) WHERE p.id IN $ids RETURN p.id",
         S(sqlite="SELECT id FROM person WHERE id IN (SELECT value FROM json_each($ids))", duckdb="SELECT id FROM person WHERE list_contains($ids, id)", postgres="SELECT id FROM person WHERE id = ANY(%(ids)s)"), params={"ids": [1, 3, 99]}),
    case("list.index", "list indexing starts at 0 and accepts -1", "RETURN [10, 20, 30][0], [10, 20, 30][-1]",
         S(sqlite="SELECT json_extract('[10,20,30]', '$[0]'), json_extract('[10,20,30]', '$[#-1]')", duckdb="SELECT ([10,20,30])[0 + 1], ([10,20,30])[-1]",
           postgres="SELECT (a)[0 + 1], (a)[array_length(a, 1) - 1 + 1] FROM (SELECT ARRAY[10,20,30] AS a) t")),
    case("var.trail", "*1..3 returns one row per path without a repeated relationship",
         "MATCH (p:Person {id:3})-[:KNOWS*1..3]->(q) RETURN q.id",
         S(sqlite="WITH RECURSIVE w(n,d,u) AS (SELECT 3,0,',' UNION ALL SELECT k.b,w.d+1,w.u||k.id||',' FROM w CROSS JOIN knows k ON k.a=w.n WHERE w.d<3 AND instr(w.u, ','||k.id||',')=0) SELECT n FROM w WHERE d>=1",
           duckdb="WITH RECURSIVE w(n,d,u) AS (SELECT CAST(3 AS BIGINT),0,CAST([] AS BIGINT[]) UNION ALL SELECT k.b,w.d+1,list_append(w.u,k.id) FROM w JOIN knows k ON k.a=w.n WHERE w.d<3 AND NOT list_contains(w.u,k.id)) SELECT n FROM w WHERE d>=1",
           postgres="WITH RECURSIVE w(n,d,u) AS (SELECT CAST(3 AS BIGINT),0,CAST(ARRAY[] AS BIGINT[]) UNION ALL SELECT k.b,w.d+1,w.u||k.id FROM w JOIN knows k ON k.a=w.n WHERE w.d<3 AND k.id <> ALL(w.u)) SELECT n FROM w WHERE d>=1"),
         S("WITH RECURSIVE w(n,d) AS (SELECT CAST(3 AS BIGINT),0 UNION ALL SELECT k.b,w.d+1 FROM w JOIN knows k ON k.a=w.n WHERE w.d<3) SELECT n FROM w WHERE d>=1")),
    case("var.zero_length", "*0..1 includes the start node", "MATCH (p:Person {id:5})-[:KNOWS*0..1]->(q) RETURN q.id",
         S("SELECT 5 UNION ALL SELECT b FROM knows WHERE a = 5")),
    case("path.exists", "a pattern predicate is a semi join", "MATCH (p:Person) WHERE NOT (p)-[:KNOWS]->() RETURN p.id",
         S("SELECT id FROM person p WHERE NOT EXISTS (SELECT 1 FROM knows r WHERE r.a = p.id)")),
    case("with.limit", "ORDER BY and LIMIT in WITH apply before the next MATCH",
         "MATCH (p:Person) WITH p ORDER BY p.id LIMIT 2 MATCH (p)-[:KNOWS]->(q) RETURN p.id, q.id",
         S("SELECT p.id, r.b FROM (SELECT * FROM person ORDER BY id LIMIT 2) p JOIN knows r ON r.a = p.id")),
]


def seq(*stmts):
    return {e: list(stmts) for e in ENGINES}


def write(cid, rule, cypher, sql, naive=None):
    return {"id": cid, "rule": rule, "cypher": cypher, "sql": sql, "naive": naive}


WRITES = [
    write("w.create_node", "CREATE of a node is one INSERT", "CREATE (:Person {id: 7, name: 'Gus'})",
          seq("INSERT INTO person(id, name) VALUES (7, 'Gus')")),
    write("w.create_edge_table", "CREATE of a relationship backed by an edge table is one INSERT per matched pair",
          "MATCH (a:Person {id: 5}), (b:Person) WHERE b.id < 3 CREATE (a)-[:KNOWS {id: 100 + b.id, since: 2026}]->(b)",
          seq("INSERT INTO knows(id, a, b, since) SELECT 100 + b.id, 5, b.id, 2026 FROM person b WHERE b.id < 3")),
    write("w.create_fk_edge", "CREATE of a foreign-key relationship is an UPDATE of an empty column",
          "MATCH (p:Person {id: 3}), (c:City {id: 3}) CREATE (p)-[:LIVES_IN]->(c)",
          seq("UPDATE person SET city_id = 3 WHERE id = 3 AND city_id IS NULL")),
    write("w.delete_edge", "DELETE of an edge-table relationship deletes its row",
          "MATCH (:Person {id: 1})-[r:KNOWS]->(:Person {id: 2}) DELETE r",
          seq("DELETE FROM knows WHERE a = 1 AND b = 2")),
    write("w.delete_fk_edge", "DELETE of a foreign-key relationship sets the column to null",
          "MATCH (:Person {id: 1})-[r:LIVES_IN]->(:City) DELETE r",
          seq("UPDATE person SET city_id = NULL WHERE id = 1 AND city_id IS NOT NULL")),
    write("w.set_property", "SET of a property is an UPDATE", "MATCH (p:Person) WHERE p.age > 28 SET p.age = p.age + 1",
          seq("UPDATE person SET age = age + 1 WHERE age > 28")),
    write("w.set_null", "SET to null and REMOVE clear the column", "MATCH (p:Person {id: 1}) SET p.age = null",
          seq("UPDATE person SET age = NULL WHERE id = 1")),
    write("w.set_item_order", "SET items apply from left to right, a later item sees an earlier one",
          "MATCH (a:Person {id:1}), (b:Person {id:3}) SET a.age = b.age, b.age = a.age",
          seq("UPDATE person SET age = (SELECT age FROM person WHERE id = 3) WHERE id = 1", "UPDATE person SET age = (SELECT age FROM person WHERE id = 1) WHERE id = 3"),
          naive=seq("UPDATE person SET age = CASE id WHEN 1 THEN (SELECT age FROM person WHERE id = 3) WHEN 3 THEN (SELECT age FROM person WHERE id = 1) END WHERE id IN (1, 3)")),
    write("w.detach_delete", "DETACH DELETE removes incident rows first, then the node",
          "MATCH (p:Person {id: 1}) DETACH DELETE p",
          seq("DELETE FROM knows WHERE a = 1 OR b = 1", "DELETE FROM person WHERE id = 1")),
    write("w.delete_connected", "DELETE of a node that has relationships is an error",
          "MATCH (p:Person {id: 1}) DELETE p",
          seq(("guard", "SELECT 1 FROM knows WHERE a = 1 OR b = 1 UNION ALL SELECT 1 FROM person WHERE id = 1 AND city_id IS NOT NULL"), "DELETE FROM person WHERE id = 1"),
          naive=seq("DELETE FROM person WHERE id = 1")),
    write("w.delete_fk_only", "a node whose only relationship is its own foreign key is still connected",
          "MATCH (p:Person {id: 6}) DELETE p",
          seq(("guard", "SELECT 1 FROM knows WHERE a = 6 OR b = 6 UNION ALL SELECT 1 FROM person WHERE id = 6 AND city_id IS NOT NULL"), "DELETE FROM person WHERE id = 6"),
          naive=seq("DELETE FROM person WHERE id = 6")),
    write("w.delete_target_fk", "DETACH DELETE of a foreign-key target nulls the referencing column",
          "MATCH (c:City {id: 1}) DETACH DELETE c",
          seq("UPDATE person SET city_id = NULL WHERE city_id = 1", "DELETE FROM city WHERE id = 1")),
    write("w.merge_node_create", "MERGE on a unique key creates when absent",
          "MERGE (c:City {name: 'Leiden'}) ON CREATE SET c.id = 4 ON MATCH SET c.name = 'x'",
          seq("INSERT INTO city(id, name) VALUES (4, 'Leiden') ON CONFLICT (name) DO UPDATE SET name = 'x'")),
    write("w.merge_node_match", "MERGE on a unique key matches when present",
          "MERGE (c:City {name: 'Delft'}) ON CREATE SET c.id = 4 ON MATCH SET c.name = 'Delft!'",
          seq("INSERT INTO city(id, name) VALUES (4, 'Delft') ON CONFLICT (name) DO UPDATE SET name = 'Delft!'")),
    write("w.merge_rows", "MERGE for several input rows creates once",
          "UNWIND ['Leiden', 'Leiden', 'Delft'] AS n MERGE (c:City {name: n}) ON CREATE SET c.id = 4",
          {"sqlite": ["INSERT INTO city(id, name) SELECT 4, n FROM (SELECT DISTINCT value AS n FROM json_each('[\"Leiden\",\"Leiden\",\"Delft\"]')) WHERE true ON CONFLICT (name) DO NOTHING"],
           "duckdb": ["INSERT INTO city(id, name) SELECT 4, n FROM (SELECT DISTINCT unnest(['Leiden','Leiden','Delft']) AS n) ON CONFLICT (name) DO NOTHING"],
           "postgres": ["INSERT INTO city(id, name) SELECT 4, n FROM (SELECT DISTINCT unnest(ARRAY['Leiden','Leiden','Delft']) AS n) s ON CONFLICT (name) DO NOTHING"]}),
    write("w.merge_edge", "MERGE of a relationship between bound nodes inserts when no match exists",
          "MATCH (a:Person {id: 4}), (b:Person {id: 5}) MERGE (a)-[r:KNOWS {since: 2026}]->(b) ON CREATE SET r.id = 200",
          seq("INSERT INTO knows(id, a, b, since) SELECT 200, 4, 5, 2026 WHERE NOT EXISTS (SELECT 1 FROM knows WHERE a = 4 AND b = 5 AND since = 2026)")),
]


def norm(v, col, c):
    if col in c.get("js", ()) and isinstance(v, str):
        v = json.loads(v)
    if col in c.get("bools", ()) and v is not None:
        v = bool(v)
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return str(v)
        return ("f", round(v, 9))
    if isinstance(v, bool):
        return ("b", v)
    if isinstance(v, int):
        return v
    if isinstance(v, list):
        return tuple(norm(x, -1, c) for x in v)
    if v is None or isinstance(v, str):
        return v
    return int(v) if v == int(v) else float(v)


def key_rows(rows, c):
    r = [tuple(norm(v, i, c) for i, v in enumerate(row)) for row in rows]
    return r if c.get("ordered") else Counter(r)


def show(rows):
    return json.dumps(rows, ensure_ascii=False, default=str)[:200]


class Sql:
    def __init__(self, engine):
        self.engine = engine
        if engine == "sqlite":
            import apsw

            self.c = apsw.Connection(":memory:")
            self.run("PRAGMA foreign_keys=ON")
        elif engine == "duckdb":
            import duckdb

            self.c = duckdb.connect(":memory:")
        else:
            import psycopg

            self.c = psycopg.connect(PG, autocommit=True)
            self.run("DROP SCHEMA IF EXISTS public CASCADE")
            self.run("CREATE SCHEMA public")
        for s in ddl(engine):
            self.run(s)
        for s in inserts():
            self.run(s)

    def run(self, sql, params=None):
        if self.engine == "sqlite":
            cur = self.c.cursor()
            cur.execute(sql, {k: json.dumps(v) for k, v in params.items()} if params else None)
            return [list(r) for r in cur]
        if self.engine == "duckdb":
            r = self.c.execute(sql, params) if params else self.c.execute(sql)
            return [list(x) for x in r.fetchall()]
        cur = self.c.execute(sql, params or None)
        return [list(r) for r in cur.fetchall()] if cur.description else []

    def dump(self):
        out = []
        for i, n in self.run("SELECT id, name FROM city"):
            out.append(("City", i, n))
        for i, n, a, c in self.run("SELECT id, name, age, city_id FROM person"):
            out.append(("Person", i, n, a))
            if c is not None:
                out.append(("LIVES_IN", i, c))
        for r in self.run("SELECT id, a, b, since FROM knows"):
            out.append(("KNOWS", *r))
        return Counter(tuple(x) for x in out)


class Graph:
    def __init__(self, url):
        from neo4j import GraphDatabase

        self.d = GraphDatabase.driver(url, auth=None, notifications_min_severity="OFF") if "55687" in url else GraphDatabase.driver(url, auth=("", ""))

    def run(self, q, params=None):
        with self.d.session() as s:
            return [list(r.values()) for r in s.run(q, params or {})]

    def reset(self):
        self.run("MATCH (n) DETACH DELETE n")
        for q in cypher_setup():
            self.run(q)

    def dump(self):
        out = [("City", *r) for r in self.run("MATCH (c:City) RETURN c.id, c.name")]
        out += [("Person", *r) for r in self.run("MATCH (p:Person) RETURN p.id, p.name, p.age")]
        out += [("LIVES_IN", *r) for r in self.run("MATCH (p)-[:LIVES_IN]->(c) RETURN p.id, c.id")]
        out += [("KNOWS", *r) for r in self.run("MATCH (a)-[r:KNOWS]->(b) RETURN r.id, a.id, b.id, r.since")]
        return Counter(tuple(x) for x in out)


def attempt(fn):
    try:
        return fn(), None
    except Exception as e:  # noqa: BLE001
        return None, f"{type(e).__name__}: {str(e).splitlines()[0][:160]}"


def main():
    refs = {}
    for name, url in REFS.items():
        g = Graph(url)
        _, err = attempt(g.reset)
        if err:
            print("reference unavailable:", name, err)
            continue
        refs[name] = g
    report = {"reads": [], "writes": []}
    sql = {e: Sql(e) for e in ENGINES}
    for c in READS:
        row = {"id": c["id"], "rule": c["rule"], "cypher": c["cypher"], "ref": {}, "engine": {}}
        want, werr = attempt(lambda: refs["neo4j"].run(c["cypher"], c["params"]))
        row["ref"]["neo4j"] = show(want) if werr is None else werr
        wk = key_rows(want, c) if werr is None else None
        if "memgraph" in refs:
            m, merr = attempt(lambda: refs["memgraph"].run(c["cypher"], c["params"]))
            same = (merr is None and werr is None and key_rows(m, c) == wk) or (merr is not None and werr is not None)
            row["ref"]["memgraph_agrees"] = same
            if not same:
                row["ref"]["memgraph"] = show(m) if merr is None else merr
        for e in ENGINES:
            res = {}
            for kind in ("sql", "naive"):
                if not c[kind]:
                    continue
                q = c[kind][e]
                got, err = attempt(lambda: sql[e].run(q, c["params"]))
                if err and e == "postgres":
                    sql[e] = Sql(e)
                if werr is not None:
                    res[kind] = "both error" if err else f"reference errors, SQL returns {show(got)}"
                else:
                    res[kind] = "match" if err is None and key_rows(got, c) == wk else (err or f"differs: {show(got)}")
            row["engine"][e] = res
        report["reads"].append(row)
    for w in WRITES:
        row = {"id": w["id"], "rule": w["rule"], "cypher": w["cypher"], "engine": {}}
        g = refs["neo4j"]
        g.reset()
        _, werr = attempt(lambda: g.run(w["cypher"]))
        want = g.dump()
        row["ref"] = {"neo4j": werr or "ok"}
        if "memgraph" in refs:
            m = refs["memgraph"]
            m.reset()
            _, merr = attempt(lambda: m.run(w["cypher"]))
            row["ref"]["memgraph_agrees"] = (m.dump() == want) and ((merr is None) == (werr is None))
            if merr:
                row["ref"]["memgraph"] = merr
        for e in ENGINES:
            row["engine"][e] = {}
            for kind in ("sql", "naive"):
                if not w.get(kind):
                    continue
                db = Sql(e)
                err = None
                db.run("BEGIN")
                for stmt in w[kind][e]:
                    if isinstance(stmt, tuple):  # a guard: any row means the statement is refused
                        rows, err = attempt(lambda: db.run(stmt[1]))
                        if rows:
                            err = "refused by guard query"
                    else:
                        _, err = attempt(lambda: db.run(stmt))
                    if err:
                        break
                if err:
                    attempt(lambda: db.run("ROLLBACK"))
                else:
                    _, err = attempt(lambda: db.run("COMMIT"))
                got = db.dump()
                if werr is not None:
                    res = ("both error, graph unchanged" if err and got == want else f"reference errors; SQL error={err} same_graph={got == want}")
                else:
                    res = "match" if err is None and got == want else (err or f"differs: missing {list((want - got).elements())[:3]} extra {list((got - want).elements())[:3]}")
                row["engine"][e][kind] = res
        report["writes"].append(row)
    json.dump(report, open(sys.argv[1], "w"), indent=1, ensure_ascii=False)
    for part in ("reads", "writes"):
        for row in report[part]:
            line = " ".join(f"{e}:{'ok' if v.get('sql') in ('match', 'both error', 'both error, graph unchanged') else 'NO'}" + (f"/naive {'same' if v.get('naive') in ('match', 'both error, graph unchanged') else 'DIFF'}" if "naive" in v else "") for e, v in row["engine"].items())
            print(row["id"], line, "" if row["ref"].get("memgraph_agrees", True) else "[memgraph differs]")
            for e, v in row["engine"].items():
                if v.get("sql") not in ("match", "both error", "both error, graph unchanged"):
                    print("    ", e, v.get("sql", "")[:230])
    for part in ("reads", "writes"):
        for row in report[part]:
            if not row["ref"].get("memgraph_agrees", True):
                print(row["id"], "neo4j", row["ref"]["neo4j"], "memgraph", row["ref"].get("memgraph"))
    for part in ("reads", "writes"):
        n = len(report[part])
        for e in ENGINES:
            ok = sum(r["engine"][e].get("sql") in ("match", "both error", "both error, graph unchanged") for r in report[part])
            nv = [r for r in report[part] if "naive" in r["engine"][e]]
            bad = sum(r["engine"][e]["naive"] not in ("match", "both error", "both error, graph unchanged") for r in nv)
            print(part, e, f"proposed {ok}/{n}; naive differs {bad}/{len(nv)}")


if __name__ == "__main__":
    main()
