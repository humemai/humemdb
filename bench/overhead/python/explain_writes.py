"""The SQL steps that a Cypher DELETE and SET compile to (humemdb#96 audit): `python -I explain_writes.py`."""

import humemdb

c = humemdb.connect(":memory:")
c.execute("create table m(id integer primary key, a integer, b real, s text)")
c.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)")
for q in ("MATCH (m:M {id: $id}) DELETE m", "MATCH (m:M {id: $id}) SET m.a = $a"):
    e = c.explain(q, {"id": 1, "a": 1})
    print(q, len(e["steps"]), "steps")
    for s in e["steps"]:
        print("  ", s["kind"], (s["sql"] or "")[:700].replace("\n", " "))
