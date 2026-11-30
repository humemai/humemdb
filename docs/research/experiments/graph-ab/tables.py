"""The application's own SQLite tables for the small graphs, and the agent memory's starting tables.

Shared by the SQL baseline, by LadybugDB over an attached file, and by cypher-to-sql over views.
"""

import sys

import apsw

sys.path.insert(0, "/exp/graph-storage")

SCHEMA = {
    "toy": [
        "CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER, city_id INTEGER REFERENCES city(id))",
        "CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id), since INTEGER)",
        "CREATE INDEX knows_a ON knows(a)", "CREATE INDEX knows_b ON knows(b)",
    ],
    "chain": [
        "CREATE TABLE step(i INTEGER PRIMARY KEY)",
        'CREATE TABLE "next"(a INTEGER NOT NULL REFERENCES step(i), b INTEGER NOT NULL REFERENCES step(i))',
        'CREATE INDEX next_a ON "next"(a)',
    ],
    "empty": [],
}


def create(db, start, graph):
    """Tables and rows of one small graph (start is toy, chain, empty or memory0)."""
    if start == "memory0":
        from common import DB
        from design_a import A

        wrapper = DB.__new__(DB)
        wrapper.con, wrapper.log, wrapper._steps, wrapper.memory = db, None, 0, 0
        design = A(wrapper)
        design.setup()
        design.seed()
        return
    for sql in SCHEMA[start]:
        db.execute(sql)
    nodes = {n["id"]: n for n in graph["nodes"]}
    if start == "toy":
        for kind, table in (("City", "city"), ("Person", "person")):
            for n in graph["nodes"]:
                if n["labels"] == [kind]:
                    cols = list(n["props"])
                    db.execute(f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})",
                               [n["props"][c] for c in cols])
        for r in graph["rels"]:
            a, b = nodes[r["src"]]["props"]["id"], nodes[r["dst"]]["props"]["id"]
            if r["type"] == "KNOWS":
                db.execute("INSERT INTO knows(id, a, b, since) VALUES (?,?,?,?)",
                           [r["props"]["id"], a, b, r["props"].get("since")])
            else:
                db.execute("UPDATE person SET city_id = ? WHERE id = ?", [b, a])
    elif start == "chain":
        for n in graph["nodes"]:
            db.execute("INSERT INTO step(i) VALUES (?)", [n["props"]["i"]])
        for r in graph["rels"]:
            db.execute('INSERT INTO "next"(a, b) VALUES (?,?)', [nodes[r["src"]]["props"]["i"], nodes[r["dst"]]["props"]["i"]])


def dump(db, start):
    """The graph that the small tables hold."""
    if start == "memory0":
        from common import DB
        from design_a import BASE_MAPPING, mapped_graph

        wrapper = DB.__new__(DB)
        wrapper.con, wrapper.log, wrapper._steps, wrapper.memory = db, None, 0, 0
        found, edges, _ = mapped_graph(wrapper, BASE_MAPPING)
        return {"nodes": [{"id": repr(k), "labels": sorted(v[0]), "props": v[1]} for k, v in found.items()],
                "rels": [{"type": t, "src": repr(s), "dst": repr(d), "props": p} for t, s, d, p in edges]}
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")}
    nodes, rels = [], []
    for label, table, key in (("City", "city", "id"), ("Person", "person", "id"), ("Step", "step", "i"),
                              ("Allergen", "allergen", "name")):
        if table not in tables:
            continue
        cursor = db.execute(f"SELECT * FROM {table}")
        names = [r[1] for r in db.execute(f"PRAGMA table_info({table})")]
        for row in cursor:
            values = dict(zip(names, row))
            city = values.pop("city_id", None)
            nodes.append({"id": f"{label}:{values[key]}", "labels": [label], "props": values})
            if city is not None:
                rels.append({"type": "LIVES_IN", "src": f"Person:{values['id']}", "dst": f"City:{city}", "props": {}})
    if "knows" in tables:
        for i, a, b, since in db.execute("SELECT id, a, b, since FROM knows"):
            rels.append({"type": "KNOWS", "src": f"Person:{a}", "dst": f"Person:{b}", "props": {"id": i, "since": since}})
    if "next" in tables:
        for a, b in db.execute('SELECT a, b FROM "next"'):
            rels.append({"type": "NEXT", "src": f"Step:{a}", "dst": f"Step:{b}", "props": {}})
    return {"nodes": nodes, "rels": rels}


def _node(offset, label, table, key, cols, bools=()):
    pairs = ", ".join(
        f"'{c}', " + (f"json(CASE {c} WHEN 1 THEN 'true' WHEN 0 THEN 'false' ELSE 'null' END)" if c in bools else c)
        for c in cols)
    return (f"SELECT {offset} + {key} AS id, json_array('{label}') AS labels, "
            f"json_patch('{{}}', json_object({pairs})) AS properties FROM {table}")


def _edge(offset, type_, table, key, src, dst, cols=(), bools=()):
    pairs = ", ".join(
        f"'{c}', " + (f"json(CASE {c} WHEN 1 THEN 'true' WHEN 0 THEN 'false' ELSE 'null' END)" if c in bools else c)
        for c in cols)
    properties = f"json_patch('{{}}', json_object({pairs}))" if cols else "'{}'"
    return (f"SELECT {offset[0]} + {key} AS id, {offset[1]} + {src} AS start_id, {offset[2]} + {dst} AS end_id, "
            f"'{type_}' AS type, {properties} AS properties FROM {table} WHERE {dst} IS NOT NULL")


M = 1_000_000
VIEWS = {
    "toy": (
        [_node(M, "Person", "person", "id", ["id", "name", "age"]), _node(2 * M, "City", "city", "id", ["id", "name"])],
        [_edge((M, M, M), "KNOWS", "knows", "id", "a", "b", ["id", "since"]),
         _edge((2 * M, M, 2 * M), "LIVES_IN", "person", "id", "id", "city_id")],
    ),
    "chain": (
        [_node(M, "Step", "step", "i", ["i"])],
        [_edge((M, M, M), "NEXT", '"next"', "a", "a", "b")],
    ),
    "memory0": (
        [_node(M, "Person", "person", "id", ["id", "name", "city"]),
         _node(2 * M, "Session", "session", "id", ["id", "title", "started_at"]),
         _node(3 * M, "Message", "message", "id", ["id", "seq", "text"]),
         _node(4 * M, "Tool", "tool", "id", ["id", "name", "version"]),
         _node(5 * M, "Fact", "fact", "id", ["id", "predicate", "object"])],
        [_edge((M, 3 * M, 2 * M), "IN_SESSION", "message", "id", "id", "session_id"),
         _edge((2 * M, 3 * M, M), "AUTHOR", "message", "id", "id", "author_id"),
         _edge((3 * M, 5 * M, M), "ABOUT", "fact", "id", "id", "subject_id"),
         _edge((4 * M, 5 * M, 3 * M), "SOURCE", "fact", "id", "id", "source_id"),
         _edge((5 * M, 5 * M, 5 * M), "SUPERSEDED_BY", "fact", "id", "id", "superseded_by"),
         _edge((6 * M, 3 * M, 4 * M), "USED", "message_tool", "rowid", "message_id", "tool_id", ["ok"], ["ok"])],
    ),
}


def view_statements(start):
    nodes, edges = VIEWS[start]
    return [f"CREATE VIEW nodes AS {' UNION ALL '.join(nodes)}", f"CREATE VIEW edges AS {' UNION ALL '.join(edges)}"]


def connect(path):
    db = apsw.Connection(path)
    db.execute("PRAGMA foreign_keys = ON")
    return db
