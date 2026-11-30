"""LadybugDB 0.23.1, three ways.

typed   its own storage with node and relationship tables declared from the graph (one label per
        node, one type per property). Names that the graph does not have yet are refused.
any     its own storage as an open graph (`CREATE GRAPH g ANY`): no schema.
sqlite  the application's SQLite tables attached with its sqlite extension, read in place. Reads only.
"""

import copy
import json
import os
import re

import ladybug as lb

import tables
from harness import create_statement, run_arm

TIMEOUT_MS = 30000
REF = json.load(open("/out/neo4j.json")) if os.path.exists("/out/neo4j.json") else {}


def q(name):
    return "`" + name + "`"


def kind(value):
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, float):
        return "DOUBLE"
    if isinstance(value, list):
        return "INT64[]" if value and all(isinstance(v, int) and not isinstance(v, bool) for v in value) else "STRING[]"
    return "STRING"


def ddl(graph):
    columns, pairs = {}, {}
    labels = {n["id"]: n["labels"][0] for n in graph["nodes"]}
    for n in graph["nodes"]:
        cols = columns.setdefault(n["labels"][0], {})
        for k, v in n["props"].items():
            if v is not None:
                cols.setdefault(k, kind(v))
    rel_cols = {}
    for r in graph["rels"]:
        pairs.setdefault(r["type"], set()).add((labels[r["src"]], labels[r["dst"]]))
        for k, v in r["props"].items():
            if v is not None:
                rel_cols.setdefault(r["type"], {}).setdefault(k, kind(v))
    out = [f"CREATE NODE TABLE {q(label)}(_pk SERIAL PRIMARY KEY"
           + "".join(f", {q(k)} {t}" for k, t in cols.items()) + ")" for label, cols in columns.items()]
    for type_, ends in pairs.items():
        out.append(f"CREATE REL TABLE {q(type_)}(" + ", ".join(f"FROM {q(a)} TO {q(b)}" for a, b in sorted(ends))
                   + "".join(f", {q(k)} {t}" for k, t in rel_cols.get(type_, {}).items()) + ")")
    return out


def rows_of(result):
    rows = []
    while result.has_next():
        rows.append(result.get_next())
    return rows


def plain(value):
    if isinstance(value, dict) and "_ID" in value and "_LABEL" in value:
        return value
    return value


class Ladybug:
    mode = "typed"

    def __init__(self, case):
        self.db = lb.Database(":memory:")
        self.conn = lb.Connection(self.db)
        self.conn.set_query_timeout(TIMEOUT_MS)
        self.case = case
        self.file = None

    def go(self, statement, params=None):
        return rows_of(self.conn.execute(statement, params) if params else self.conn.execute(statement))

    def load(self, graph, case):
        for statement in ddl(case.get("schema_graph") or graph):
            self.go(statement)
        statement = create_statement(graph)
        if statement:
            self.go(statement)

    def dump(self):
        nodes, rels = [], []
        try:
            for (n,) in self.go("MATCH (n) RETURN n"):
                key = f"{n['_ID']['table']}:{n['_ID']['offset']}"
                nodes.append({"id": key, "labels": [n["_LABEL"]], "props": {
                    k: v for k, v in n.items() if not k.startswith("_")}})
            for (r,) in self.go("MATCH (a)-[r]->(b) RETURN r"):
                rels.append({"type": r["_LABEL"], "src": f"{r['_SRC']['table']}:{r['_SRC']['offset']}",
                             "dst": f"{r['_DST']['table']}:{r['_DST']['offset']}",
                             "props": {k: v for k, v in r.items() if not k.startswith("_")}})
        except RuntimeError as e:
            if "no node table" not in str(e).lower() and "does not exist" not in str(e).lower():
                raise
        return {"nodes": nodes, "rels": rels}

    def run(self, case, index, statement):
        return [list(r) for r in self.go(statement, case["params"])]

    def close(self):
        self.conn.close()
        self.db.close()


class Any(Ladybug):
    mode = "any"

    def load(self, graph, case):
        self.go("CREATE GRAPH g ANY")
        self.go("USE GRAPH g")
        statement = create_statement(graph)
        if statement:
            self.go(statement)

    def dump(self):
        nodes, rels = [], []
        for (n,) in self.go("MATCH (n) RETURN n"):
            labels = n["_LABEL"] if isinstance(n["_LABEL"], list) else [n["_LABEL"]]
            nodes.append({"id": f"{n['_ID']['table']}:{n['_ID']['offset']}", "labels": [x for x in labels if x != "_nodes"],
                          "props": self.back(json.loads(n["data"]))})
        for (r,) in self.go("MATCH (a)-[r]->(b) RETURN r"):
            rels.append({"type": r["_LABEL"], "src": f"{r['_SRC']['table']}:{r['_SRC']['offset']}",
                         "dst": f"{r['_DST']['table']}:{r['_DST']['offset']}", "props": self.back(json.loads(r["data"]))})
        return {"nodes": nodes, "rels": rels}

    def back(self, props):
        if self.case.get("renamed_id") and "uid" in props:
            props = {("id" if k == "uid" else k): v for k, v in props.items()}
        return props


COPIES = {
    "toy": [("knows_lb", "SELECT a, b, id, since FROM knows"),
            ("lives_in_lb", "SELECT id AS a, city_id AS b FROM person WHERE city_id IS NOT NULL")],
    "memory0": [("in_session_lb", "SELECT id AS a, session_id AS b FROM message"),
                ("author_lb", "SELECT id AS a, author_id AS b FROM message WHERE author_id IS NOT NULL"),
                ("about_lb", "SELECT id AS a, subject_id AS b FROM fact"),
                ("source_lb", "SELECT id AS a, source_id AS b FROM fact WHERE source_id IS NOT NULL"),
                ("superseded_lb", "SELECT id AS a, superseded_by AS b FROM fact WHERE superseded_by IS NOT NULL")],
}
DECLARED = {
    "toy": [("KNOWS", "person", "person", "id INT64, since INT64", "knows")],
    "chain": [("NEXT", "step", "step", "", "next")],
    "memory0": [("USED", "message", "tool", "ok INT64", "message_tool")],
}
COPIED = {
    "toy": [("KNOWS", "person", "person", "id INT64, since INT64", "knows_lb"),
            ("LIVES_IN", "person", "city", "", "lives_in_lb")],
    "chain": DECLARED["chain"],
    "memory0": DECLARED["memory0"] + [
        ("IN_SESSION", "message", "session", "", "in_session_lb"), ("AUTHOR", "message", "person", "", "author_lb"),
        ("ABOUT", "fact", "person", "", "about_lb"), ("SOURCE", "fact", "message", "", "source_lb"),
        ("SUPERSEDED_BY", "fact", "fact", "", "superseded_lb")],
}


class Attached(Ladybug):
    mode = "sqlite"
    copies = False

    rename = False
    notes = None

    def load(self, graph, case):
        self.notes = []
        self.path = f"/tmp/u-{os.getpid()}-{abs(hash(case['id']))}.db"
        if os.path.exists(self.path):
            os.remove(self.path)
        self.sql = tables.connect(self.path)
        tables.create(self.sql, case["start"], graph)
        self.held = tables.dump(self.sql, case["start"])
        renamed = {"knows": "knows_t", "next": "next_t"} if self.rename else {}
        for old, new in renamed.items():
            if case["start"] in ("toy", "chain") and any(
                    r[0] == old for r in self.sql.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")):
                self.sql.execute(f'ALTER TABLE "{old}" RENAME TO {new}')
        if self.copies:
            for name, select in COPIES.get(case["start"], []):
                self.sql.execute(f"CREATE TABLE {name} AS {select.replace('FROM knows', 'FROM knows_t')}")
        self.go("LOAD EXTENSION sqlite")
        self.go(f"ATTACH '{self.path}' AS u (dbtype sqlite)")
        for type_, src, dst, props, table in (COPIED if self.copies else DECLARED).get(case["start"], []):
            table = renamed.get(table, table) if self.copies or self.rename else table
            try:
                self.go(f"CREATE REL TABLE {type_}(FROM u.{src} TO u.{dst}{', ' + props if props else ''}) "
                        f"WITH (storage = 'u.{table}')")
            except RuntimeError as e:
                self.notes.append(f"declaring {type_} over {table}: {e}")

    def dump(self):
        return self.held

    def close(self):
        super().close()
        self.sql.close()
        os.remove(self.path)


class Renamed(Attached):
    """The application's junction tables have other names than the relationship types."""

    rename = True


class Copied(Renamed):
    """Renamed, and the end columns copied to tables whose first two columns are the ends."""

    copies = True


ADAPTED_STATEMENTS = {
    # `SET p += map` is a parse error; the same effect with one SET item per key
    "s11": ["MATCH (p:Person {name: 'Ada'}) SET p.city = 'Delft', p.pronouns = 'she', p.last_seen = null"],
}


def rewrite(statement):
    statement = re.sub(r"\blabels\((\w+)\)", r"[label(\1)]", statement)
    return re.sub(r"\btype\((\w+)\)", r"label(\1)", statement)


def rename_id(value):
    """Property `id` of an open graph reads back as null, so the data and the statements say `uid`."""
    return re.sub(r"\.id\b", ".uid", re.sub(r"\bid\s*:", "uid:", value))


def any_variant(case):
    graph = copy.deepcopy(case["start_graph"])
    for n in graph["nodes"]:
        if "id" in n["props"]:
            n["props"]["uid"] = n["props"].pop("id")
    for r in graph["rels"]:
        if "id" in r["props"]:
            r["props"]["uid"] = r["props"].pop("id")
    return {"note": "the property id renamed to uid in the data and in the statements (an open graph loses a property called id)",
            "graph": graph, "statements": [rename_id(s) for s in case["statements"]],
            "case": {"renamed_id": True}}


def union(a, b):
    """Every node and relationship of both graphs, for the DDL only. The ids of b get a prefix: they come from
    another load, and Neo4j reuses ids, so an id of b can name another node of a (in one run s02 lost its new
    label `Allergen` that way, and its rewrite was refused)."""
    graph = copy.deepcopy(a)
    graph["nodes"] += [dict(n, id="after:" + n["id"]) for n in copy.deepcopy(b["nodes"])]
    graph["rels"] += [dict(r, src="after:" + r["src"], dst="after:" + r["dst"]) for r in copy.deepcopy(b["rels"])]
    return graph


def typed_variant(case):
    after = REF.get("cases", {}).get(case["id"], {}).get("after")
    start = case["start_graph"]
    out = {"note": "dialect rewrites (labels(x) as [label(x)], type(r) as label(r)) and a schema that already holds every name of the result"}
    if after is not None and case["group"] != "own":
        out["case"] = {"schema_graph": union(start, after)}
    out["statements"] = ADAPTED_STATEMENTS.get(case["id"]) or [rewrite(s) for s in case["statements"]]
    if out["statements"] == case["statements"] and "case" not in out:
        return None
    return out


def attached_variant(case):
    return {"note": "relationship tables over copies shaped as (from, to, ...), because a view is refused and the first two columns are the ends",
            "case": {"copies": True}}


def reads(case):
    return not re.search(r"\b(CREATE|MERGE|SET|DELETE|REMOVE)\b", " ".join(case["statements"]))


def main():
    meta = {"ladybug": lb.__version__, "extension_dir": os.environ.get("HOME")}
    run_arm("ladybug-typed", Ladybug, dict(meta, reduced=True), typed_variant)
    run_arm("ladybug-any", Any, meta, any_variant)
    import harness

    original = harness.inputs

    def only_reads():
        data = original()
        data["cases"] = [c for c in data["cases"] if c["group"] != "memory" and reads(c)]
        return data

    harness.inputs = only_reads
    run_arm("ladybug-sqlite", Attached, meta, None)
    run_arm("ladybug-sqlite-renamed", Renamed, meta, None)
    run_arm("ladybug-sqlite-copies", Copied, meta, None)


if __name__ == "__main__":
    main()
