"""GraphQLite 1.0.0: a SQLite extension. Cypher goes through `SELECT cypher(query, params_json)`.

Autocommit, one statement per call, on an in-memory database that the extension fills with its own
tables. Output is JSON text, parsed here.
"""

import json
from importlib.metadata import version

import apsw
import graphqlite

from harness import create_statement, run_arm

PATH = graphqlite.loadable_path()


def connect():
    db = apsw.Connection(":memory:")
    db.enable_load_extension(True)
    db.load_extension(PATH)
    return db


def parse(raw):
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        raise RuntimeError(f"not JSON: {str(raw)[:200]}")
    if isinstance(data, dict):
        if "error" in data:
            raise RuntimeError(str(data["error"]))
        return []
    return [list(row.values()) for row in data]


class GraphQLite:
    def __init__(self, case):
        self.db = connect()

    def cypher(self, statement, params=None):
        if params:
            row = self.db.execute("SELECT cypher(?, ?)", (statement, json.dumps(params))).fetchall()
        else:
            row = self.db.execute("SELECT cypher(?)", (statement,)).fetchall()
        return parse(row[0][0])

    def load(self, graph, case):
        statement = create_statement(graph)
        if statement:
            self.cypher(statement)

    def dump(self):
        nodes = [{"id": r[0], "labels": r[1], "props": r[2] or {}} for r in self.cypher(
            "MATCH (n) RETURN id(n) AS i, labels(n) AS l, properties(n) AS p")]
        rels = [{"type": r[0], "src": r[1], "dst": r[2], "props": r[3] or {}} for r in self.cypher(
            "MATCH (a)-[r]->(b) RETURN type(r) AS t, id(a) AS a, id(b) AS b, properties(r) AS p")]
        return {"nodes": nodes, "rels": rels}

    def run(self, case, index, statement):
        return self.cypher(statement, case["params"])

    def close(self):
        self.db.close()


def variants(case):
    return None


if __name__ == "__main__":
    probe = apsw.Connection(":memory:")
    run_arm("graphqlite", GraphQLite, {"graphqlite": version("graphqlite"), "sqlite": apsw.sqlitelibversion(),
                                       "extension": PATH}, variants)
