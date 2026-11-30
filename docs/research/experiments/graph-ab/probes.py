"""Agent-use and transaction probes of the Python arms. Writes /out/probes-<arm>.json.

    probes.py neo4j|sql|graphqlite|ladybug

Each probe records what happened word for word. Nothing here is judged: the levels of the error
messages are set by hand in the note, from these texts.
"""

import json
import os
import subprocess
import sys
import time

import apsw

import tables
from harness import create_statement, message, save

ARM = sys.argv[1]
TOY = json.load(open("/out/inputs.json"))["graphs"]["toy"]
BIG = {"nodes": [{"id": f"b{i}", "labels": ["P"], "props": {"i": i}} for i in range(200)], "rels": []}

MISTAKES = [
    ("syntax", "MATCH (p:Person) RETRUN p.name"),
    ("unknown label", "MATCH (x:Persn) RETURN x.name"),
    ("unknown relationship type", "MATCH (:Person {id: 1})-[:KNOW]->(q) RETURN q.id"),
    ("unknown property", "MATCH (p:Person) WHERE p.agee > 1 RETURN p.id"),
    ("unknown function", "MATCH (p:Person) RETURN lenght(p.name)"),
    ("wrong argument type", "RETURN size(5)"),
    ("missing parameter", "MATCH (p:Person {id: $id}) RETURN p.name"),
    ("later Cypher construct", "MATCH (p:Person) RETURN COUNT { (p)-[:KNOWS]->() }"),
]
SQL_MISTAKES = [
    ("syntax", "SELEC name FROM person"), ("unknown label", "SELECT name FROM persn"),
    ("unknown relationship type", "SELECT b FROM know WHERE a = 1"),
    ("unknown property", "SELECT id FROM person WHERE agee > 1"), ("unknown function", "SELECT lenght(name) FROM person"),
    ("wrong argument type", "SELECT length(5)"), ("missing parameter", "SELECT id FROM person WHERE id = $id"),
    ("later Cypher construct", "SELECT COUNT { (p)-[:KNOWS]->() }"),
]
PARAM_VALUES = [("int", 1), ("float", 1.5), ("bool", True), ("string", "s"), ("null", None), ("list", [1, 2]),
                ("map", {"a": 1})]
SCHEMA = {
    "neo4j": ["CALL db.labels()", "CALL db.relationshipTypes()", "CALL db.propertyKeys()",
              "CALL db.schema.nodeTypeProperties()"],
    "ladybug": ["CALL show_tables() RETURN *", "CALL table_info('Person') RETURN *"],
    "graphqlite": ["CALL db.labels()", "CALL db.relationshipTypes()", "CALL db.propertyKeys()",
                   "MATCH (n) RETURN DISTINCT labels(n)"],
    "sql": ["SELECT name, sql FROM sqlite_schema", "PRAGMA table_info(person)"],
}
CROSS3 = "MATCH (a:P), (b:P), (c:P) RETURN count(*)"
ROWS = "MATCH (a:P), (b:P) RETURN a.i, b.i"
SQL_CROSS3 = "SELECT count(*) FROM p a, p b, p c"
SQL_ROWS = "SELECT a.i, b.i FROM p a, p b"


def attempt(fn):
    start = time.perf_counter()
    try:
        result = fn()
        return {"ok": True, "result": result, "ms": round((time.perf_counter() - start) * 1000)}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": message(e), "ms": round((time.perf_counter() - start) * 1000)}


def short(rows, n=3):
    rows = list(rows)
    return {"rows": len(rows), "first": [list(r) if isinstance(r, (list, tuple)) else r for r in rows[:n]]}


# --- one adapter per arm: open(graph), run(statement, params), close() ----------------------------


class Neo4jP:
    def __init__(self):
        from neo4j import GraphDatabase

        self.driver = GraphDatabase.driver(f"bolt://{os.environ['NEO4J_HOST']}:7687", auth=None)
        for _ in range(300):  # the server needs about a minute to open its port
            try:
                self.driver.verify_connectivity()
                break
            except Exception:  # noqa: BLE001
                time.sleep(1)

    def open(self, graph, **kw):
        self.session = self.driver.session(**kw)
        self.session.run("MATCH (n) DETACH DELETE n").consume()
        statement = create_statement(graph)
        if statement:
            self.session.run(statement).consume()

    def run(self, statement, params=None, **kw):
        return [list(r.values()) for r in self.session.run(statement, params or {}, **kw)]

    def close(self):
        self.session.close()


class SqlP:
    def open(self, graph, big=False):
        self.db = apsw.Connection(":memory:")
        if big:
            self.db.execute("CREATE TABLE p(i INTEGER PRIMARY KEY)")
            self.db.executemany("INSERT INTO p VALUES (?)", [(i,) for i in range(200)])
        else:
            tables.create(self.db, "toy", graph)

    def run(self, statement, params=None):
        return [list(r) for r in self.db.execute(statement, params or {})]

    def close(self):
        self.db.close()


class GraphqliteP:
    def open(self, graph, path=":memory:", flags=None):
        import graphqlite

        self.db = apsw.Connection(path) if flags is None else apsw.Connection(path, flags=flags)
        self.db.enable_load_extension(True)
        self.db.load_extension(graphqlite.loadable_path())
        statement = create_statement(graph)
        if statement and flags is None:
            self.run(statement)

    def run(self, statement, params=None):
        sql, args = ("SELECT cypher(?, ?)", (statement, json.dumps(params))) if params else ("SELECT cypher(?)", (statement,))
        raw = self.db.execute(sql, args).fetchall()[0][0]
        data = json.loads(raw)
        return [list(r.values()) for r in data] if isinstance(data, list) else [[data]]

    def close(self):
        self.db.close()


class LadybugP:
    def open(self, graph, **kw):
        import ladybug as lb

        self.db = lb.Database(kw.pop("path", ":memory:"), **kw)
        self.conn = lb.Connection(self.db)
        from arm_ladybug import ddl

        if graph["nodes"]:
            for statement in ddl(graph):
                self.run(statement)
            self.run(create_statement(graph))

    def run(self, statement, params=None):
        result = self.conn.execute(statement, params) if params else self.conn.execute(statement)
        rows = []
        while result.has_next():
            rows.append(result.get_next())
        return rows

    def close(self):
        self.conn.close()
        self.db.close()


def make():
    return {"neo4j": Neo4jP, "sql": SqlP, "graphqlite": GraphqliteP, "ladybug": LadybugP}[ARM]()


def probes():
    out = {"arm": ARM}
    sql = ARM == "sql"
    p = make()
    p.open(TOY)
    out["mistakes"] = {name: attempt(lambda s=s: short(p.run(s))) for name, s in (SQL_MISTAKES if sql else MISTAKES)}
    out["schema"] = {s: attempt(lambda s=s: short(p.run(s), 6)) for s in SCHEMA[ARM]}
    if not sql:
        out["parameter_types"] = {n: attempt(lambda v=v: short(p.run("RETURN $x AS x", {"x": v}))) for n, v in PARAM_VALUES}
    p.close()
    return out


def limits(out):
    """Time limit, row limit, silent cap."""
    p = make()
    p.open(BIG, big=True) if sql_arm() else p.open(BIG)
    cross, rows = (SQL_CROSS3, SQL_ROWS) if sql_arm() else (CROSS3, ROWS)
    out["limits"] = {"rows_40000": attempt(lambda: {"rows": len(p.run(rows))})}
    if ARM == "neo4j":
        out["limits"]["timeout_1s"] = attempt(lambda: short(p.run("MATCH (a:P), (b:P), (c:P), (d:P) RETURN count(*)", timeout=1.0)))
    elif ARM == "ladybug":
        p.conn.set_query_timeout(1000)
        out["limits"]["timeout_1s"] = attempt(lambda: short(p.run("MATCH (a:P), (b:P), (c:P), (d:P) RETURN count(*)")))
    elif ARM == "graphqlite":
        out["limits"]["no_limit_cross3"] = attempt(lambda: short(p.run(cross)))
    else:
        out["limits"]["no_limit_cross3"] = attempt(lambda: short(p.run(cross)))
    p.close()


def sql_arm():
    return ARM == "sql"


def read_only(out):
    result = {}
    if ARM == "neo4j":
        p = Neo4jP()
        p.open(TOY)  # load in a write session, then probe in a read session
        p.session.close()
        p.session = p.driver.session(default_access_mode="READ")
        result["write"] = attempt(lambda: short(p.run("CREATE (:X)")))
        result["read"] = attempt(lambda: short(p.run("MATCH (p:Person) RETURN count(p)")))
        p.close()
    elif ARM == "sql":
        db = apsw.Connection(":memory:")
        db.execute("CREATE TABLE t(x)")
        db.execute("PRAGMA query_only = 1")
        result["write"] = attempt(lambda: list(db.execute("INSERT INTO t VALUES (1)")))
    elif ARM == "graphqlite":
        path = f"/tmp/ro-{os.getpid()}.db"
        w = GraphqliteP()
        w.open(TOY, path=path)
        w.close()
        r = GraphqliteP()
        r.open(TOY, path=path, flags=apsw.SQLITE_OPEN_READONLY)
        result["write_readonly_file"] = attempt(lambda: short(r.run("CREATE (:X)")))
        result["read_readonly_file"] = attempt(lambda: short(r.run("MATCH (p:Person) RETURN count(p)")))
        r.close()
        q = GraphqliteP()
        q.open(TOY, path=path)
        q.db.execute("PRAGMA query_only = 1")
        result["write_query_only"] = attempt(lambda: short(q.run("CREATE (:X)")))
        result["read_query_only"] = attempt(lambda: short(q.run("MATCH (p:Person) RETURN count(p)")))
        q.close()
    elif ARM == "ladybug":
        path = f"/tmp/ro-{os.getpid()}.lbdb"
        w = LadybugP()
        w.open(TOY, path=path)
        w.close()
        r = LadybugP()
        r.open({"nodes": [], "rels": []}, path=path, read_only=True)
        result["write"] = attempt(lambda: short(r.run("CREATE (:Person {id: 99, name: 'x'})")))
        result["read"] = attempt(lambda: short(r.run("MATCH (p:Person) RETURN count(p)")))
        r.close()
    out["read_only"] = result


SECOND = """
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], timeout=0.2, isolation_level=None)
try:
    c.execute('BEGIN IMMEDIATE'); c.execute('INSERT INTO notes VALUES (99, "second process")'); c.execute('COMMIT'); print('second process wrote')
except Exception as e:
    print('second process refused:', e)
"""


def second_process(path):
    return subprocess.run([sys.executable, "-c", SECOND, path], capture_output=True, text=True, timeout=30).stdout.strip()


def transactions(out):
    """The application's connection holds a write transaction; the tool joins it, or does not."""
    result = {}
    path = f"/tmp/app-{os.getpid()}.db"
    for mode in ("delete", "wal"):
        for f in (path, path + "-wal", path + "-shm", path + "-journal"):
            if os.path.exists(f):
                os.remove(f)
        app = tables.connect(path)
        app.execute(f"PRAGMA journal_mode = {mode}")
        tables.create(app, "toy", TOY)
        app.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, txt TEXT)")
        steps = {}
        if ARM == "graphqlite":
            import graphqlite

            app.enable_load_extension(True)
            app.load_extension(graphqlite.loadable_path())
            app.execute("BEGIN")
            app.execute("INSERT INTO notes VALUES (1, 'app row')")
            steps["cypher_create_in_app_transaction"] = attempt(lambda: list(app.execute("SELECT cypher('CREATE (:X {n: 1})')")))
            steps["still_in_transaction"] = app.in_transaction
            steps["cypher_sees_own_write"] = attempt(lambda: list(app.execute("SELECT cypher('MATCH (x:X) RETURN count(x) AS c')")))
            steps["second_process_during"] = second_process(path)
            app.execute("ROLLBACK")
            steps["after_rollback_notes"] = list(app.execute("SELECT count(*) FROM notes"))
            steps["after_rollback_graph"] = attempt(lambda: list(app.execute("SELECT cypher('MATCH (x:X) RETURN count(x) AS c')")))
            app.execute("BEGIN")
            steps["failing_statement_in_transaction"] = attempt(lambda: list(app.execute("SELECT cypher('CREATE (:Y {n: 1}) RETURN 1/0')")))
            steps["transaction_alive_after_error"] = app.in_transaction
            app.execute("ROLLBACK")
            steps["y_after_failed_rollback"] = attempt(lambda: list(app.execute("SELECT cypher('MATCH (y:Y) RETURN count(y) AS c')")))
        elif ARM == "ladybug":
            import ladybug as lb

            app.execute("BEGIN IMMEDIATE")
            app.execute("INSERT INTO notes VALUES (1, 'app row')")
            app.execute("INSERT INTO person(id, name, age, city_id) VALUES (50, 'uncommitted', 1, NULL)")
            steps["second_process_before_ladybug"] = second_process(path)
            db = lb.Database(":memory:")
            conn = lb.Connection(db)
            conn.execute("LOAD EXTENSION sqlite")
            steps["attach_while_app_writes"] = attempt(lambda: conn.execute(f"ATTACH '{path}' AS u (dbtype sqlite)").get_next())
            res = attempt(lambda: [conn.execute("MATCH (p:Person) WHERE p.id = 50 RETURN p.name").has_next()])
            steps["sees_uncommitted_person"] = res
            steps["sees_committed_persons"] = attempt(lambda: [conn.execute("MATCH (p:Person) RETURN count(p)").get_next()])
            steps["second_process_with_ladybug_open"] = second_process(path)
            conn.execute("DETACH u")
            steps["second_process_after_detach"] = second_process(path)
            conn.close()
            db.close()
            steps["second_process_after_close"] = second_process(path)
            steps["app_still_in_transaction"] = app.in_transaction
            steps["app_commit"] = attempt(lambda: app.execute("COMMIT"))
        result[mode] = steps
        app.close()
    out["transactions"] = result


def main():
    out = probes()
    limits(out)
    read_only(out)
    if ARM in ("graphqlite", "ladybug"):
        transactions(out)
    save(f"/out/probes-{ARM}.json", out)
    print(ARM, "probes written")


if __name__ == "__main__":
    main()
