"""What hundreds of invented labels and relationship types do to each design.

The data is fixed (10,000 nodes, 30,000 relationships) and only the number of names changes:
T relationship types and T / 2 labels, each type used between three label pairs. Virtual machine
steps and memory repeat exactly. Times are indicative only (a laptop that does other work).
Writes results/growth.json.

Run:  uv run --no-project --with 'apsw==3.54.1.0' python growth.py <scratch directory>
"""

import json
import random
import statistics
import sys
import time
from pathlib import Path

import apsw

from common import DB, SQLITE_VERSION
from design_a import A
from design_b import B
from design_c import C, C2

RESULTS = Path(__file__).resolve().parent / "results"
NODES, EDGES = 10_000, 30_000
TYPES = [10, 100, 500, 1000]
LIMIT = 500  # SQLITE_MAX_COMPOUND_SELECT, the default


def graph_for(types):
    """The same graph for every design. Node i has label i % labels and key i // labels + 1."""
    rng = random.Random(7)
    labels = types // 2
    pairs = [[(rng.randrange(labels), rng.randrange(labels)) for _ in range(3)] for _ in range(types)]
    pairs[0][0] = (0, 1)

    def pick(label):
        return label + labels * rng.randrange(NODES // labels)

    edges = [(0, 0, 1 + labels * k) for k in range(5)]  # node 0 has five relationships of type 0
    while len(edges) < EDGES:
        t = rng.randrange(types)
        a, b = rng.choice(pairs[t])
        edges.append((t, pick(a), pick(b)))
    return labels, edges


def chunks(terms, size=LIMIT):
    return [terms[i:i + size] for i in range(0, len(terms), size)]


class GrowA:
    name = "A"

    def build(self, db, labels, edges):
        A(db).setup()
        self.labels = labels
        self.triples = sorted({(t, a % labels, b % labels) for t, a, b in edges})
        for k in range(labels):
            db.run(f"CREATE TABLE L{k} (id INTEGER PRIMARY KEY, name TEXT)")
            db.run(f"CREATE INDEX L{k}_name ON L{k}(name)")
        for t, a, b in self.triples:
            table = f"T{t}__L{a}__L{b}"
            db.run(f"""CREATE TABLE {table} (id INTEGER PRIMARY KEY, src_id INTEGER NOT NULL REFERENCES L{a}(id),
                       dst_id INTEGER NOT NULL REFERENCES L{b}(id), weight INTEGER)""")
            db.run(f"CREATE INDEX {table}_src ON {table}(src_id)")
            db.run(f"CREATE INDEX {table}_dst ON {table}(dst_id)")
        for i in range(NODES):
            db.con.execute(f"INSERT INTO L{i % labels} VALUES (?, ?)", [i // labels + 1, f"n{i}"])
        for t, a, b in edges:
            db.con.execute(
                f"INSERT INTO T{t}__L{a % labels}__L{b % labels} (src_id, dst_id, weight) VALUES (?, ?, 1)",
                [a // labels + 1, b // labels + 1])

    first = "SELECT name FROM L0 WHERE id = 1"

    def typed(self, db):
        return [" UNION ALL ".join(
            f"SELECT 'L{b}', e.dst_id FROM T{t}__L{a}__L{b} e WHERE e.src_id = 1"
            for t, a, b in self.triples if t == 0 and a == 0)]

    def hop_terms(self):
        # A knows from the schema which tables can touch the label of the start node.
        out = [f"SELECT 'L{b}', dst_id FROM T{t}__L{a}__L{b} WHERE src_id = 1"
               for t, a, b in self.triples if a == 0]
        back = [f"SELECT 'L{a}', src_id FROM T{t}__L{a}__L{b} WHERE dst_id = 1"
                + (" AND src_id <> dst_id" if a == b else "")  # a self loop counts once
                for t, a, b in self.triples if b == 0]
        return out + back

    def one_statement(self, db):
        return [" UNION ALL ".join(self.hop_terms())]

    def split(self, db):
        return [" UNION ALL ".join(c) for c in chunks(self.hop_terms())]

    def sources(self):
        return [f"SELECT 'T{t}_{a}_{b}:' || id AS rid, {a} AS sl, src_id AS sk, {b} AS dl, dst_id AS dk "
                f"FROM T{t}__L{a}__L{b}" for t, a, b in self.triples]

    def walk(self, union):
        step = "w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0"
        return f"""WITH RECURSIVE e(rid, sl, sk, dl, dk) AS ({union}),
            walk(l, k, d, used) AS (
              SELECT dl, dk, 1, ',' || rid || ',' FROM e WHERE sl = 0 AND sk = 1
              UNION ALL SELECT sl, sk, 1, ',' || rid || ',' FROM e
                WHERE dl = 0 AND dk = 1 AND NOT (sl = dl AND sk = dk)
              UNION ALL SELECT e.dl, e.dk, w.d + 1, w.used || e.rid || ',' FROM walk w
                JOIN e ON e.sl = w.l AND e.sk = w.k WHERE {step}
              UNION ALL SELECT e.sl, e.sk, w.d + 1, w.used || e.rid || ',' FROM walk w
                JOIN e ON e.dl = w.l AND e.dk = w.k AND NOT (e.sl = e.dl AND e.sk = e.dk) WHERE {step})
            SELECT count(*) FROM (SELECT DISTINCT l, k FROM walk)"""

    def per_table(self):
        """The same path with one branch of the recursion for every table and direction."""
        first, step = [], []
        for t, a, b in self.triples:
            table, rid = f"T{t}__L{a}__L{b}", f"'T{t}_{a}_{b}:' || e.id"
            for here, there, near, far in ((a, b, "src_id", "dst_id"), (b, a, "dst_id", "src_id")):
                loop = " AND e.src_id <> e.dst_id" if near == "dst_id" and a == b else ""
                if here == 0:
                    first.append(f"SELECT {there}, e.{far}, 1, ',' || {rid} || ',' FROM {table} e "
                                 f"WHERE e.{near} = 1{loop}")
                step.append(f"SELECT {there}, e.{far}, w.d + 1, w.used || {rid} || ',' FROM walk w "
                            f"JOIN {table} e ON e.{near} = w.k WHERE w.l = {here} AND w.d < 3 "
                            f"AND instr(w.used, ',' || {rid} || ',') = 0{loop}")
        return (f"WITH RECURSIVE walk(l, k, d, used) AS ({' UNION ALL '.join(first + step)}) "
                "SELECT count(*) FROM (SELECT DISTINCT l, k FROM walk)")

    start = (0, 1)

    def expand(self, nodes):
        """Statements that return (relationship, from node, to node) for a set of nodes."""
        labels = {label for label, _ in nodes}
        terms = []
        for t, a, b in self.triples:
            for here, there, near, far in ((a, b, "src_id", "dst_id"), (b, a, "dst_id", "src_id")):
                if here in labels:
                    loop = " AND src_id <> dst_id" if near == "dst_id" and a == b else ""
                    terms.append(
                        f"SELECT 'T{t}_{a}_{b}:' || id, {here}, {near}, {there}, {far} FROM T{t}__L{a}__L{b} "
                        f"WHERE {near} IN (SELECT value ->> 1 FROM json_each(?1) WHERE value ->> 0 = {here}){loop}")
        return [(" UNION ALL ".join(c), [json.dumps(sorted(nodes))]) for c in chunks(terms)]

    def parse(self, row):
        rid, a, x, b, y = row
        return rid, (a, x), (b, y)

    def delete(self, db):
        out = [f"DELETE FROM T{t}__L{a}__L{b} WHERE src_id = 1" for t, a, b in self.triples if a == 0]
        out += [f"DELETE FROM T{t}__L{a}__L{b} WHERE dst_id = 1" for t, a, b in self.triples if b == 0]
        return out + ["DELETE FROM L0 WHERE id = 1"]

    def new_type(self, db):
        db.run("""CREATE TABLE NEW__L0__L1 (id INTEGER PRIMARY KEY, src_id INTEGER NOT NULL REFERENCES L0(id),
                  dst_id INTEGER NOT NULL REFERENCES L1(id), weight INTEGER)""")
        db.run("CREATE INDEX NEW_src ON NEW__L0__L1(src_id)")
        db.run("CREATE INDEX NEW_dst ON NEW__L0__L1(dst_id)")


class GrowB:
    name = "B"
    first = "SELECT props FROM node WHERE id = 1"

    def build(self, db, labels, edges):
        B(db).setup()
        for i in range(NODES):
            db.con.execute("INSERT INTO node VALUES (?, ?)", [i + 1, json.dumps({"name": f"n{i}"})])
            db.con.execute("INSERT INTO node_label VALUES (?, ?)", [f"L{i % labels}", i + 1])
        for t, a, b in edges:
            db.con.execute("INSERT INTO edge (type, src, dst, props) VALUES (?, ?, ?, '{\"weight\": 1}')",
                           [f"T{t}", a + 1, b + 1])

    def typed(self, db):
        return ["SELECT e.dst FROM edge e WHERE e.src = 1 AND e.type = 'T0'"]

    def one_statement(self, db):
        return ["SELECT dst FROM edge WHERE src = 1 UNION ALL SELECT src FROM edge WHERE dst = 1 AND src <> dst"]

    split = one_statement

    def walk(self, union=None):
        step = "w.d < 3 AND instr(w.used, ',' || e.id || ',') = 0"
        return f"""WITH RECURSIVE walk(n, d, used) AS (
              SELECT dst, 1, ',' || id || ',' FROM edge WHERE src = 1
              UNION ALL SELECT src, 1, ',' || id || ',' FROM edge WHERE dst = 1 AND src <> dst
              UNION ALL SELECT e.dst, w.d + 1, w.used || e.id || ',' FROM walk w
                JOIN edge e ON e.src = w.n WHERE {step}
              UNION ALL SELECT e.src, w.d + 1, w.used || e.id || ',' FROM walk w
                JOIN edge e ON e.dst = w.n AND e.src <> e.dst WHERE {step})
            SELECT count(*) FROM (SELECT DISTINCT n FROM walk)"""

    sources = None

    def delete(self, db):
        return ["DELETE FROM node WHERE id = 1"]

    def new_type(self, db):
        pass


class GrowC:
    name = "C"
    design = C
    first = "SELECT name FROM L0 WHERE _id = 1"

    def build(self, db, labels, edges):
        self.d = d = self.design(db)
        d.setup()
        self.types = 1 + max(t for t, _, _ in edges)
        for k in range(labels):
            d.ensure_label(f"L{k}", {"name": ""}, index=["name"])
        for t in range(self.types):
            d.ensure_type(f"T{t}", {"weight": 1})
        for i in range(NODES):
            db.con.execute(f"INSERT INTO L{i % labels} VALUES (?, ?)", [i // labels + 1, f"n{i}"])
        number = {(t, k): n for n, t, k in db.peek("SELECT nid, tbl, key FROM _node")}
        nid = [number[(f"L{i % labels}", i // labels + 1)] for i in range(NODES)]
        self.start = nid[0]
        for eid, (t, a, b) in enumerate(edges, 1):
            self.insert(db, eid, f"T{t}", nid[a], nid[b])

    def insert(self, db, eid, type_, src, dst):
        db.con.execute(f"INSERT INTO {type_} (src, dst, weight) VALUES (?, ?, 1)", [src, dst])

    def typed(self, db):
        return [f"SELECT dst FROM T0 WHERE src = {self.start}"]

    def one_statement(self, db):
        # As compiled for statement s13: the union of all types, joined once in each direction.
        union = " UNION ALL ".join(self.sources())
        return [f"""WITH e(rid, s, d) AS ({union})
                    SELECT d FROM e WHERE s = {self.start} UNION ALL SELECT s FROM e WHERE d = {self.start} AND s <> d"""]

    def split(self, db):
        terms = []
        for t in range(self.types):
            terms.append(f"SELECT dst FROM T{t} WHERE src = {self.start}")
            terms.append(f"SELECT src FROM T{t} WHERE dst = {self.start} AND src <> dst")
        return [" UNION ALL ".join(c) for c in chunks(terms)]

    def sources(self):
        return [f"SELECT '{t}:' || eid AS rid, src AS s, dst AS d FROM T{t}" for t in range(self.types)]

    def walk(self, union):
        step = "w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0"
        s = self.start
        return f"""WITH RECURSIVE e(rid, s, d) AS ({union}),
            walk(n, d, used) AS (
              SELECT d, 1, ',' || rid || ',' FROM e WHERE s = {s}
              UNION ALL SELECT s, 1, ',' || rid || ',' FROM e WHERE d = {s} AND s <> d
              UNION ALL SELECT e.d, w.d + 1, w.used || e.rid || ',' FROM walk w
                JOIN e ON e.s = w.n WHERE {step}
              UNION ALL SELECT e.s, w.d + 1, w.used || e.rid || ',' FROM walk w
                JOIN e ON e.d = w.n AND e.s <> e.d WHERE {step})
            SELECT count(*) FROM (SELECT DISTINCT n FROM walk)"""

    def per_table(self):
        first, step = [], []
        for t in range(self.types):
            rid = f"'{t}:' || e.eid"
            for near, far, loop in (("src", "dst", ""), ("dst", "src", " AND e.src <> e.dst")):
                first.append(f"SELECT e.{far}, 1, ',' || {rid} || ',' FROM T{t} e "
                             f"WHERE e.{near} = {self.start}{loop}")
                step.append(f"SELECT e.{far}, w.d + 1, w.used || {rid} || ',' FROM walk w "
                            f"JOIN T{t} e ON e.{near} = w.n WHERE w.d < 3 "
                            f"AND instr(w.used, ',' || {rid} || ',') = 0{loop}")
        return (f"WITH RECURSIVE walk(n, d, used) AS ({' UNION ALL '.join(first + step)}) "
                "SELECT count(*) FROM (SELECT DISTINCT n FROM walk)")

    def expand(self, nodes):
        terms = []
        for t in range(self.types):
            for near, far, loop in (("src", "dst", ""), ("dst", "src", " AND src <> dst")):
                terms.append(f"SELECT '{t}:' || eid, {near}, {far} FROM T{t} "
                             f"WHERE {near} IN (SELECT value FROM json_each(?1)){loop}")
        return [(" UNION ALL ".join(c), [json.dumps(sorted(nodes))]) for c in chunks(terms)]

    def parse(self, row):
        return row

    def delete(self, db):
        return ["DELETE FROM L0 WHERE _id = 1"]

    def new_type(self, db):
        self.d.ensure_type("NEW", {"weight": 1})


class GrowC2(GrowC):
    name = "C2"
    design = C2

    def insert(self, db, eid, type_, src, dst):
        db.con.execute("INSERT INTO _edge VALUES (?, ?, ?, ?)", [eid, type_, src, dst])
        db.con.execute(f"INSERT INTO {type_} (eid, weight) VALUES (?, 1)", [eid])

    def typed(self, db):
        return [f"SELECT dst FROM _edge WHERE src = {self.start} AND type = 'T0'"]

    def one_statement(self, db):
        s = self.start
        return [f"SELECT dst FROM _edge WHERE src = {s} UNION ALL SELECT src FROM _edge WHERE dst = {s} AND src <> dst"]

    split = one_statement
    sources = None

    def walk(self, union=None):
        text = GrowB.walk(self).replace("e.id", "e.eid").replace("|| id ||", "|| eid ||")
        text = text.replace("FROM edge", "FROM _edge").replace("JOIN edge", "JOIN _edge")
        return text.replace("src = 1", f"src = {self.start}").replace("dst = 1", f"dst = {self.start}")


class CForeignKeys(C):
    declare_fk = True


class C2ForeignKeys(C2):
    declare_fk = True


class GrowCForeignKeys(GrowC):
    name, design = "C with foreign keys", CForeignKeys


class GrowC2ForeignKeys(GrowC2):
    name, design = "C2 with foreign keys", C2ForeignKeys


def measure(db, statements, repeat=5):
    """Steps, memory of the largest prepared statement, and the median time of all statements."""
    times, out = [], {"statements": len(statements), "chars": sum(map(len, statements))}
    try:
        for _ in range(repeat):
            db.con.execute("BEGIN")
            db.reset()
            started = time.perf_counter_ns()
            rows = []
            for sql in statements:
                rows += list(db.con.execute(sql))
            times.append((time.perf_counter_ns() - started) / 1e6)
            out |= {"vm_steps": db.steps, "memory": db.memory, "rows": len(rows),
                    "answer": sorted(map(repr, rows))[:1]}
            db.con.execute("ROLLBACK")
    except apsw.Error as e:
        if db.con.in_transaction:
            db.con.execute("ROLLBACK")
        return out | {"error": str(e)}
    return out | {"ms": round(statistics.median(times), 3)}


def host_path(db, grow, repeat=5):
    """Untyped *1..3 with the host doing the recursion: one set of statements for every level."""
    times, out = [], {}
    for _ in range(repeat):
        db.reset()
        count = chars = 0
        started = time.perf_counter_ns()
        paths, ends = [(grow.start, frozenset())], set()
        for _depth in range(3):
            adjacent = {}
            for sql, params in grow.expand({node for node, _ in paths}):
                count += 1
                chars += len(sql)
                for row in db.con.execute(sql, params):
                    rid, near, far = grow.parse(row)
                    adjacent.setdefault(near, []).append((rid, far))
            paths = [(far, used | {rid}) for node, used in paths
                     for rid, far in adjacent.get(node, []) if rid not in used]
            ends |= {node for node, _ in paths}
        times.append((time.perf_counter_ns() - started) / 1e6)
        out = {"statements": count, "chars": chars, "vm_steps": db.steps, "memory": db.memory,
               "answer": [repr((len(ends),))]}
    return out | {"ms": round(statistics.median(times), 3)}


def one_design(grow, types, folder):
    labels, edges = graph_for(types)
    folder.mkdir(parents=True, exist_ok=True)
    file = folder / f"{grow.name}-{types}.db"
    file.unlink(missing_ok=True)
    db = DB(str(file), foreign_keys=False)
    db.con.execute("BEGIN")
    db.log = log = []
    grow.build(db, labels, edges)
    db.log = None
    db.con.execute("COMMIT")
    db.con.execute("PRAGMA foreign_keys = ON")
    out = {"labels": labels, "types": types, "ddl": sum(x["ddl"] for x in log)}
    plural = {"table": "tables", "index": "indexes", "trigger": "triggers", "view": "views"}
    for kind, count, size in db.peek(
        "SELECT type, count(*), coalesce(sum(length(sql)), 0) FROM sqlite_schema GROUP BY type"):
        out[plural[kind]] = count
        out["schema_bytes"] = out.get("schema_bytes", 0) + size
    out["file_bytes"] = file.stat().st_size

    opened = []
    for _ in range(15):
        started = time.perf_counter_ns()
        fresh = apsw.Connection(str(file))
        list(fresh.execute(grow.first))
        opened.append((time.perf_counter_ns() - started) / 1e6)
        out["schema_memory"] = fresh.status(apsw.SQLITE_DBSTATUS_SCHEMA_USED)[0]
        fresh.close()
    out["first_query_ms"] = round(statistics.median(opened), 3)

    out["typed_hop"] = measure(db, grow.typed(db))
    out["untyped_hop"] = measure(db, grow.one_statement(db))
    out["untyped_hop_split"] = measure(db, grow.split(db))
    if grow.sources is None:
        out["untyped_path"] = measure(db, [grow.walk()])
    else:
        terms = grow.sources()
        out["union_terms"] = len(terms)
        out["untyped_path"] = measure(db, [grow.walk(" UNION ALL ".join(terms))])
        if "error" in out["untyped_path"]:
            nested = " UNION ALL ".join(
                f"SELECT * FROM ({' UNION ALL '.join(c)})" for c in chunks(terms))
            out["untyped_path_nested"] = measure(db, [grow.walk(nested)])
        out["untyped_path_per_table"] = measure(db, [grow.per_table()])
        out["untyped_path_host"] = host_path(db, grow)
    out["delete_node"] = measure(db, grow.delete(db))
    # The same without foreign key work, to separate what the constraints cost from the rest.
    db.con.execute("PRAGMA foreign_keys = OFF")
    out["delete_node_fk_off"] = measure(db, grow.delete(db))
    db.con.execute("PRAGMA foreign_keys = ON")
    new = []
    for _ in range(5):
        db.con.execute("BEGIN")
        db.log = log = []
        started = time.perf_counter_ns()
        grow.new_type(db)
        new.append((time.perf_counter_ns() - started) / 1e6)
        db.log = None
        db.con.execute("ROLLBACK")
    out["new_type"] = {"ddl": sum(x["ddl"] for x in log), "ms": round(statistics.median(new), 3)}
    db.con.close()
    file.unlink()
    return out


def column_limit():
    """Properties invented on one label until SQLite refuses."""
    db = DB()
    design = C(db)
    design.setup()
    design.ensure_label("Note", {})
    added, error = 0, None
    try:
        while added < 2500:
            design.ensure_label("Note", {f"p{added}": 1})
            added += 1
    except apsw.Error as e:
        error = str(e)
    generic = DB()
    other = B(generic)
    other.setup()
    node = other.create_node(["Note"], {f"p{i}": i for i in range(2500)})
    keys = generic.peek("SELECT count(*) FROM node, json_each(node.props) WHERE node.id = ?", [node])[0][0]
    return {"c_properties": added, "c_error": error, "b_properties": keys}


def main():
    folder = Path(sys.argv[1])
    runs = []
    for types in TYPES:
        for grow in (GrowA, GrowB, GrowC, GrowC2):
            started = time.time()
            row = {"design": grow.name} | one_design(grow(), types, folder)
            runs.append(row)
            print(grow.name, types, f"{time.time() - started:.1f}s", flush=True)
            for key, value in row.items():
                if isinstance(value, dict):
                    print("   ", key, {k: v for k, v in value.items() if k != "answer"})
                else:
                    print("   ", key, value)
    with_fk = []
    for grow in (GrowCForeignKeys, GrowC2ForeignKeys):
        row = {"design": grow.name} | one_design(grow(), TYPES[-1], folder)
        with_fk.append(row)
        print(grow.name, row["delete_node"], flush=True)
    result = {"with_foreign_keys": with_fk, "sqlite": SQLITE_VERSION, "nodes": NODES, "relationships": EDGES, "runs": runs,
              "column_limit": column_limit()}
    (RESULTS / "growth.json").write_text(json.dumps(result, indent=1) + "\n")
    print(result["column_limit"])


if __name__ == "__main__":
    main()
