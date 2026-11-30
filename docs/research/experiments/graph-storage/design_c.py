"""Design C: graph first with typed tables, and its variant C2.

C:  a new label makes a table, a new relationship type makes a relationship table.
C2: a new label makes a table, relationships live in one table, and a new type makes a table
    that holds only the properties of that type.

Existing tables are mapped as in design A. A registry (`_node`) gives every row of every node
table one number, so that a relationship can join any two of them. Triggers keep it right.
"""

import copy
import json

from common import CypherError, Refused, lit, q
from design_a import A, BASE_MAPPING, USER_TABLES, user_seed

CATALOG = [
    "CREATE TABLE _node (nid INTEGER PRIMARY KEY, tbl TEXT NOT NULL, key INTEGER NOT NULL, UNIQUE (tbl, key))",
    "CREATE TABLE _label (label TEXT NOT NULL, nid INTEGER NOT NULL, PRIMARY KEY (label, nid)) WITHOUT ROWID",
    "CREATE INDEX _label_nid ON _label(nid)",
    "CREATE TABLE _node_table (label TEXT PRIMARY KEY, tbl TEXT NOT NULL UNIQUE, key TEXT NOT NULL)",
    "CREATE TABLE _edge_type (type TEXT PRIMARY KEY)",
    "CREATE TABLE _kind (tbl TEXT NOT NULL, col TEXT NOT NULL, kind TEXT NOT NULL, PRIMARY KEY (tbl, col))",
    "CREATE TRIGGER _node_gone AFTER DELETE ON _node BEGIN DELETE FROM _label WHERE nid = OLD.nid; END",
]
ENDS = """WHEN NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.src)
       OR NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.dst)
       BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END"""
SHARED_EDGES = [
    """CREATE TABLE _edge (eid INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT NOT NULL,
       src INTEGER NOT NULL REFERENCES _node(nid), dst INTEGER NOT NULL REFERENCES _node(nid))""",
    "CREATE INDEX _edge_src ON _edge(src, type)",
    "CREATE INDEX _edge_dst ON _edge(dst, type)",
    f"CREATE TRIGGER _edge_ends BEFORE INSERT ON _edge {ENDS}",
    "CREATE TRIGGER _edge_cut AFTER DELETE ON _node BEGIN DELETE FROM _edge WHERE src = OLD.nid OR dst = OLD.nid; END",
]
RESERVED = {"eid", "src", "dst", "_id"}


def registry_triggers(table, key, naive=False):
    insert = (
        f"INSERT INTO _node (tbl, key) VALUES ({lit(table)}, NEW.{q(key)})" if naive else
        f"""INSERT INTO _node (tbl, key) SELECT {lit(table)}, NEW.{q(key)}
            WHERE NOT EXISTS (SELECT 1 FROM _node WHERE tbl = {lit(table)} AND key = NEW.{q(key)})""")
    return [
        f"CREATE TRIGGER {q('_reg_' + table)} AFTER INSERT ON {q(table)} BEGIN {insert}; END",
        f"""CREATE TRIGGER {q('_unreg_' + table)} AFTER DELETE ON {q(table)} BEGIN
            DELETE FROM _node WHERE tbl = {lit(table)} AND key = OLD.{q(key)}; END""",
        f"""CREATE TRIGGER {q('_key_' + table)} BEFORE UPDATE OF {q(key)} ON {q(table)}
            WHEN NEW.{q(key)} <> OLD.{q(key)}
            BEGIN SELECT RAISE(ABORT, 'the key is the identity of a node'); END""",
    ]


def store(value):
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, list):
        return json.dumps(value)
    return value


def kind_of(value):
    return "bool" if isinstance(value, bool) else "list" if isinstance(value, list) else "plain"


def column(name, value, strict=True):
    """A column definition. Flags and lists get a CHECK, so that plain SQL cannot break them."""
    check = {"bool": f" CHECK ({q(name)} IN (0, 1))", "list": f" CHECK (json_valid({q(name)}))",
             "plain": ""}[kind_of(value)]
    return f"{q(name)}{' ANY' if strict else ''}{check}"


class C:
    name = "C"
    shared = False
    user_foreign_keys = True
    # A foreign key on every per-type table makes each node delete visit all of them (see growth.py),
    # so the triggers and the compiler do that work and the tables declare none.
    declare_fk = False

    def __init__(self, db, naive_registry=False):
        self.db = db
        self.mapping = copy.deepcopy(BASE_MAPPING)
        self.naive = naive_registry

    def setup(self):
        for sql in USER_TABLES + CATALOG + (SHARED_EDGES if self.shared else []):
            self.db.run(sql)
        for label, spec in self.mapping["nodes"].items():
            for sql in registry_triggers(spec["table"], spec["key"], self.naive):
                self.db.run(sql)
            self.db.run("INSERT INTO _node_table (label, tbl, key) VALUES (?, ?, ?)",
                        [label, spec["table"], spec["key"]])

    def seed(self):
        user_seed(self.db)  # the triggers register the rows

    def prepare(self, key):
        return 0

    # -- the catalog, read by the compiler and not counted ------------------------

    def node_tables(self):
        return {label: (t, k) for label, t, k in self.db.peek("SELECT label, tbl, key FROM _node_table")}

    def edge_types(self):
        return [t for (t,) in self.db.peek("SELECT type FROM _edge_type ORDER BY type")]

    # -- schema changes made by Cypher writes -------------------------------------

    def new_columns(self, table, props):
        """Column definitions of a table about to be created, and the record of their kinds."""
        for name, value in props.items():
            if kind_of(value) != "plain":
                self.db.run("INSERT INTO _kind (tbl, col, kind) VALUES (?, ?, ?)",
                            [table, name, kind_of(value)])
        return "".join(", " + column(name, value) for name, value in props.items())

    def columns_for(self, table, props, strict):
        have = {c.lower(): c for c in self.db.columns(table)}
        for name, value in props.items():
            kind = kind_of(value)
            if name.lower() in have:
                if have[name.lower()] != name:
                    raise Refused(f"property {name} differs only in case from column {have[name.lower()]}")
                old = self.db.peek("SELECT kind FROM _kind WHERE tbl = ? AND col = ?", [table, name])
                if (old[0][0] if old else "plain") != kind:
                    raise Refused(f"{table}.{name} already holds another kind of value (flag, list, or plain)")
                continue
            self.db.run(f"ALTER TABLE {q(table)} ADD COLUMN {column(name, value, strict)}")
            if kind != "plain":
                self.db.run("INSERT INTO _kind (tbl, col, kind) VALUES (?, ?, ?)", [table, name, kind])

    def ensure_label(self, label, props, index=()):
        tables = self.node_tables()
        if any(n.lower() in RESERVED for n in props):
            raise Refused("reserved property name")
        if label not in tables:
            if any(r[0].lower() == label.lower() for r in
                   self.db.peek("SELECT name FROM sqlite_schema WHERE type IN ('table', 'view')")):
                raise Refused(f"label {label}: SQLite already has a table with this name in another case")
            columns = self.new_columns(label, props)
            self.db.run(f"CREATE TABLE {q(label)} (_id INTEGER PRIMARY KEY{columns}) STRICT")
            for sql in registry_triggers(label, "_id", self.naive):
                self.db.run(sql)
            self.db.run("INSERT INTO _node_table (label, tbl, key) VALUES (?, ?, '_id')", [label, label])
            tables = self.node_tables()
        table, key = tables[label]
        self.columns_for(table, props, strict=key == "_id")
        for name in index:
            if key == "_id":
                self.db.run(f"CREATE INDEX IF NOT EXISTS {q(table + '.' + name)} ON {q(table)}({q(name)})")

    def ensure_type(self, type_, props):
        bad = [n for n in props if n.lower() in RESERVED]
        if bad:
            raise Refused(f"relationship {type_}: property {bad[0]} is a reserved column name")
        if type_ not in self.edge_types():
            if any(r[0].lower() == type_.lower() for r in
                   self.db.peek("SELECT name FROM sqlite_schema WHERE type IN ('table', 'view')")):
                raise Refused(f"relationship type {type_}: SQLite already has a table with this name in another case")
            columns = self.new_columns(type_, props)
            if self.shared:
                fk = " REFERENCES _edge(eid) ON DELETE CASCADE" if self.declare_fk else ""
                self.db.run(f"CREATE TABLE {q(type_)} (eid INTEGER PRIMARY KEY{fk}{columns}) STRICT")
            else:
                fk = " REFERENCES _node(nid)" if self.declare_fk else ""
                self.db.run(f"""CREATE TABLE {q(type_)} (eid INTEGER PRIMARY KEY,
                    src INTEGER NOT NULL{fk}, dst INTEGER NOT NULL{fk}{columns}) STRICT""")
                self.db.run(f"CREATE INDEX {q(type_ + '.src')} ON {q(type_)}(src)")
                self.db.run(f"CREATE INDEX {q(type_ + '.dst')} ON {q(type_)}(dst)")
                self.db.run(f"CREATE TRIGGER {q('_ends_' + type_)} BEFORE INSERT ON {q(type_)} {ENDS}")
                self.db.run(f"""CREATE TRIGGER {q('_cut_' + type_)} AFTER DELETE ON _node BEGIN
                    DELETE FROM {q(type_)} WHERE src = OLD.nid OR dst = OLD.nid; END""")
            self.db.run("INSERT INTO _edge_type (type) VALUES (?)", [type_])
        self.columns_for(type_, props, strict=True)

    def create_edge(self, type_, src, dst, **props):
        names = list(props)
        values = [store(props[n]) for n in names]
        if self.shared:
            (eid,) = self.db.one("INSERT INTO _edge (type, src, dst) VALUES (?, ?, ?) RETURNING eid",
                                 [type_, src, dst])
            if names:
                columns, head = ["eid"] + names, [eid]
        else:
            columns, head = ["src", "dst"] + names, [src, dst]
        if not self.shared or names:
            self.db.run(f"INSERT INTO {q(type_)} ({', '.join(map(q, columns))}) "
                        f"VALUES ({', '.join('?' * len(columns))})", head + values)

    def node_join(self, alias, table, key):
        """Join from a row of a node table to its number in the registry."""
        return f"JOIN _node n{alias} ON n{alias}.tbl = {lit(table)} AND n{alias}.key = {alias}.{key}"

    # -- relationship sources, for patterns that can match several tables ---------

    def sources(self, types=None):
        """SELECT (rid, type, s, d) for every table that holds relationships of the wanted types."""
        parts = []
        tables = self.node_tables()
        for r in self.mapping["fk"]:
            if types is None or r["type"] in types:
                (t, k), (dt, _) = tables[r["source"]], tables[r["destination"]]
                parts.append(
                    f"SELECT '{r['type']}:' || f.{k} AS rid, '{r['type']}' AS type, a.nid AS s, b.nid AS d "
                    f"FROM {t} f JOIN _node a ON a.tbl = '{t}' AND a.key = f.{k} "
                    f"JOIN _node b ON b.tbl = '{dt}' AND b.key = f.{r['column']}")
        for r in self.mapping["junction"]:
            if types is None or r["type"] in types:
                (t, k), (dt, _) = tables[r["source"]], tables[r["destination"]]
                parts.append(
                    f"SELECT '{r['table']}:' || j.rowid, '{r['type']}', a.nid, b.nid FROM {r['table']} j "
                    f"JOIN _node a ON a.tbl = '{t}' AND a.key = j.{r['source_column']} "
                    f"JOIN _node b ON b.tbl = '{dt}' AND b.key = j.{r['destination_column']}")
        if self.shared:
            where = "" if types is None else " WHERE type IN (%s)" % ", ".join(map(lit, types))
            parts.append("SELECT 'e' || eid, type, src, dst FROM _edge" + where)
        else:
            for t in self.edge_types():
                if types is None or t in types:
                    parts.append(f"SELECT {lit(t + ':')} || eid, {lit(t)}, src, dst FROM {q(t)}")
        return "\nUNION ALL ".join(parts)

    def hydrate(self, nids, keys):
        """Labels and the first of `keys` for nodes that may live in any table: one query per table."""
        wanted = json.dumps(sorted(set(nids)))
        out = {}
        tables = {t: (label, k) for label, (t, k) in self.node_tables().items()}
        for (table,) in self.db.run(
            "SELECT DISTINCT tbl FROM _node WHERE nid IN (SELECT value FROM json_each(?))", [wanted]):
            label, key = tables[table]
            have = [c for c in keys if c in self.db.columns(table)]
            what = "NULL" if not have else (
                f"t.{q(have[0])}" if len(have) == 1 else "coalesce(%s)" % ", ".join("t." + q(c) for c in have))
            for nid, extra, value in self.db.run(
                f"""SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), {what}
                    FROM _node n JOIN {q(table)} t ON t.{q(key)} = n.key
                    WHERE n.tbl = {lit(table)} AND n.nid IN (SELECT value FROM json_each(?))""", [wanted]):
                out[nid] = ([label] + json.loads(extra), value)
        return out

    # -- statements ----------------------------------------------------------------

    def s01(self):
        self.ensure_label("Person", {"last_seen": ""})
        A.merge_person_seen(self)

    def s02(self):
        self.ensure_label("Allergen", {"name": ""}, index=["name"])
        if not self.db.run('SELECT _id FROM "Allergen" WHERE name = ?', ["peanut"]):
            self.db.run('INSERT INTO "Allergen" (name) VALUES (?)', ["peanut"])

    s03 = A.s03

    def s04(self):
        self.ensure_label("Fact", {"confidence": 0.9})
        A.s04(self)

    def s05(self):
        self.ensure_label("Fact", {"valid_to": ""})
        A.s05(self)

    def s06(self):
        self.ensure_type("ALLERGIC_TO", {"severity": "", "confirmed": True, "tags": []})
        for person, allergen in self.db.run(
            f"""SELECT np.nid, na.nid FROM person p {self.node_join('p', 'person', 'id')},
                "Allergen" a {self.node_join('a', 'Allergen', '_id')}
                WHERE p.name = 'Ada' AND a.name = 'peanut'"""):
            self.create_edge("ALLERGIC_TO", person, allergen, severity="high", confirmed=True,
                             tags=["food", "epipen"])

    def s07(self):
        self.ensure_type("MENTIONS", {"span": ""})
        for m, p, a, t in self.db.run(
            f"""SELECT nm.nid, np.nid, na.nid, nt.nid
                FROM message m {self.node_join('m', 'message', 'id')},
                     person p {self.node_join('p', 'person', 'id')},
                     "Allergen" a {self.node_join('a', 'Allergen', '_id')},
                     tool t {self.node_join('t', 'tool', 'id')}
                WHERE m.id = 10 AND p.name = 'Ada' AND a.name = 'peanut' AND t.name = 'calendar'"""):
            self.create_edge("MENTIONS", m, p)
            self.create_edge("MENTIONS", m, a, span="peanuts")
            self.create_edge("MENTIONS", m, t)

    def s08(self):
        self.ensure_type("PREFERS", {"times": 1})
        if self.shared:
            link = "LEFT JOIN _edge r ON r.src = np.nid AND r.dst = nt.nid AND r.type = 'PREFERS'"
        else:
            link = 'LEFT JOIN "PREFERS" r ON r.src = np.nid AND r.dst = nt.nid'
        for person, tool, found in self.db.run(
            f"""SELECT np.nid, nt.nid, r.eid FROM person p {self.node_join('p', 'person', 'id')}
                JOIN tool t {self.node_join('t', 'tool', 'id')} {link}
                WHERE p.name = 'Ada' AND t.name = 'calendar'"""):
            if found is None:
                self.create_edge("PREFERS", person, tool, times=1)
            else:
                self.db.run('UPDATE "PREFERS" SET times = times + 1 WHERE eid = ?', [found])

    def s09(self):
        # Person has a table, so it is the home of the new node. Agent is only a label.
        self.db.run("INSERT INTO person (id, name) VALUES (3, 'Botty')")
        self.db.run("""INSERT INTO _label (label, nid)
                       SELECT 'Agent', nid FROM _node WHERE tbl = 'person' AND key = 3""")
        for (person,) in self.db.run("SELECT id FROM person WHERE name = 'Ada'"):
            self.db.run("""INSERT OR IGNORE INTO _label (label, nid)
                           SELECT 'Customer', nid FROM _node WHERE tbl = 'person' AND key = ?""", [person])

    def s10(self):
        both = self.db.run(
            f"""SELECT p.name, (SELECT json_group_array(l) FROM (SELECT 'Person' AS l
                  UNION ALL SELECT label FROM _label WHERE nid = np.nid))
                FROM person p {self.node_join('p', 'person', 'id')}
                JOIN _label c ON c.label = 'Customer' AND c.nid = np.nid""")
        # Which tables hold a node labelled Agent depends on the data, so the compiler asks first.
        agents = []
        for (table,) in self.db.run(
            """SELECT DISTINCT n.tbl FROM _label l JOIN _node n ON n.nid = l.nid WHERE l.label = 'Agent'"""):
            agents += self.db.run(
                f"""SELECT t.name FROM _label l JOIN _node n ON n.nid = l.nid AND n.tbl = '{table}'
                    JOIN {q(table)} t ON t.id = n.key WHERE l.label = 'Agent'""")
        return [[(n, json.loads(ls)) for n, ls in both], agents]

    def s11(self):
        self.ensure_label("Person", {"city": "", "pronouns": "", "last_seen": ""})
        A.s11(self)

    s12 = A.s12

    def s13(self):
        rows = self.db.run(
            f"""WITH p AS (SELECT np.nid FROM person p {self.node_join('p', 'person', 'id')}
                           WHERE p.name = 'Ada'),
                e(rid, type, s, d) AS ({self.sources()})
                SELECT e.type, e.d FROM p JOIN e ON e.s = p.nid
                UNION ALL SELECT e.type, e.s FROM p JOIN e ON e.d = p.nid AND e.s <> e.d""")
        found = self.hydrate([n for _, n in rows], ["name", "object", "text"])
        return [[(t, found[n][0], found[n][1]) for t, n in rows]]

    s14 = A.s14

    def s15(self):
        ends = self.db.run(
            f"""WITH RECURSIVE start(n) AS (
                  SELECT na.nid FROM "Allergen" a {self.node_join('a', 'Allergen', '_id')} WHERE a.name = 'peanut'),
                e(rid, type, s, d) AS ({self.sources()}),
                walk(n, d, used) AS (
                  SELECT e.d, 1, ',' || e.rid || ',' FROM start JOIN e ON e.s = start.n
                  UNION ALL SELECT e.s, 1, ',' || e.rid || ',' FROM start
                    JOIN e ON e.d = start.n AND e.s <> e.d
                  UNION ALL SELECT e.d, w.d + 1, w.used || e.rid || ',' FROM walk w
                    JOIN e ON e.s = w.n WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0
                  UNION ALL SELECT e.s, w.d + 1, w.used || e.rid || ',' FROM walk w
                    JOIN e ON e.d = w.n AND e.s <> e.d
                    WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0)
                SELECT DISTINCT n FROM walk""")
        found = self.hydrate([n for (n,) in ends], ["name", "object", "text", "title"])
        distinct = {repr((sorted(labels), what)): (labels, what) for labels, what in found.values()}
        return [list(distinct.values())]

    def s16(self):
        self.ensure_label("Fact", {"confidence": ""})
        A.s16(self)

    s17 = A.s17

    def s18(self):
        table = "_edge" if self.shared else '"ALLERGIC_TO"'
        only = "AND r.type = 'ALLERGIC_TO'" if self.shared else ""
        for (edge,) in self.db.run(
            f"""SELECT r.eid FROM person p {self.node_join('p', 'person', 'id')}
                JOIN {table} r ON r.src = np.nid {only}
                JOIN _node na ON na.nid = r.dst AND na.tbl = 'Allergen'
                JOIN "Allergen" a ON a._id = na.key
                WHERE p.name = 'Ada' AND a.name = 'peanut'"""):
            self.db.run(f"DELETE FROM {table} WHERE eid = ?", [edge])
            if self.shared:
                self.db.run('DELETE FROM "ALLERGIC_TO" WHERE eid = ?', [edge])

    def s19(self):
        for (message,) in self.db.run("SELECT id FROM message WHERE id = 10"):
            self.db.run("UPDATE fact SET source_id = NULL WHERE source_id = ?", [message])
            self.db.run("DELETE FROM message_tool WHERE message_id = ?", [message])
            if self.shared:
                self.delete_properties("message", message)
            # The triggers remove the registry row, the labels, and the relationships.
            self.db.run("DELETE FROM message WHERE id = ?", [message])

    def delete_properties(self, table, key):
        """C2: the property rows of the relationships that are about to go with a node."""
        for eid, type_ in self.db.run(
            f"""SELECT e.eid, e.type FROM _node n JOIN _edge e ON e.src = n.nid OR e.dst = n.nid
                WHERE n.tbl = {lit(table)} AND n.key = ?""", [key]):
            if self.db.columns(type_):
                self.db.run(f"DELETE FROM {q(type_)} WHERE eid = ?", [eid])

    def s20(self):
        for person, nid in self.db.run(
            f"SELECT p.id, np.nid FROM person p {self.node_join('p', 'person', 'id')} WHERE p.name = 'Ada'"):
            tests = ["SELECT 1 FROM message WHERE author_id = ?1", "SELECT 1 FROM fact WHERE subject_id = ?1"]
            tables = ["_edge"] if self.shared else [q(t) for t in self.edge_types()]
            tests += [f"SELECT 1 FROM {t} WHERE src = ?2 OR dst = ?2" for t in tables]
            for at in range(0, len(tests), 400):  # keeps the expression below SQLite's depth limit
                chunk = " OR ".join(f"EXISTS ({t})" for t in tests[at:at + 400])
                # ?2 must appear in every chunk that binds two values
                (connected,) = self.db.one(f"SELECT {chunk} OR (?1 IS NULL AND ?2 IS NULL)", [person, nid])
                if connected:
                    raise CypherError("node still has relationships")
            self.db.run("DELETE FROM person WHERE id = ?", [person])

    # -- the graph -------------------------------------------------------------------

    def graph(self):
        db = self.db
        registry = {(t, k): n for n, t, k in db.peek("SELECT nid, tbl, key FROM _node")}
        kinds = {(t, c): k for t, c, k in db.peek("SELECT tbl, col, kind FROM _kind")}

        def decode(table, column, value, spec):
            if value is None:
                return None
            kind = kinds.get((table, column))
            if column in spec.get("bools", ()) or kind == "bool":
                return bool(value) if value in (0, 1) else value
            if column in spec.get("lists", ()) or kind == "list":
                try:
                    return json.loads(value)
                except (TypeError, ValueError):
                    return value
            return value

        nodes, edges, dangling = {}, [], []
        for label, (table, key) in self.node_tables().items():
            spec = self.mapping["nodes"].get(label, {})
            names = db.columns(table)
            for row in db.peek(f"SELECT * FROM {q(table)}"):
                values = dict(zip(names, row))
                nid = registry.get((table, values[key]))
                props = {c: decode(table, c, v, spec) for c, v in values.items()
                         if c != "_id" and c not in spec.get("hide", ())}
                nodes[nid if nid is not None else ("unregistered", table, values[key])] = ({label}, props)
        for label, nid in db.peek("SELECT label, nid FROM _label"):
            if nid in nodes:
                nodes[nid][0].add(label)

        def add(type_, source, destination, props):
            if source in nodes and destination in nodes:
                edges.append((type_, source, destination, props))
            else:
                dangling.append((type_, source, destination))

        tables = self.node_tables()
        for r in self.mapping["fk"]:
            (t, k), (dt, _) = tables[r["source"]], tables[r["destination"]]
            for key, other in db.peek(f"SELECT {k}, {r['column']} FROM {t} WHERE {r['column']} IS NOT NULL"):
                add(r["type"], registry.get((t, key)), registry.get((dt, other)), {})
        for r in self.mapping["junction"]:
            t, dt = tables[r["source"]][0], tables[r["destination"]][0]
            names = db.columns(r["table"])
            for row in db.peek(f"SELECT * FROM {r['table']}"):
                values = dict(zip(names, row))
                props = {c: decode(r["table"], c, v, r) for c, v in values.items()
                         if c not in (r["source_column"], r["destination_column"])}
                add(r["type"], registry.get((t, values[r["source_column"]])),
                    registry.get((dt, values[r["destination_column"]])), props)
        for type_ in self.edge_types():
            names = db.columns(type_)
            if self.shared:
                sql = (f"SELECT e.src, e.dst, p.* FROM _edge e LEFT JOIN {q(type_)} p ON p.eid = e.eid "
                       if names else "SELECT src, dst FROM _edge e ") + f"WHERE e.type = {lit(type_)}"
                names = ["src", "dst"] + names
            elif names:
                sql = f"SELECT * FROM {q(type_)}"
            else:
                continue  # the table was dropped behind the catalog
            for row in db.peek(sql):
                values = dict(zip(names, row))
                props = {c: decode(type_, c, v, {}) for c, v in values.items() if c not in RESERVED}
                add(type_, values["src"], values["dst"], props)
        return nodes, edges, dangling


class C2(C):
    name = "C2"
    shared = True
