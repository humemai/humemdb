"""Design A: a mapping over tables the user already has.

The user writes the tables and every later schema change. The compiler only reads and writes rows.
`PREPARE` holds the changes the user has to make by hand before a statement compiles.
`BASE_MAPPING` is the mapping of the tables that exist at the start.
"""

import copy
import json

from common import CypherError, q

USER_TABLES = [
    "CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, city TEXT)",
    "CREATE TABLE session (id INTEGER PRIMARY KEY, title TEXT NOT NULL, started_at TEXT NOT NULL)",
    """CREATE TABLE message (id INTEGER PRIMARY KEY, seq INTEGER NOT NULL, text TEXT NOT NULL,
       session_id INTEGER NOT NULL REFERENCES session(id), author_id INTEGER REFERENCES person(id))""",
    "CREATE TABLE tool (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, version TEXT)",
    """CREATE TABLE fact (id INTEGER PRIMARY KEY, predicate TEXT NOT NULL, object TEXT NOT NULL,
       subject_id INTEGER NOT NULL REFERENCES person(id), source_id INTEGER REFERENCES message(id),
       superseded_by INTEGER REFERENCES fact(id))""",
    """CREATE TABLE message_tool (message_id INTEGER NOT NULL REFERENCES message(id),
       tool_id INTEGER NOT NULL REFERENCES tool(id), ok INTEGER, PRIMARY KEY (message_id, tool_id))""",
    "CREATE INDEX message_session ON message(session_id)",
    "CREATE INDEX message_author ON message(author_id)",
    "CREATE INDEX fact_subject ON fact(subject_id)",
    "CREATE INDEX fact_source ON fact(source_id)",
    "CREATE INDEX fact_superseded ON fact(superseded_by)",
    "CREATE INDEX message_tool_tool ON message_tool(tool_id)",
]


def node(table, key="id", hide=(), bools=(), lists=()):
    return dict(table=table, key=key, hide=list(hide), bools=list(bools), lists=list(lists))


def fk(type_, source, column, destination):
    return dict(type=type_, source=source, column=column, destination=destination)


def junction(type_, table, source, source_column, destination, destination_column, bools=(), lists=()):
    return dict(type=type_, table=table, source=source, source_column=source_column,
                destination=destination, destination_column=destination_column,
                bools=list(bools), lists=list(lists))


BASE_MAPPING = {
    "nodes": {
        "Person": node("person"),
        "Session": node("session"),
        "Message": node("message", hide=["session_id", "author_id"]),
        "Tool": node("tool"),
        "Fact": node("fact", hide=["subject_id", "source_id", "superseded_by"]),
    },
    "sublabels": {},  # label -> (table that shares the key, parent label)
    "fk": [
        fk("IN_SESSION", "Message", "session_id", "Session"),
        fk("AUTHOR", "Message", "author_id", "Person"),
        fk("ABOUT", "Fact", "subject_id", "Person"),
        fk("SOURCE", "Fact", "source_id", "Message"),
        fk("SUPERSEDED_BY", "Fact", "superseded_by", "Fact"),
    ],
    "junction": [
        junction("USED", "message_tool", "Message", "message_id", "Tool", "tool_id", bools=["ok"]),
    ],
}


def add_junction(m, type_, table, source, source_column, destination, destination_column, **kw):
    m["junction"].append(
        junction(type_, table, source, source_column, destination, destination_column, **kw))


def mention(table, destination, column, key_type, extra=""):
    return [
        f"""CREATE TABLE {table} (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL REFERENCES message(id),
            {column} {key_type} NOT NULL REFERENCES {destination}{extra})""",
        f"CREATE INDEX {table}_message ON {table}(message_id)",
        f"CREATE INDEX {table}_{column} ON {table}({column})",
    ]


# statement -> (SQL the user writes, change of the mapping declaration, entries changed)
PREPARE = {
    "s01": (["ALTER TABLE person ADD COLUMN last_seen TEXT"], None, 0),
    "s02": (["CREATE TABLE allergen (name TEXT PRIMARY KEY)"],
            lambda m: m["nodes"].update(Allergen=node("allergen", key="name")), 1),
    "s04": (["ALTER TABLE fact ADD COLUMN confidence REAL"], None, 0),
    "s05": (["ALTER TABLE fact ADD COLUMN valid_to TEXT"], None, 0),
    "s06": ([
        """CREATE TABLE allergic_to (id INTEGER PRIMARY KEY, person_id INTEGER NOT NULL REFERENCES person(id),
           allergen_name TEXT NOT NULL REFERENCES allergen(name), severity TEXT,
           confirmed INTEGER CHECK (confirmed IN (0, 1)),
           tags TEXT CHECK (tags IS NULL OR json_valid(tags)))""",
        "CREATE INDEX allergic_to_person ON allergic_to(person_id)",
        "CREATE INDEX allergic_to_allergen ON allergic_to(allergen_name)",
    ], lambda m: add_junction(m, "ALLERGIC_TO", "allergic_to", "Person", "person_id", "Allergen",
                              "allergen_name", bools=["confirmed"], lists=["tags"]), 1),
    "s07": (
        mention("mentions_person", "person(id)", "person_id", "INTEGER")
        + mention("mentions_allergen", "allergen(name)", "allergen_name", "TEXT", ", span TEXT")
        + mention("mentions_tool", "tool(id)", "tool_id", "INTEGER"),
        lambda m: [
            add_junction(m, "MENTIONS", f"mentions_{t}", "Message", "message_id", label, col)
            for t, label, col in [("person", "Person", "person_id"),
                                  ("allergen", "Allergen", "allergen_name"),
                                  ("tool", "Tool", "tool_id")]
        ], 3),
    "s08": ([
        """CREATE TABLE prefers (person_id INTEGER NOT NULL REFERENCES person(id),
           tool_id INTEGER NOT NULL REFERENCES tool(id), times INTEGER, PRIMARY KEY (person_id, tool_id))""",
        "CREATE INDEX prefers_tool ON prefers(tool_id)",
    ], lambda m: add_junction(m, "PREFERS", "prefers", "Person", "person_id", "Tool", "tool_id"), 1),
    "s09": ([
        "CREATE TABLE agent (id INTEGER PRIMARY KEY REFERENCES person(id))",
        "CREATE TABLE customer (id INTEGER PRIMARY KEY REFERENCES person(id))",
    ], lambda m: m["sublabels"].update(Agent=("agent", "Person"), Customer=("customer", "Person")), 2),
    "s11": (["ALTER TABLE person ADD COLUMN pronouns TEXT"], None, 0),
}

PERSON_LABELS = """(SELECT json_group_array(l) FROM (SELECT 'Person' AS l
    UNION ALL SELECT 'Agent' FROM agent WHERE id = {p}.id
    UNION ALL SELECT 'Customer' FROM customer WHERE id = {p}.id))"""


class A:
    name = "A"
    user_foreign_keys = True

    def __init__(self, db):
        self.db = db
        self.mapping = copy.deepcopy(BASE_MAPPING)

    def setup(self):
        for sql in USER_TABLES:
            self.db.run(sql)

    def seed(self):
        user_seed(self.db)

    def prepare(self, key):
        if key not in PREPARE:
            return 0
        statements, change, entries = PREPARE[key]
        for sql in statements:
            self.db.run(sql)
        if change:
            change(self.mapping)
        return entries

    # -- statements, each the SQL a mapping compiler would send -----------------

    def merge_person_seen(self):
        found = self.db.run("SELECT id FROM person WHERE name = ?", ["Ada"])
        for (person,) in found:
            self.db.run("UPDATE person SET last_seen = ? WHERE id = ?", ["2026-11-30", person])
        if not found:
            self.db.run("INSERT INTO person (id, name) VALUES (9, ?)", ["Ada"])

    s01 = merge_person_seen

    def s02(self):
        if not self.db.run("SELECT name FROM allergen WHERE name = ?", ["peanut"]):
            self.db.run("INSERT INTO allergen (name) VALUES (?)", ["peanut"])

    def s03(self):
        for session, person in self.db.run(
            "SELECT s.id, p.id FROM session s, person p WHERE s.id = 2 AND p.name = 'Ada'"):
            # Both relationships are foreign keys of the new row, and session_id is NOT NULL,
            # so they have to be part of the INSERT.
            self.db.run(
                "INSERT INTO message (id, seq, text, session_id, author_id) VALUES (10, 2, ?, ?, ?)",
                ["I moved to Delft and I am allergic to peanuts", session, person])

    def s04(self):
        for message, person in self.db.run(
            "SELECT m.id, p.id FROM message m, person p WHERE m.id = 10 AND p.name = 'Ada'"):
            self.db.run(
                """INSERT INTO fact (id, predicate, object, confidence, subject_id, source_id)
                   VALUES (3, 'lives_in', 'Delft', 0.9, ?, ?)""", [person, message])

    def s05(self):
        matches = self.db.run(
            """SELECT old.id, new.id FROM fact old JOIN person p ON p.id = old.subject_id, fact new
               WHERE old.predicate = 'lives_in' AND p.name = 'Ada' AND new.id = 3 AND old.id <> 3
                 AND NOT EXISTS (SELECT 1 FROM fact g WHERE g.id = old.superseded_by)""")
        for old, new in matches:
            self.db.run("UPDATE fact SET superseded_by = ? WHERE id = ? AND superseded_by IS NULL",
                        [new, old])
        for old, _ in matches:
            self.db.run("UPDATE fact SET valid_to = '2026-11-30' WHERE id = ?", [old])

    def s06(self):
        for person, allergen in self.db.run(
            "SELECT p.id, a.name FROM person p, allergen a WHERE p.name = 'Ada' AND a.name = 'peanut'"):
            self.db.run(
                """INSERT INTO allergic_to (person_id, allergen_name, severity, confirmed, tags)
                   VALUES (?, ?, 'high', 1, json_array('food', 'epipen'))""", [person, allergen])

    def s07(self):
        for message, person, allergen, tool in self.db.run(
            """SELECT m.id, p.id, a.name, t.id FROM message m, person p, allergen a, tool t
               WHERE m.id = 10 AND p.name = 'Ada' AND a.name = 'peanut' AND t.name = 'calendar'"""):
            self.db.run("INSERT INTO mentions_person (message_id, person_id) VALUES (?, ?)",
                        [message, person])
            self.db.run(
                "INSERT INTO mentions_allergen (message_id, allergen_name, span) VALUES (?, ?, 'peanuts')",
                [message, allergen])
            self.db.run("INSERT INTO mentions_tool (message_id, tool_id) VALUES (?, ?)", [message, tool])

    def s08(self):
        for person, tool, found in self.db.run(
            """SELECT p.id, t.id, r.person_id FROM person p JOIN tool t
               LEFT JOIN prefers r ON r.person_id = p.id AND r.tool_id = t.id
               WHERE p.name = 'Ada' AND t.name = 'calendar'"""):
            if found is None:
                self.db.run("INSERT INTO prefers (person_id, tool_id, times) VALUES (?, ?, 1)",
                            [person, tool])
            else:
                self.db.run("UPDATE prefers SET times = times + 1 WHERE person_id = ? AND tool_id = ?",
                            [person, tool])

    def s09(self):
        self.db.run("INSERT INTO person (id, name) VALUES (3, 'Botty')")
        self.db.run("INSERT INTO agent (id) VALUES (3)")
        for (person,) in self.db.run("SELECT id FROM person WHERE name = 'Ada'"):
            self.db.run("INSERT OR IGNORE INTO customer (id) VALUES (?)", [person])

    def s10(self):
        both = self.db.run(
            f"""SELECT p.name, {PERSON_LABELS.format(p='p')}
                FROM person p JOIN customer c ON c.id = p.id""")
        agents = self.db.run("SELECT p.name FROM agent a JOIN person p ON p.id = a.id")
        return [[(n, json.loads(ls)) for n, ls in both], agents]

    def s11(self):
        for (person,) in self.db.run("SELECT id FROM person WHERE name = 'Ada'"):
            self.db.run("UPDATE person SET city = 'Delft', pronouns = 'she', last_seen = NULL WHERE id = ?",
                        [person])

    def s12(self):
        return [self.db.run(
            """SELECT f.predicate, f.object FROM person p JOIN fact f ON f.subject_id = p.id
               WHERE p.name = 'Ada' AND NOT EXISTS (SELECT 1 FROM fact g WHERE g.id = f.superseded_by)
               ORDER BY 1, 2""")]

    def s13(self):
        # One branch for every relationship source of the mapping that can touch a Person.
        rows = self.db.run(
            """WITH p AS (SELECT id FROM person WHERE name = 'Ada')
               SELECT 'AUTHOR', '["Message"]', m.text FROM p JOIN message m ON m.author_id = p.id
               UNION ALL SELECT 'ABOUT', '["Fact"]', f.object FROM p JOIN fact f ON f.subject_id = p.id
               UNION ALL SELECT 'ALLERGIC_TO', '["Allergen"]', a.name FROM p
                 JOIN allergic_to r ON r.person_id = p.id JOIN allergen a ON a.name = r.allergen_name
               UNION ALL SELECT 'PREFERS', '["Tool"]', t.name FROM p
                 JOIN prefers r ON r.person_id = p.id JOIN tool t ON t.id = r.tool_id
               UNION ALL SELECT 'MENTIONS', '["Message"]', m.text FROM p
                 JOIN mentions_person r ON r.person_id = p.id JOIN message m ON m.id = r.message_id""")
        return [[(t, json.loads(ls), what) for t, ls, what in rows]]

    def s14(self):
        return [self.db.run(
            """WITH RECURSIVE walk(id, d, used) AS (
                 SELECT f.superseded_by, 1, ',' || f.id || ',' FROM fact f
                   JOIN fact g ON g.id = f.superseded_by WHERE f.id = 4
                 UNION ALL
                 SELECT f.superseded_by, w.d + 1, w.used || f.id || ',' FROM walk w
                   JOIN fact f ON f.id = w.id JOIN fact g ON g.id = f.superseded_by
                   WHERE w.d < 5 AND instr(w.used, ',' || f.id || ',') = 0)
               SELECT g.id, g.object FROM walk w JOIN fact g ON g.id = w.id""")]

    def edge_union(self):
        """Every relationship source as (identity, source label and key, destination label and key)."""
        parts = []
        for r in self.mapping["fk"]:
            n = self.mapping["nodes"][r["source"]]
            parts.append(
                f"SELECT '{r['type']}:' || {n['key']}, '{r['source']}', {n['key']}, "
                f"'{r['destination']}', {r['column']} FROM {n['table']} WHERE {r['column']} IS NOT NULL")
        for r in self.mapping["junction"]:
            parts.append(
                f"SELECT '{r['table']}:' || rowid, '{r['source']}', {r['source_column']}, "
                f"'{r['destination']}', {r['destination_column']} FROM {r['table']}")
        return "\nUNION ALL ".join(parts)

    def s15(self):
        rows = self.db.run(
            f"""WITH RECURSIVE e(rid, sl, sk, dl, dk) AS ({self.edge_union()}),
            walk(l, k, d, used) AS (
              SELECT dl, dk, 1, ',' || rid || ',' FROM e WHERE sl = 'Allergen' AND sk = 'peanut'
              UNION ALL SELECT sl, sk, 1, ',' || rid || ',' FROM e
                WHERE dl = 'Allergen' AND dk = 'peanut' AND NOT (sl = dl AND sk = dk)
              UNION ALL SELECT e.dl, e.dk, w.d + 1, w.used || e.rid || ',' FROM walk w
                JOIN e ON e.sl = w.l AND e.sk = w.k
                WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0
              UNION ALL SELECT e.sl, e.sk, w.d + 1, w.used || e.rid || ',' FROM walk w
                JOIN e ON e.dl = w.l AND e.dk = w.k AND NOT (e.sl = e.dl AND e.sk = e.dk)
                WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0)
            SELECT DISTINCT
              CASE w.l WHEN 'Person' THEN {PERSON_LABELS.format(p='p')} ELSE json_array(w.l) END,
              coalesce(p.name, a.name, m.text, f.object, t.name, s.title)
            FROM walk w
            LEFT JOIN person p ON w.l = 'Person' AND p.id = w.k
            LEFT JOIN message m ON w.l = 'Message' AND m.id = w.k
            LEFT JOIN fact f ON w.l = 'Fact' AND f.id = w.k
            LEFT JOIN allergen a ON w.l = 'Allergen' AND a.name = w.k
            LEFT JOIN tool t ON w.l = 'Tool' AND t.id = w.k
            LEFT JOIN session s ON w.l = 'Session' AND s.id = w.k""")
        return [[(json.loads(ls), what) for ls, what in rows]]

    def s16(self):
        self.db.run("UPDATE fact SET confidence = 'certain' WHERE id = 1")
        self.db.run("UPDATE fact SET confidence = '0.95' WHERE id = 2")

    def s17(self):
        return [self.db.run(
            "SELECT id FROM fact WHERE typeof(confidence) IN ('integer', 'real') AND confidence > 0.5")]

    def s18(self):
        for (edge,) in self.db.run(
            """SELECT r.id FROM person p JOIN allergic_to r ON r.person_id = p.id
               JOIN allergen a ON a.name = r.allergen_name WHERE p.name = 'Ada' AND a.name = 'peanut'"""):
            self.db.run("DELETE FROM allergic_to WHERE id = ?", [edge])

    def s19(self):
        for (message,) in self.db.run("SELECT id FROM message WHERE id = 10"):
            # Every mapped source that touches a Message, then the row itself.
            self.db.run("UPDATE fact SET source_id = NULL WHERE source_id = ?", [message])
            for table in ("message_tool", "mentions_person", "mentions_allergen", "mentions_tool"):
                self.db.run(f"DELETE FROM {table} WHERE message_id = ?", [message])
            self.db.run("DELETE FROM message WHERE id = ?", [message])

    def s20(self):
        for (person,) in self.db.run("SELECT id FROM person WHERE name = 'Ada'"):
            (connected,) = self.db.one(
                """SELECT EXISTS (SELECT 1 FROM message WHERE author_id = ?1)
                    OR EXISTS (SELECT 1 FROM fact WHERE subject_id = ?1)
                    OR EXISTS (SELECT 1 FROM allergic_to WHERE person_id = ?1)
                    OR EXISTS (SELECT 1 FROM prefers WHERE person_id = ?1)
                    OR EXISTS (SELECT 1 FROM mentions_person WHERE person_id = ?1)""", [person])
            if connected:
                raise CypherError("node still has relationships")
            self.db.run("DELETE FROM person WHERE id = ?", [person])

    # -- the graph that the mapping shows ---------------------------------------

    def graph(self):
        return mapped_graph(self.db, self.mapping)


def decode(column, value, spec):
    if value is None:
        return None
    if column in spec["bools"] and value in (0, 1):
        return bool(value)
    if column in spec["lists"]:
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    return value


def mapped_graph(db, mapping):
    """Nodes and relationships that a Cypher query sees, and the references that point nowhere."""
    nodes, edges, dangling = {}, [], []
    for label, spec in mapping["nodes"].items():
        names = db.columns(spec["table"])
        for row in db.peek(f"SELECT * FROM {q(spec['table'])}"):
            values = dict(zip(names, row))
            props = {c: decode(c, v, spec) for c, v in values.items() if c not in spec["hide"]}
            nodes[(label, values[spec["key"]])] = ({label}, props)
    for label, (table, parent) in mapping["sublabels"].items():
        for (key,) in db.peek(f"SELECT id FROM {q(table)}"):
            if (parent, key) in nodes:
                nodes[(parent, key)][0].add(label)

    def add(type_, source, destination, props):
        if source in nodes and destination in nodes:
            edges.append((type_, source, destination, props))
        else:
            dangling.append((type_, source, destination))

    for r in mapping["fk"]:
        spec = mapping["nodes"][r["source"]]
        for key, other in db.peek(
            f"SELECT {q(spec['key'])}, {q(r['column'])} FROM {q(spec['table'])} "
            f"WHERE {q(r['column'])} IS NOT NULL"):
            add(r["type"], (r["source"], key), (r["destination"], other), {})
    for r in mapping["junction"]:
        names = db.columns(r["table"])
        for row in db.peek(f"SELECT * FROM {q(r['table'])}"):
            values = dict(zip(names, row))
            props = {
                c: decode(c, v, r)
                for c, v in values.items()
                if c not in ("id", r["source_column"], r["destination_column"])
            }
            add(r["type"], (r["source"], values[r["source_column"]]),
                (r["destination"], values[r["destination_column"]]), props)
    return nodes, edges, dangling


def user_seed(db):
    """The rows the user already has, written with plain SQL."""
    for sql in [
        "INSERT INTO person (id, name, city) VALUES (1, 'Ada', 'Utrecht'), (2, 'Bo', 'Delft')",
        """INSERT INTO session (id, title, started_at) VALUES
           (1, 'trip planning', '2026-11-01'), (2, 'health', '2026-11-20')""",
        """INSERT INTO message (id, seq, text, session_id, author_id) VALUES
           (1, 1, 'I live in Utrecht', 1, 1), (2, 2, 'Book a train', 1, 1), (3, 1, 'Hi', 2, 2)""",
        "INSERT INTO tool (id, name, version) VALUES (1, 'calendar', '1'), (2, 'search', '3')",
        """INSERT INTO fact (id, predicate, object, subject_id, source_id, superseded_by) VALUES
           (1, 'lives_in', 'Utrecht', 1, 1, NULL), (2, 'likes', 'trains', 1, 2, NULL),
           (4, 'lives_in', 'Leiden', 1, NULL, 1)""",
        "INSERT INTO message_tool (message_id, tool_id, ok) VALUES (2, 1, 1)",
    ]:
        db.run(sql)
