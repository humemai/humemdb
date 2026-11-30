"""Design B: generic node and relationship tables with JSON properties.

Four objects hold any graph. No statement changes the schema. The triggers are the part of the
design that protects it from writes made with plain SQL, on any connection.
"""

import json

from common import CypherError
from statements import seed

PROPS = "TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(props) AND json_type(props) = 'object')"

TABLES = [
    f"CREATE TABLE node (id INTEGER PRIMARY KEY, props {PROPS})",
    """CREATE TABLE node_label (label TEXT NOT NULL, node_id INTEGER NOT NULL REFERENCES node(id),
       PRIMARY KEY (label, node_id)) WITHOUT ROWID""",
    "CREATE INDEX node_label_node ON node_label(node_id)",
    f"""CREATE TABLE edge (id INTEGER PRIMARY KEY, type TEXT NOT NULL,
        src INTEGER NOT NULL REFERENCES node(id), dst INTEGER NOT NULL REFERENCES node(id),
        props {PROPS})""",
    "CREATE INDEX edge_src ON edge(src, type)",
    "CREATE INDEX edge_dst ON edge(dst, type)",
    # Expression indexes. A query uses one only when it writes the same expression.
    "CREATE INDEX node_name ON node(props ->> 'name')",
    "CREATE INDEX node_key ON node(props ->> 'id')",
]
GUARDS = [
    """CREATE TRIGGER node_deleted AFTER DELETE ON node BEGIN
       DELETE FROM edge WHERE src = OLD.id OR dst = OLD.id;
       DELETE FROM node_label WHERE node_id = OLD.id; END""",
    """CREATE TRIGGER edge_ends BEFORE INSERT ON edge
       WHEN NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.src)
         OR NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.dst)
       BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END""",
    """CREATE TRIGGER edge_moved BEFORE UPDATE OF src, dst ON edge
       WHEN NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.src)
         OR NOT EXISTS (SELECT 1 FROM node WHERE id = NEW.dst)
       BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END""",
    """CREATE TRIGGER node_id_fixed BEFORE UPDATE OF id ON node WHEN NEW.id <> OLD.id
       BEGIN SELECT RAISE(ABORT, 'the id is the identity of a node'); END""",
]

LABELS = "(SELECT json_group_array(label) FROM node_label WHERE node_id = {n}.id)"


def labelled(alias, label):
    """Join that keeps only nodes of one label."""
    return f"JOIN node_label l_{alias} ON l_{alias}.node_id = {alias}.id AND l_{alias}.label = '{label}'"


class B:
    name = "B"
    user_foreign_keys = True

    def __init__(self, db):
        self.db = db

    def setup(self):
        for sql in TABLES + GUARDS:
            self.db.run(sql)

    def seed(self):
        """The same memory as in the other designs, as rows of the generic tables."""
        g, ids = seed(), {}
        for key, (labels, props) in g.nodes.items():
            ids[key] = self.create_node(sorted(labels), props)
        for type_, source, destination, props in g.edges.values():
            self.db.run("INSERT INTO edge (type, src, dst, props) VALUES (?, ?, ?, ?)",
                        [type_, ids[source], ids[destination], json.dumps(props)])

    def prepare(self, key):
        return 0

    def create_node(self, labels, props):
        (node,) = self.db.one("INSERT INTO node (props) VALUES (?) RETURNING id", [json.dumps(props)])
        values = ", ".join("(?, ?)" for _ in labels)
        self.db.run(f"INSERT INTO node_label (label, node_id) VALUES {values}",
                    [x for label in labels for x in (label, node)])
        return node

    def find(self, label, key, value):
        return self.db.run(
            f"SELECT n.id FROM node n {labelled('n', label)} WHERE n.props ->> '{key}' = ?", [value])

    def s01(self):
        found = self.find("Person", "name", "Ada")
        for (node,) in found:
            self.db.run("UPDATE node SET props = json_set(props, '$.last_seen', '2026-11-30') WHERE id = ?",
                        [node])
        if not found:
            self.create_node(["Person"], {"name": "Ada", "id": 9})

    def s02(self):
        if not self.find("Allergen", "name", "peanut"):
            self.create_node(["Allergen"], {"name": "peanut"})

    def s03(self):
        for session, person in self.db.run(
            f"""SELECT s.id, p.id FROM node s {labelled('s', 'Session')}, node p {labelled('p', 'Person')}
                WHERE s.props ->> 'id' = 2 AND p.props ->> 'name' = 'Ada'"""):
            m = self.create_node(["Message"], {
                "id": 10, "seq": 2, "text": "I moved to Delft and I am allergic to peanuts"})
            self.db.run(
                "INSERT INTO edge (type, src, dst) VALUES ('IN_SESSION', ?1, ?2), ('AUTHOR', ?1, ?3)",
                [m, session, person])

    def s04(self):
        for message, person in self.db.run(
            f"""SELECT m.id, p.id FROM node m {labelled('m', 'Message')}, node p {labelled('p', 'Person')}
                WHERE m.props ->> 'id' = 10 AND p.props ->> 'name' = 'Ada'"""):
            f = self.create_node(["Fact"], {
                "id": 3, "predicate": "lives_in", "object": "Delft", "confidence": 0.9})
            self.db.run("INSERT INTO edge (type, src, dst) VALUES ('ABOUT', ?1, ?2), ('SOURCE', ?1, ?3)",
                        [f, person, message])

    def s05(self):
        matches = self.db.run(
            f"""SELECT old.id, new.id FROM node old {labelled('old', 'Fact')}
                JOIN edge a ON a.src = old.id AND a.type = 'ABOUT'
                JOIN node p ON p.id = a.dst {labelled('p', 'Person')},
                node new {labelled('new', 'Fact')}
                WHERE old.props ->> 'predicate' = 'lives_in' AND p.props ->> 'name' = 'Ada'
                  AND new.props ->> 'id' = 3 AND old.props ->> 'id' <> 3
                  AND NOT EXISTS (SELECT 1 FROM edge s WHERE s.src = old.id AND s.type = 'SUPERSEDED_BY')""")
        for old, new in matches:
            self.db.run("INSERT INTO edge (type, src, dst) VALUES ('SUPERSEDED_BY', ?, ?)", [old, new])
        for old, _ in matches:
            self.db.run("UPDATE node SET props = json_set(props, '$.valid_to', '2026-11-30') WHERE id = ?",
                        [old])

    def s06(self):
        for person, allergen in self.db.run(
            f"""SELECT p.id, a.id FROM node p {labelled('p', 'Person')}, node a {labelled('a', 'Allergen')}
                WHERE p.props ->> 'name' = 'Ada' AND a.props ->> 'name' = 'peanut'"""):
            self.db.run(
                """INSERT INTO edge (type, src, dst, props) VALUES ('ALLERGIC_TO', ?, ?, json_object(
                   'severity', 'high', 'confirmed', json('true'), 'tags', json_array('food', 'epipen')))""",
                [person, allergen])

    def s07(self):
        for m, p, a, t in self.db.run(
            f"""SELECT m.id, p.id, a.id, t.id FROM node m {labelled('m', 'Message')},
                node p {labelled('p', 'Person')}, node a {labelled('a', 'Allergen')},
                node t {labelled('t', 'Tool')}
                WHERE m.props ->> 'id' = 10 AND p.props ->> 'name' = 'Ada'
                  AND a.props ->> 'name' = 'peanut' AND t.props ->> 'name' = 'calendar'"""):
            self.db.run(
                """INSERT INTO edge (type, src, dst, props) VALUES ('MENTIONS', ?1, ?2, '{}'),
                   ('MENTIONS', ?1, ?3, json_object('span', 'peanuts')), ('MENTIONS', ?1, ?4, '{}')""",
                [m, p, a, t])

    def s08(self):
        for person, tool, found in self.db.run(
            f"""SELECT p.id, t.id, r.id FROM node p {labelled('p', 'Person')}
                JOIN node t {labelled('t', 'Tool')}
                LEFT JOIN edge r ON r.src = p.id AND r.dst = t.id AND r.type = 'PREFERS'
                WHERE p.props ->> 'name' = 'Ada' AND t.props ->> 'name' = 'calendar'"""):
            if found is None:
                self.db.run("""INSERT INTO edge (type, src, dst, props)
                               VALUES ('PREFERS', ?, ?, json_object('times', 1))""", [person, tool])
            else:
                self.db.run("""UPDATE edge SET props = json_set(props, '$.times', (props ->> 'times') + 1)
                               WHERE id = ?""", [found])

    def s09(self):
        self.create_node(["Person", "Agent"], {"id": 3, "name": "Botty"})
        for (person,) in self.find("Person", "name", "Ada"):
            self.db.run("INSERT OR IGNORE INTO node_label (label, node_id) VALUES ('Customer', ?)", [person])

    def s10(self):
        both = self.db.run(
            f"""SELECT n.props ->> 'name', {LABELS.format(n='n')} FROM node n
                {labelled('n', 'Person')} JOIN node_label c ON c.node_id = n.id AND c.label = 'Customer'""")
        agents = self.db.run(f"SELECT n.props ->> 'name' FROM node n {labelled('n', 'Agent')}")
        return [[(n, json.loads(ls)) for n, ls in both], agents]

    def s11(self):
        for (person,) in self.find("Person", "name", "Ada"):
            self.db.run(
                """UPDATE node SET props = json_patch(props,
                   '{"city": "Delft", "pronouns": "she", "last_seen": null}') WHERE id = ?""", [person])

    def s12(self):
        return [self.db.run(
            f"""SELECT f.props ->> 'predicate', f.props ->> 'object'
                FROM node p {labelled('p', 'Person')}
                JOIN edge a ON a.dst = p.id AND a.type = 'ABOUT'
                JOIN node f ON f.id = a.src {labelled('f', 'Fact')}
                WHERE p.props ->> 'name' = 'Ada'
                  AND NOT EXISTS (SELECT 1 FROM edge s WHERE s.src = f.id AND s.type = 'SUPERSEDED_BY')
                ORDER BY 1, 2""")]

    def s13(self):
        what = "coalesce(x.props ->> 'name', x.props ->> 'object', x.props ->> 'text')"
        rows = self.db.run(
            f"""WITH p AS (SELECT n.id FROM node n {labelled('n', 'Person')} WHERE n.props ->> 'name' = 'Ada')
                SELECT e.type, {LABELS.format(n='x')}, {what}
                  FROM p JOIN edge e ON e.src = p.id JOIN node x ON x.id = e.dst
                UNION ALL SELECT e.type, {LABELS.format(n='x')}, {what}
                  FROM p JOIN edge e ON e.dst = p.id AND e.src <> e.dst JOIN node x ON x.id = e.src""")
        return [[(t, json.loads(ls), w) for t, ls, w in rows]]

    def s14(self):
        return [self.db.run(
            f"""WITH RECURSIVE walk(n, d, used) AS (
                  SELECT e.dst, 1, ',' || e.id || ',' FROM node f {labelled('f', 'Fact')}
                    JOIN edge e ON e.src = f.id AND e.type = 'SUPERSEDED_BY' WHERE f.props ->> 'id' = 4
                  UNION ALL SELECT e.dst, w.d + 1, w.used || e.id || ',' FROM walk w
                    JOIN edge e ON e.src = w.n AND e.type = 'SUPERSEDED_BY'
                    WHERE w.d < 5 AND instr(w.used, ',' || e.id || ',') = 0)
                SELECT g.props ->> 'id', g.props ->> 'object' FROM walk w JOIN node g ON g.id = w.n""")]

    def s15(self):
        rows = self.db.run(
            f"""WITH RECURSIVE start(n) AS (
                  SELECT n.id FROM node n {labelled('n', 'Allergen')} WHERE n.props ->> 'name' = 'peanut'),
                walk(n, d, used) AS (
                  SELECT e.dst, 1, ',' || e.id || ',' FROM start JOIN edge e ON e.src = start.n
                  UNION ALL SELECT e.src, 1, ',' || e.id || ',' FROM start
                    JOIN edge e ON e.dst = start.n AND e.src <> e.dst
                  UNION ALL SELECT e.dst, w.d + 1, w.used || e.id || ',' FROM walk w
                    JOIN edge e ON e.src = w.n WHERE w.d < 3 AND instr(w.used, ',' || e.id || ',') = 0
                  UNION ALL SELECT e.src, w.d + 1, w.used || e.id || ',' FROM walk w
                    JOIN edge e ON e.dst = w.n AND e.src <> e.dst
                    WHERE w.d < 3 AND instr(w.used, ',' || e.id || ',') = 0)
                SELECT DISTINCT {LABELS.format(n='x')}, coalesce(x.props ->> 'name',
                  x.props ->> 'object', x.props ->> 'text', x.props ->> 'title')
                FROM walk JOIN node x ON x.id = walk.n""")
        return [[(json.loads(ls), what) for ls, what in rows]]

    def s16(self):
        for a, b in self.db.run(
            f"""SELECT a.id, b.id FROM node a {labelled('a', 'Fact')}, node b {labelled('b', 'Fact')}
                WHERE a.props ->> 'id' = 1 AND b.props ->> 'id' = 2"""):
            self.db.run("UPDATE node SET props = json_set(props, '$.confidence', 'certain') WHERE id = ?", [a])
            self.db.run("UPDATE node SET props = json_set(props, '$.confidence', '0.95') WHERE id = ?", [b])

    def s17(self):
        return [self.db.run(
            f"""SELECT f.props ->> 'id' FROM node f {labelled('f', 'Fact')}
                WHERE json_type(f.props, '$.confidence') IN ('integer', 'real')
                  AND f.props ->> 'confidence' > 0.5""")]

    def s18(self):
        for (edge,) in self.db.run(
            f"""SELECT r.id FROM node p {labelled('p', 'Person')}
                JOIN edge r ON r.src = p.id AND r.type = 'ALLERGIC_TO'
                JOIN node a ON a.id = r.dst {labelled('a', 'Allergen')}
                WHERE p.props ->> 'name' = 'Ada' AND a.props ->> 'name' = 'peanut'"""):
            self.db.run("DELETE FROM edge WHERE id = ?", [edge])

    def s19(self):
        for (message,) in self.find("Message", "id", 10):
            self.db.run("DELETE FROM node WHERE id = ?", [message])  # the trigger removes the rest

    def s20(self):
        for (person,) in self.find("Person", "name", "Ada"):
            (connected,) = self.db.one(
                "SELECT EXISTS (SELECT 1 FROM edge WHERE src = ?1 OR dst = ?1)", [person])
            if connected:
                raise CypherError("node still has relationships")
            self.db.run("DELETE FROM node WHERE id = ?", [person])

    def graph(self):
        db = self.db
        nodes = {i: (set(), json.loads(p)) for i, p in db.peek("SELECT id, props FROM node")}
        for label, node in db.peek("SELECT label, node_id FROM node_label"):
            if node in nodes:
                nodes[node][0].add(label)
        edges, dangling = [], []
        for type_, source, destination, props in db.peek("SELECT type, src, dst, props FROM edge"):
            if source in nodes and destination in nodes:
                edges.append((type_, source, destination, json.loads(props)))
            else:
                dangling.append((type_, source, destination))
        return nodes, edges, dangling
