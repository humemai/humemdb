"""The same file seen from SQL: what a SQL user writes, and what plain SQL writes can break.

Each case starts from a fresh database after statements s01 to s12, so that the invented labels and
relationship types exist. "Plain SQL" means a connection that does not know the graph. SQLite
leaves foreign keys off on such a connection unless the program turns them on, so both are run.
Writes results/sqlside.json.

Run:  uv run --no-project --with 'apsw==3.54.1.0' python sqlside.py
"""

import json
from pathlib import Path

import apsw

from common import DB, SQLITE_VERSION, Refused, graph_difference, rows_form
from design_a import A
from design_b import B
from design_c import C, C2
from statements import STATEMENTS, first, one, seed

RESULTS = Path(__file__).resolve().parent / "results"
DESIGNS = [A, B, C, C2]


def built(cls, **options):
    design = cls(DB(), **options)
    design.setup()
    design.seed()
    model = seed()
    for statement in STATEMENTS[:12]:
        design.prepare(statement["key"])
        for _ in range(statement["times"]):
            statement["meaning"](model)
            design.db.transaction(getattr(design, statement["key"]))
    nodes, edges, dangling = design.graph()
    assert not graph_difference(model, nodes, edges) and not dangling, cls.name
    return design, model


# --- what a SQL user writes ---------------------------------------------------

FACTS_A = ["""SELECT f.predicate, f.object FROM fact f JOIN person p ON p.id = f.subject_id
WHERE p.name = 'Ada' AND f.superseded_by IS NULL"""]
FACTS_B = ["""SELECT f.props ->> 'predicate', f.props ->> 'object' FROM node p
JOIN node_label pl ON pl.node_id = p.id AND pl.label = 'Person'
JOIN edge a ON a.dst = p.id AND a.type = 'ABOUT'
JOIN node f ON f.id = a.src
WHERE p.props ->> 'name' = 'Ada'
  AND NOT EXISTS (SELECT 1 FROM edge s WHERE s.src = f.id AND s.type = 'SUPERSEDED_BY')"""]
ALLERGY = {
    "A": ["""SELECT p.name, a.allergen_name, a.severity
FROM allergic_to a JOIN person p ON p.id = a.person_id"""],
    "B": ["""SELECT p.props ->> 'name', a.props ->> 'name', e.props ->> 'severity'
FROM edge e JOIN node p ON p.id = e.src JOIN node a ON a.id = e.dst
WHERE e.type = 'ALLERGIC_TO'"""],
    "C": ["""SELECT p.name, a.name, e.severity FROM "ALLERGIC_TO" e
JOIN _node s ON s.nid = e.src AND s.tbl = 'person' JOIN person p ON p.id = s.key
JOIN _node d ON d.nid = e.dst AND d.tbl = 'Allergen' JOIN "Allergen" a ON a._id = d.key"""],
    "C2": ["""SELECT p.name, a.name, x.severity FROM _edge e JOIN "ALLERGIC_TO" x ON x.eid = e.eid
JOIN _node s ON s.nid = e.src AND s.tbl = 'person' JOIN person p ON p.id = s.key
JOIN _node d ON d.nid = e.dst AND d.tbl = 'Allergen' JOIN "Allergen" a ON a._id = d.key"""],
}
MESSAGE_A = ["""INSERT INTO message (id, seq, text, session_id, author_id)
VALUES (11, 2, 'See you', 2, 2)"""]
MESSAGE_B = [
    "INSERT INTO node (id, props) VALUES (1000, json_object('id', 11, 'seq', 2, 'text', 'See you'))",
    "INSERT INTO node_label (label, node_id) VALUES ('Message', 1000)",
    """INSERT INTO edge (type, src, dst) SELECT 'IN_SESSION', 1000, s.id FROM node s
JOIN node_label l ON l.node_id = s.id AND l.label = 'Session' WHERE s.props ->> 'id' = 2""",
    """INSERT INTO edge (type, src, dst) SELECT 'AUTHOR', 1000, p.id FROM node p
JOIN node_label l ON l.node_id = p.id AND l.label = 'Person' WHERE p.props ->> 'name' = 'Bo'""",
]
BO_ENDS = """FROM person p JOIN _node s ON s.tbl = 'person' AND s.key = p.id,
     "Allergen" a JOIN _node d ON d.tbl = 'Allergen' AND d.key = a._id
WHERE p.name = 'Bo' AND a.name = 'peanut'"""
ADD_ALLERGY = {
    "A": ["""INSERT INTO allergic_to (person_id, allergen_name, severity)
VALUES (2, 'peanut', 'low')"""],
    "B": ["""INSERT INTO edge (type, src, dst, props)
SELECT 'ALLERGIC_TO', p.id, a.id, json_object('severity', 'low')
FROM node p JOIN node_label pl ON pl.node_id = p.id AND pl.label = 'Person',
     node a JOIN node_label al ON al.node_id = a.id AND al.label = 'Allergen'
WHERE p.props ->> 'name' = 'Bo' AND a.props ->> 'name' = 'peanut'"""],
    "C": [f"""INSERT INTO "ALLERGIC_TO" (src, dst, severity) SELECT s.nid, d.nid, 'low' {BO_ENDS}"""],
    "C2": [f"""INSERT INTO _edge (type, src, dst) SELECT 'ALLERGIC_TO', s.nid, d.nid {BO_ENDS}""",
           """INSERT INTO "ALLERGIC_TO" (eid, severity) VALUES (last_insert_rowid(), 'low')"""],
}


def model_message(g):
    m = g.node(["Message"], id=11, seq=2, text="See you")
    g.rel("IN_SESSION", m, one(g, "Session", id=2))
    g.rel("AUTHOR", m, one(g, "Person", name="Bo"))


def model_allergy(g):
    g.rel("ALLERGIC_TO", one(g, "Person", name="Bo"), one(g, "Allergen", name="peanut"), severity="low")


def tasks():
    expected = {
        "facts": [("likes", "trains"), ("lives_in", "Delft")],
        "allergy": [("Ada", "peanut", "high")],
    }
    sql = {
        "facts": {"A": FACTS_A, "B": FACTS_B, "C": FACTS_A, "C2": FACTS_A},
        "allergy": ALLERGY,
        "message": {"A": MESSAGE_A, "B": MESSAGE_B, "C": MESSAGE_A, "C2": MESSAGE_A},
        "add_allergy": ADD_ALLERGY,
    }
    writes = {"message": model_message, "add_allergy": model_allergy}
    out = {}
    for task, per_design in sql.items():
        out[task] = {}
        for cls in DESIGNS:
            design, model = built(cls)
            design.db.log = log = []
            rows = []
            for statement in per_design[cls.name]:
                rows = design.db.run(statement)
            design.db.log = None
            if task in writes:
                writes[task](model)
                nodes, edges, dangling = design.graph()
                correct = not graph_difference(model, nodes, edges) and not dangling
            else:
                correct = rows_form(rows, False) == rows_form(expected[task], False)
            out[task][cls.name] = {
                "sql": per_design[cls.name], "correct": correct, "statements": len(log),
                "loops": sum(x["loops"] for x in log), "vm_steps": sum(x["vm_steps"] for x in log),
            }
    return out


# --- what plain SQL writes can break ------------------------------------------


def names(nodes, node):
    if node not in nodes:
        return "nothing"
    return str(first(nodes[node][1], "name", "text", "object", "title", "full_name"))


def state(design):
    try:
        nodes, edges, dangling = design.graph()
    except apsw.Error as e:
        return {"unreadable": str(e)}
    ada = {i for i, (_, p) in nodes.items() if p.get("name") == "Ada"}
    return {
        "nodes": len(nodes), "relationships": len(edges), "dangling": len(dangling),
        "ada": sum(1 for e in edges if e[1] in ada or e[2] in ada),
        "named_ada": len(ada),
        "new_edges": sorted(f"{names(nodes, s)} -{t}-> {names(nodes, d)}" for t, s, d, _ in edges),
        "eve_labels": [sorted(ls) for ls, p in nodes.values() if p.get("name") == "Eve"],
        "allergy_props": [p for t, _, _, p in edges if t == "ALLERGIC_TO"],
    }


def same(sql):
    return {d.name: sql for d in DESIGNS}


def per(a, b, c, c2=None):
    return {"A": a, "B": b, "C": c, "C2": c2 or c}


ADA = "props ->> 'name' = 'Ada'"
CASES = [
    ("delete", "DELETE a person", per(
        ["DELETE FROM person WHERE name = 'Ada'"], [f"DELETE FROM node WHERE {ADA}"],
        ["DELETE FROM person WHERE name = 'Ada'"])),
    ("missing", "Add a relationship to a row that does not exist", per(
        ["INSERT INTO prefers (person_id, tool_id, times) VALUES (998, 999, 1)"],
        ["INSERT INTO edge (type, src, dst) VALUES ('PREFERS', 998, 999)"],
        ['INSERT INTO "PREFERS" (src, dst, times) VALUES (998, 999, 1)'],
        ["INSERT INTO _edge (type, src, dst) VALUES ('PREFERS', 998, 999)"])),
    ("replace", "INSERT OR REPLACE a person, same id", per(
        ["INSERT OR REPLACE INTO person (id, name, city) VALUES (1, 'Ada', 'Delft')"],
        [f"""INSERT OR REPLACE INTO node (id, props) SELECT id,
             json_object('id', 1, 'name', 'Ada', 'city', 'Delft') FROM node WHERE {ADA}"""],
        ["INSERT OR REPLACE INTO person (id, name, city) VALUES (1, 'Ada', 'Delft')"])),
    ("replace_name", "INSERT OR REPLACE a person by name, with a new id", per(
        ["INSERT OR REPLACE INTO person (id, name) VALUES (7, 'Ada')"], None,
        ["INSERT OR REPLACE INTO person (id, name) VALUES (7, 'Ada')"])),
    ("rekey", "Change the key of a person", per(
        ["UPDATE person SET id = 50 WHERE name = 'Ada'"], [f"UPDATE node SET id = 500 WHERE {ADA}"],
        ["UPDATE person SET id = 50 WHERE name = 'Ada'"])),
    ("same_name", "Add a second person named Ada", per(
        ["INSERT INTO person (name) VALUES ('Ada')"],
        ["INSERT INTO node (id, props) VALUES (900, json_object('name', 'Ada'))",
         "INSERT INTO node_label (label, node_id) VALUES ('Person', 900)"],
        ["INSERT INTO person (name) VALUES ('Ada')"])),
    ("same_allergen", "Add a second node of an invented label with the same name", per(
        ["INSERT INTO allergen (name) VALUES ('peanut')"],
        ["INSERT INTO node (id, props) VALUES (901, json_object('name', 'peanut'))",
         "INSERT INTO node_label (label, node_id) VALUES ('Allergen', 901)"],
        ['INSERT INTO "Allergen" (name) VALUES (\'peanut\')'])),
    ("reuse", "Delete the newest person (an Agent), then add Eve", per(
        ["DELETE FROM person WHERE id = 3", "INSERT INTO person (name) VALUES ('Eve')"],
        ["DELETE FROM node WHERE props ->> 'name' = 'Botty'",
         "INSERT INTO node (props) VALUES (json_object('name', 'Eve'))",
         "INSERT INTO node_label (label, node_id) VALUES ('Person', last_insert_rowid())"],
        ["DELETE FROM person WHERE id = 3", "INSERT INTO person (name) VALUES ('Eve')"])),
    ("own_id", "Link person 2 (Bo) to tool 1 (calendar) by the ids you know", per(
        ["INSERT INTO prefers (person_id, tool_id, times) VALUES (2, 1, 1)"],
        ["INSERT INTO edge (type, src, dst) VALUES ('PREFERS', 2, 1)"],
        ['INSERT INTO "PREFERS" (src, dst, times) VALUES (2, 1, 1)'],
        ["INSERT INTO _edge (type, src, dst) VALUES ('PREFERS', 2, 1)"])),
    ("flag", "Write the text 'yes' into a boolean", per(
        ["UPDATE allergic_to SET confirmed = 'yes'"],
        ["UPDATE edge SET props = json_set(props, '$.confirmed', 'yes') WHERE type = 'ALLERGIC_TO'"],
        ['UPDATE "ALLERGIC_TO" SET confirmed = \'yes\''])),
    ("broken", "Write text that is not JSON where a list is stored", per(
        ["UPDATE allergic_to SET tags = 'food'"],
        ["UPDATE edge SET props = '{\"tags\": ' WHERE type = 'ALLERGIC_TO'"],
        ['UPDATE "ALLERGIC_TO" SET tags = \'food\''])),
    ("rename_property", "Rename the column or key `name` of people", per(
        ["ALTER TABLE person RENAME COLUMN name TO full_name"],
        ["""UPDATE node SET props = json_set(json_remove(props, '$.name'), '$.full_name', props ->> 'name')
            WHERE id IN (SELECT node_id FROM node_label WHERE label = 'Person')"""],
        ["ALTER TABLE person RENAME COLUMN name TO full_name"])),
    ("rename_table", "Rename the table `person`, then add a person", per(
        ["ALTER TABLE person RENAME TO people", "INSERT INTO people (name) VALUES ('Zed')"], None,
        ["ALTER TABLE person RENAME TO people", "INSERT INTO people (name) VALUES ('Zed')"])),
    ("drop_type", "Remove one relationship type, then do unrelated work", per(
        ["DROP TABLE allergic_to", "DELETE FROM tool WHERE id = 2",
         "ALTER TABLE session RENAME COLUMN title TO heading"],
        ["DELETE FROM edge WHERE type = 'ALLERGIC_TO'",
         "DELETE FROM node WHERE props ->> 'name' = 'search'"],
        ['DROP TABLE "ALLERGIC_TO"', "DELETE FROM tool WHERE id = 2",
         "ALTER TABLE session RENAME COLUMN title TO heading"])),
]


def attempt(cls, case, sql, foreign_keys, **options):
    design, _ = built(cls, **options)
    before = state(design)
    design.db.con.execute(f"PRAGMA foreign_keys = {'ON' if foreign_keys else 'OFF'}")
    steps = []
    for statement in sql:
        try:
            design.db.con.execute(statement)
            steps.append({"sql": " ".join(statement.split()), "error": None})
        except apsw.Error as e:
            steps.append({"sql": " ".join(statement.split()), "error": str(e)})
    after = state(design)
    if "new_edges" in after:
        old = list(before["new_edges"])
        new = []
        for edge in after["new_edges"]:
            old.remove(edge) if edge in old else new.append(edge)
        after["new_edges"] = new
    before.pop("new_edges", None)
    design.db.con.execute("PRAGMA foreign_keys = ON")
    query = None
    if case.startswith("rename"):
        try:
            query = {"rows": len(design.db.transaction(design.s12)[0]), "error": None}
        except apsw.Error as e:
            query = {"rows": None, "error": str(e)}
    return {"steps": steps, "before": before, "after": after, "current_facts_query": query}


def breakage():
    out = {}
    for key, title, per_design in CASES:
        out[key] = {"title": title, "runs": {}}
        for cls in DESIGNS:
            if per_design[cls.name] is None:
                continue
            for foreign_keys in (False, True):
                label = f"{cls.name} fk={'on' if foreign_keys else 'off'}"
                out[key]["runs"][label] = attempt(cls, key, per_design[cls.name], foreign_keys)
        if key == "replace":
            out[key]["runs"]["C naive trigger fk=off"] = attempt(
                C, key, per_design["C"], False, naive_registry=True)
    return out


# --- names that a model invents -----------------------------------------------


def outcome(design, work):
    try:
        design.db.transaction(work)
        return "accepted"
    except (Refused, apsw.Error) as e:
        return f"refused: {e}"


def naming():
    """The same invented names, as each design would have to store them."""
    cases = {
        "types_by_case": "relationship types LIKES and Likes",
        "label_by_case": "label PERSON beside Person",
        "label_and_type": "a label Prefers beside the type PREFERS",
        "property_by_case": "property Name beside name",
        "property_src": "a relationship property called src",
        "reserved_prefix": "label sqlite_notes",
        "hostile": 'type x\'"; DROP TABLE person; --',
        "two_kinds": "boolean property `confirmed` set to the text 'maybe'",
    }
    hostile = "x'\"; DROP TABLE person; --"
    out = {k: {"title": v, "runs": {}} for k, v in cases.items()}
    # Design A is not run: its names live in the mapping, so the user picks any table and column
    # name and declares the Cypher name as an alias.
    for cls in (B, C, C2):
        for key in cases:
            design, _ = built(cls)
            db = design.db
            if cls is B:
                def work(key=key, design=design):
                    node = design.create_node(
                        [{"label_by_case": "PERSON", "label_and_type": "Prefers",
                          "reserved_prefix": "sqlite_notes"}.get(key, "Note")],
                        {"name": "a", "Name": "b"} if key == "property_by_case" else {})
                    types = {"types_by_case": ["LIKES", "Likes"], "hostile": [hostile]}.get(key, [])
                    props = {"property_src": {"src": "web"}, "two_kinds": {"confirmed": "maybe"}}.get(key, {})
                    for type_ in types or (["CITES"] if props else []):
                        design.db.run("INSERT INTO edge (type, src, dst, props) VALUES (?, ?, ?, ?)",
                                      [type_, node, node, json.dumps(props)])
            else:
                def work(key=key, design=design):
                    if key == "types_by_case":
                        design.ensure_type("LIKES", {})
                        design.ensure_type("Likes", {})
                    elif key == "label_by_case":
                        design.ensure_label("PERSON", {})
                    elif key == "label_and_type":
                        design.ensure_label("Prefers", {})
                    elif key == "property_by_case":
                        design.ensure_label("Allergen", {"Name": "b"})
                    elif key == "property_src":
                        design.ensure_type("CITES", {"src": "web"})
                    elif key == "reserved_prefix":
                        design.ensure_label("sqlite_notes", {})
                    elif key == "hostile":
                        design.ensure_type(hostile, {})
                    else:
                        design.ensure_type("ALLERGIC_TO", {"confirmed": "maybe"})
            result = outcome(design, work)
            people = db.peek("SELECT count(*) FROM sqlite_schema WHERE name = 'person'")[0][0]
            assert people == (0 if cls is B else 1), (cls.name, key)
            out[key]["runs"][cls.name] = result
    # A statement that fails after it has changed the schema leaves nothing behind.
    design, _ = built(C)
    before = design.db.peek("SELECT count(*) FROM sqlite_schema")[0][0]

    def failing():
        design.ensure_label("Ghost", {"name": ""}, index=["name"])
        raise Refused("the statement fails after its schema change")

    outcome(design, failing)
    after = design.db.peek("SELECT count(*) FROM sqlite_schema")[0][0]
    return {"cases": out, "rollback": {"objects_before": before, "objects_after": after}}


# --- two traps for a SQL user ---------------------------------------------------


def traps():
    """A numeric filter without a type test, and an expression index written another way."""
    mapped = "SELECT id FROM fact WHERE confidence > 0.5 ORDER BY id"
    generic = """SELECT f.props ->> 'id' FROM node f JOIN node_label l ON l.node_id = f.id AND l.label = 'Fact'
WHERE f.props ->> 'confidence' > 0.5 ORDER BY 1"""
    out = {"numeric_filter": {}, "expected": [3]}
    for cls in DESIGNS:
        design, _ = built(cls)
        for statement in STATEMENTS[12:16]:  # s13 to s16: s16 stores the two texts
            design.prepare(statement["key"])
            design.db.transaction(getattr(design, statement["key"]))
        sql = generic if cls is B else mapped
        out["numeric_filter"][cls.name] = {"sql": sql, "ids": [r[0] for r in design.db.run(sql)]}
    design = B(DB())
    design.setup()
    unique = """CREATE UNIQUE INDEX person_name ON node(props ->> 'name') WHERE EXISTS
        (SELECT 1 FROM node_label WHERE node_id = node.id AND label = 'Person')"""
    try:
        design.db.run(unique)
        out["unique_per_label"] = "accepted"
    except apsw.Error as e:
        out["unique_per_label"] = str(e)
    design.db.con.execute("BEGIN")
    for i in range(10_000):
        design.create_node(["Person"], {"name": f"n{i}"})
    design.db.con.execute("COMMIT")
    for key, expression in [("same_expression", "props ->> 'name'"),
                            ("json_extract", "json_extract(props, '$.name')")]:
        design.db.log = log = []
        design.db.run(f"SELECT id FROM node WHERE {expression} = 'n7000'")
        design.db.log = None
        plan = [r[3] for r in design.db.peek(f"EXPLAIN QUERY PLAN SELECT id FROM node WHERE {expression} = 'n7000'")]
        out[key] = {"expression": expression, "vm_steps": log[0]["vm_steps"], "plan": plan}
    return out


def main():
    result = {"sqlite": SQLITE_VERSION, "tasks": tasks(), "breakage": breakage(), "naming": naming(),
              "traps": traps()}
    print(json.dumps(result["traps"]))
    (RESULTS / "sqlside.json").write_text(json.dumps(result, indent=1) + "\n")
    for task, runs in result["tasks"].items():
        print(task, {d: (r["correct"], r["statements"], r["loops"], r["vm_steps"]) for d, r in runs.items()})
    for key, case in result["breakage"].items():
        print("==", key)
        for label, run in case["runs"].items():
            errors = [s["error"] for s in run["steps"] if s["error"]]
            a, b = run["after"], run["before"]
            short = a if "unreadable" in a else {
                "n": f"{b['nodes']}>{a['nodes']}", "r": f"{b['relationships']}>{a['relationships']}",
                "dang": a["dangling"], "ada": f"{b['ada']}>{a['ada']}", "Ada#": a["named_ada"],
                "new": a["new_edges"] if key in ("own_id", "missing") else "",
                "eve": a["eve_labels"] or "", "al": a["allergy_props"] if key in ("flag", "broken") else ""}
            print("  ", label, errors, short, run["current_facts_query"] or "")
    for key, case in result["naming"]["cases"].items():
        print(key, {d: r[:90] for d, r in case["runs"].items()})
    print(result["naming"]["rollback"])


if __name__ == "__main__":
    main()
