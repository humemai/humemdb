"""Fixtures for the gaps of repair2.py and score.py found in review (#515). Run from this folder: uv run python build-check/check_repair2.py"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from repair2 import DB, isfull  # noqa: E402
from score import score_constraints, score_graphtype, stmts  # noqa: E402

NODE = "CREATE NODE TABLE P(id INT64, name STRING, PRIMARY KEY (id))"


def run(*ss, v="B"):
    db = DB(v)
    return db, [db.run(s) for s in ss]


# a type outside the list is refused, not a KeyError
for ty in ("LOCAL TIME", "ZONED TIME", "DURATION", "POINT"):
    _, o = run(f"CREATE CONSTRAINT FOR (n:P) REQUIRE n.d IS :: {ty}")
    assert o[0][0] is False and "not supported" in o[0][1], ty
    _, o = run(f"CREATE CONSTRAINT FOR ()-[r:R]-() REQUIRE r.d IS :: {ty}")
    assert o[0][0] is False, ty

# IF NOT EXISTS on a declared table is accepted and changes nothing; a plain duplicate is refused
db, o = run(NODE, NODE.replace("TABLE", "TABLE IF NOT EXISTS"), NODE)
assert [x[0] for x in o] == [True, True, False]
before = db.declared()
db, o = run("CREATE NODE TABLE P(id INT64, PRIMARY KEY (id))", "CREATE REL TABLE R(FROM P TO P)",
            "CREATE REL TABLE IF NOT EXISTS R(FROM P TO P)", "CREATE REL TABLE R(FROM P TO P)")
assert [x[0] for x in o] == [True, True, True, False]

# a conflicting type is refused and the state is unchanged (node, relationship, and an undeclared label)
db, o = run(NODE, "CREATE CONSTRAINT FOR (n:P) REQUIRE n.name IS :: INTEGER")
assert o[1][0] is False and db.nodes["P"]["cols"]["name"] == "STRING"
db, o = run(NODE, "CREATE CONSTRAINT FOR (n:P) REQUIRE n.name IS :: STRING")
assert o[1][0] is True
db, o = run(NODE, "CREATE REL TABLE R(FROM P TO P, w INT64)", "CREATE CONSTRAINT FOR ()-[r:R]-() REQUIRE r.w IS :: STRING")
assert o[2][0] is False and db.rels["R"]["cols"]["w"] == "INT64"
db, o = run("CREATE CONSTRAINT FOR (n:Q) REQUIRE n.a IS :: STRING")
assert o[0][0] is True and db.nodes["Q"]["cols"]["a"] == "STRING"

# a second IS UNIQUE keeps its key beside the table key, as a group
db, _ = run("CREATE CONSTRAINT FOR (n:P) REQUIRE n.id IS UNIQUE", "CREATE CONSTRAINT FOR (n:P) REQUIRE n.email IS UNIQUE",
            "CREATE CONSTRAINT FOR (n:P) REQUIRE (n.a, n.b) IS UNIQUE")
assert db.nodes["P"]["pk"] == {"id"}
assert db.key_groups("P") == [frozenset({"id"}), frozenset({"email"}), frozenset({"a", "b"})]
# the task key counts when it is a later key
import tasks  # noqa: E402

tasks.TASKS["_k"] = {"text": "", "nodes": {"Tag": {"props": {"label": "str"}, "key": ["label"]}}, "rels": {}}
db, _ = run("CREATE CONSTRAINT FOR (n:Tag) REQUIRE n.other IS UNIQUE", "CREATE CONSTRAINT FOR (n:Tag) REQUIRE n.label IS UNIQUE")
assert frozenset(["label"]) in db.key_groups("Tag") and db.nodes["Tag"]["pk"] == {"other"}

# a composite unique key does not credit the task key id
tasks.TASKS["_c"] = {"text": "", "nodes": {"P": {"props": {"id": "int", "name": "str"}, "key": ["id"]}}, "rels": {"R": ("P", "P", {})}}
import score  # noqa: E402

score.TASKS = tasks.TASKS
base = ["CREATE CONSTRAINT FOR (p:P) REQUIRE p.id IS :: INTEGER", "CREATE CONSTRAINT FOR (p:P) REQUIRE p.name IS :: STRING"]
assert score_constraints("_c", base + ["CREATE CONSTRAINT FOR (p:P) REQUIRE (p.id, p.name) IS UNIQUE"])[2] is False
assert score_constraints("_c", base + ["CREATE CONSTRAINT FOR (p:P) REQUIRE p.id IS UNIQUE"])[2] is True
assert score_constraints("_c", base + ["CREATE CONSTRAINT FOR (p:P) REQUIRE (p.id, p.name) IS UNIQUE", "CREATE CONSTRAINT FOR (p:P) REQUIRE p.id IS UNIQUE"])[2] is True
gt = "CREATE GRAPH TYPE g AS { (p:P => {id :: INTEGER, name :: STRING}) REQUIRE (p.id, p.name) IS KEY }"
assert score_graphtype("_c", [gt])[2] is False
assert score_graphtype("_c", [gt.replace("REQUIRE (p.id, p.name) IS KEY", "REQUIRE (p.id) IS KEY")])[2] is True
print("repair2 ok")

# typed means the declared type fits the task's data (#515): a name typed STRING for an integer does not count
from score import score_ladybug  # noqa: E402

ok = ["CREATE NODE TABLE P(id INT64, name STRING, PRIMARY KEY (id))", "CREATE REL TABLE R(FROM P TO P)"]
bad = ["CREATE NODE TABLE P(id STRING, name STRING, PRIMARY KEY (id))", "CREATE REL TABLE R(FROM P TO P)"]
assert score_ladybug("_c", ok)[1] == 1.0
assert score_ladybug("_c", bad)[1] == 0.5
tasks.TASKS["_d"] = {"text": "", "nodes": {"P": {"props": {"id": "int", "at": "date", "w": "float"}, "key": ["id"]}}, "rels": {}}
assert score_ladybug("_d", ["CREATE NODE TABLE P(id INT64, at TIMESTAMP, w INT64, PRIMARY KEY (id))", "CREATE REL TABLE R(FROM P TO P)"])[1] == 2 / 3
assert score_ladybug("_d", ["CREATE NODE TABLE P(id INT64, at INT64, w DOUBLE, PRIMARY KEY (id))", "CREATE REL TABLE R(FROM P TO P)"])[1] == 1.0
print("typed ok")

# equivalent spellings are not a conflict; an integer of any size is a date epoch
db, o = run("CREATE NODE TABLE P(id INTEGER, PRIMARY KEY (id))", "CREATE CONSTRAINT FOR (n:P) REQUIRE n.id IS :: INTEGER")
assert o[1][0] is True
db, o = run(NODE, "CREATE REL TABLE R(FROM P TO P, w BOOLEAN)", "CREATE CONSTRAINT FOR ()-[r:R]-() REQUIRE r.w IS :: BOOLEAN")
assert o[2][0] is True
assert score_ladybug("_d", ["CREATE NODE TABLE P(id INT64, at INT16, w DOUBLE, PRIMARY KEY (id))", "CREATE REL TABLE R(FROM P TO P)"])[1] == 1.0
print("spellings ok")
