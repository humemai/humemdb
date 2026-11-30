"""Run the twenty statements on every design and compare each result with the in-memory graph.

Writes results/statements.json (counts and checks), results/compiled-*.sql (the SQL that ran,
statement by statement) and results/schema-*.sql (what a SQL user finds afterwards).

Run:  uv run --no-project --with 'apsw==3.54.1.0' python run.py
"""

import json
from pathlib import Path

import apsw

from common import DB, SQLITE_VERSION, CypherError, Refused, graph_difference, rows_form
from design_a import A
from design_b import B
from design_c import C, C2
from statements import STATEMENTS, seed

RESULTS = Path(__file__).resolve().parent / "results"


class AUntyped(A):
    """A, but the user adds the confidence column without a type."""

    name = "A-untyped"

    def prepare(self, key):
        if key == "s04":
            self.db.run("ALTER TABLE fact ADD COLUMN confidence")
            return 0
        return super().prepare(key)


DESIGNS = [A, AUntyped, B, C, C2]


def counts(log):
    return {
        "statements": sum(not x["ddl"] for x in log),
        "ddl": sum(x["ddl"] for x in log),
        "loops": sum(x["loops"] for x in log),
        "vm_steps": sum(x["vm_steps"] for x in log),
        "changed": sum(x["changed"] for x in log),
    }


def printable(entry):
    text = entry["sql"].rstrip(";") + ";"
    if entry["params"]:
        shown = json.dumps(entry["params"])
        text += f"  -- params {shown if len(shown) < 90 else shown[:87] + '...'}"
    return text


def check(db, design, model, expected, result, statement):
    problems = []
    if expected is not None:
        got = result or []
        if len(got) != len(expected):
            problems.append(f"{len(got)} result sets, expected {len(expected)}")
        for want, have in zip(expected, got):
            w = rows_form(want, statement["ordered"])
            h = rows_form(have, statement["ordered"])
            if w != h:
                problems.append(f"rows differ: expected {w}, got {h}")
    nodes, edges, dangling = design.graph()
    problems += graph_difference(model, nodes, edges)
    problems += [f"dangling relationship: {d}" for d in dangling]
    return problems


def run_design(cls, compiled=None):
    db = DB()
    design = cls(db)
    db.log = setup = []
    design.setup()
    db.log = None
    design.seed()
    model = seed()
    nodes, edges, dangling = design.graph()
    assert not graph_difference(model, nodes, edges) and not dangling, (
        cls.name, graph_difference(model, nodes, edges), dangling)
    out = {"setup": counts(setup), "statements": {}}
    script = [f"-- Design {cls.name}. SQLite {SQLITE_VERSION}. Written by run.py from the statements that ran.",
              "-- Every Cypher statement runs in one transaction. Catalog reads of a compiler are not shown.", ""]
    for statement in STATEMENTS:
        key = statement["key"]
        user = []
        db.log = user
        entries = design.prepare(key)
        db.log = None
        log, refused, problems, rows = [], None, [], 0
        expected, result = None, None
        for _ in range(statement["times"]):
            try:
                expected = statement["meaning"](model)
                wanted_error = False
            except CypherError:
                wanted_error = True
            db.log = log
            try:
                result = db.transaction(getattr(design, key))
                if wanted_error:
                    problems.append("expected an error, got none")
            except CypherError:
                if not wanted_error:
                    problems.append("unexpected Cypher error")
            except (Refused, apsw.Error) as e:
                refused = f"{type(e).__name__}: {e}"
            finally:
                db.log = None
        if refused is None:
            problems += check(db, design, model, expected, result, statement)
            rows = sum(len(r) for r in result) if result else 0
        words = statement["cypher"].split()
        out["statements"][key] = counts(log) | {
            "write": any(w in words for w in ("CREATE", "MERGE", "SET", "DELETE")),
            "cypher": statement["cypher"], "title": statement["title"],
            "user": counts(user), "mapping_entries": entries, "refused": refused,
            "problems": problems, "rows": rows,
        }
        if compiled is not None:
            compiled[key] = [(x["sql"], x["params"]) for x in log]
        script += [f"-- {key}  {statement['title']}"]
        script += ["--   " + line for line in statement["cypher"].split("\n")]
        if user:
            script += ["-- written by the user before the statement compiles:"]
            script += [printable(x) for x in user]
            script += ["-- compiled:"]
        script += [printable(x) for x in log] + [""]
    names = db.peek("SELECT type, name, sql FROM sqlite_schema ORDER BY rootpage = 0, type DESC, name")
    out["objects"] = {t: sum(1 for x in names if x[0] == t) for t in ("table", "index", "trigger", "view")}
    schema = [f"-- Design {cls.name} after the twenty statements.", ""]
    schema += [" ".join(sql.split()) + ";" for _, _, sql in names if sql]
    if cls is not AUntyped:  # the same SQL as A but for one column type
        (RESULTS / f"compiled-{cls.name}.sql").write_text("\n".join(script))
        (RESULTS / f"schema-{cls.name}.sql").write_text("\n".join(schema) + "\n")
    return out


def as_is(compiled):
    """Design A without the user's preparation: prepare its SQL on the tables of the start."""
    out = {}
    db = DB()
    A(db).setup()
    for statement in STATEMENTS:
        if not statement["needs"]:
            continue
        error = None
        for sql, params in compiled[statement["key"]]:
            try:
                db.peek("EXPLAIN " + sql, params)
            except apsw.Error as e:
                error = str(e)
                break
        out[statement["key"]] = {
            "needs": "; ".join(f"{kind} {what}" for kind, what in statement["needs"]), "sqlite": error}
    return out


def main():
    RESULTS.mkdir(exist_ok=True)
    compiled = {}
    designs = {cls.name: run_design(cls, compiled if cls is A else None) for cls in DESIGNS}
    result = {"sqlite": SQLITE_VERSION, "a_as_is": as_is(compiled), "designs": designs}
    (RESULTS / "statements.json").write_text(json.dumps(result, indent=1) + "\n")
    for name, d in result["designs"].items():
        print(name, d["setup"], d["objects"])
        for key, s in d["statements"].items():
            flag = "REFUSED " + s["refused"] if s["refused"] else (" | ".join(s["problems"]) or "ok")
            print(f"  {key} st={s['statements']} ddl={s['ddl']} user={s['user']['ddl']} loops={s['loops']} "
                  f"vm={s['vm_steps']} ch={s['changed']} {flag[:400]}")


if __name__ == "__main__":
    main()
