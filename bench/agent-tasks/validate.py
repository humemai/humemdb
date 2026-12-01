"""Checks the task set itself. It needs only the standard library and scores nothing.

Every reference SQL statement runs on SQLite and must give the hand-written expected rows or end
state. The other checks guard against tasks that are ambiguous or that a wrong statement could
pass by accident. The reference Cypher is checked against Neo4j by run_neo4j.py --references.
"""

import argparse
import collections
import json
import math
import re
import sqlite3
from pathlib import Path

import common
import score

EXPECTED_MIX = {
    "op": {"read": 65, "write": 35},
    "ability": {"extraction": 19, "multi-session": 16, "temporal": 17, "update": 21, "abstention": 4, "add": 12, "delete": 11},
    "search": {"none": 72, "text": 14, "vector": 11, "text+vector": 3},
    "schema": {"knowledge": 25, "facts": 25, "chat": 25, "store": 25},
}
SQL_AFFINITY = {"text": "TEXT", "integer": "INTEGER", "datetime": "TEXT", "vector4": "TEXT"}


def cosine(a, b):
    a, b = (json.loads(x) if isinstance(x, str) else x for x in (a, b))
    return sum(x * y for x, y in zip(a, b)) / (math.hypot(*a) * math.hypot(*b))


def vector_columns(spec):
    return {(n["table"], c) for n in spec["nodes"].values() for c, t in n["columns"].items() if t == "vector4"}


def sqlite_db(spec, fixture):
    db = sqlite3.connect(":memory:")
    db.create_function("cosine", 2, cosine, deterministic=True)
    for n in spec["nodes"].values():
        cols = ", ".join(f'"{c}" {SQL_AFFINITY[t]}' + (" PRIMARY KEY" if c == "id" else "") for c, t in n["columns"].items())
        db.execute(f'CREATE TABLE "{n["table"]}" ({cols})')
    for r in spec["relationships"].values():
        cols = ", ".join(["src TEXT NOT NULL", "dst TEXT NOT NULL", *(f'"{c}" {SQL_AFFINITY[t]}' for c, t in r["columns"].items())])
        db.execute(f'CREATE TABLE "{r["table"]}" ({cols})')
    for table, columns in common.tables(spec).items():
        for row in fixture[table]:
            assert set(row) == set(columns), (table, row)
            values = [json.dumps(v) if isinstance(v, list) else v for v in (row[c] for c in columns)]
            db.execute(f'INSERT INTO "{table}" VALUES ({",".join("?" * len(columns))})', values)
    return db


def sqlite_state(spec, db):
    state = {}
    vectors = vector_columns(spec)
    for table, columns in common.tables(spec).items():
        rows = db.execute(f'SELECT {",".join(columns)} FROM "{table}"').fetchall()
        state[table] = [{c: json.loads(v) if (table, c) in vectors and v is not None else v for c, v in zip(columns, r)} for r in rows]
    return state


def check_integrity(spec, state):
    """Node ids are unique and every relationship joins two existing nodes."""
    ids = {}
    for label, n in spec["nodes"].items():
        keys = [row["id"] for row in state[n["table"]]]
        assert len(keys) == len(set(keys)), f"duplicate id in {n['table']}"
        ids[label] = set(keys)
    for r in spec["relationships"].values():
        for row in state[r["table"]]:
            assert row["src"] in ids[r["from"]] and row["dst"] in ids[r["to"]], f"dangling {r['table']} row {row}"


def check_terms(fixture, terms):
    """A word search and a substring search find the same rows, so either reading of 'contains' is right."""
    for word in terms["words"]:
        texts = [row[terms["column"]].lower() for row in fixture[terms["table"]]]
        token = [word in re.findall(r"\w+", t) for t in texts]
        substring = [word in t for t in texts]
        assert token == substring, f"'{word}' differs between word and substring match"
        assert any(token), f"'{word}' matches nothing"


def check_vector(db, v):
    """The nearest rows are apart by a clear margin, and cosine and Euclidean order agree."""
    q, k = v["q"], v["k"]
    rows = db.execute(f'SELECT id, embedding FROM "{v["table"]}" WHERE {v["where"]}').fetchall()
    scored = sorted(((cosine(e, q), i, json.loads(e)) for i, e in rows), reverse=True)
    top = [s for s, _, _ in scored[: k + 1]]
    assert all(a - b >= 0.02 for a, b in zip(top, top[1:])), f"near tie in vector search: {top}"
    by_distance = sorted(scored, key=lambda r: math.dist(r[2], q))
    assert [r[1] for r in by_distance[:k]] == [r[1] for r in scored[:k]], "cosine and distance order differ"
    for _, _, e in scored:
        assert math.isclose(math.hypot(*e), 1.0, abs_tol=1e-9), f"embedding {e} is not a unit vector"


def run_sql(spec, fixture, task, answer, reverse):
    db = sqlite_db(spec, fixture)
    if reverse:
        db.execute("PRAGMA reverse_unordered_selects = ON")
    rows = None
    for statement in answer["sql"]:
        rows = [list(r) for r in db.execute(statement).fetchall()]
    if task["op"] == "read":
        return {"rows": rows}
    return {"state": sqlite_state(spec, db)}


def check_task(schema, fixtures, task, answer, expected):
    spec, fixture = schema[task["schema"]], fixtures[task["schema"]]
    for reverse in (False, True):  # reversed scan order shows a result that depends on a tie
        got = run_sql(spec, fixture, task, answer, reverse)
        assert score.same_result(task, answer, got, expected), f"reference SQL (reverse={reverse}) gives {got}"
    if task["op"] == "read":
        rows = answer["rows"]
        assert rows, "a read task must expect at least one row: a wrong name also returns none"
        assert any(v not in (None, 0) for r in rows for v in r), "a wrong name could give this answer"
        assert all(len(r) == len(answer["columns"]) for r in rows)
        assert len({json.dumps(r) for r in rows}) == len(rows), "duplicate rows"
        assert ("Row order:" in task["task"]) == answer["ordered"]
        assert f"Columns, in this order: {', '.join(answer['columns'])}." in task["task"]
    else:
        check_integrity(spec, expected["state"])
        before = {t: fixture[t] for t in common.tables(spec)}
        assert not common.same_state(before, expected["state"]), "a write task must change the data"
    assert (answer["search"] != "none") == ("terms" in answer or "vector" in answer)
    if "terms" in answer:
        check_terms(fixture, answer["terms"])
    if "vector" in answer:
        check_vector(sqlite_db(spec, fixture), answer["vector"])


def mix(tasks, answers):
    got = {d: collections.Counter() for d in EXPECTED_MIX}
    for tid, task in tasks.items():
        for dimension, value in (("op", task["op"]), ("ability", answers[tid]["ability"]),
                                 ("search", answers[tid]["search"]), ("schema", task["schema"])):
            got[dimension][value] += 1
    return {d: dict(c) for d, c in got.items()}


def check_scorer(tasks, answers, expected):
    """The verdicts on made-up results: the reference passes and each kind of failure is named."""
    for tid, task in tasks.items():
        answer, good = answers[tid], {"status": "ok", **expected[tid]}
        if task["op"] == "read":
            bad = {"status": "ok", "rows": good["rows"] + good["rows"][:1]}
        else:
            state = dict(good["state"])
            table = next(t for t, rows in state.items() if rows)
            state[table] = state[table][1:]
            bad = {"status": "ok", "state": state}
        error = {"status": "error", "error": "x"}
        cypher, sql = ({"language": lang, "statements": []} for lang in ("cypher", "sql"))
        for reply, h, n, want in (
            (cypher, good, good, "pass"), (sql, good, None, "pass"), (None, None, None, "invalid_reply"),
            (cypher, error, good, "refused"), (cypher, bad, good, "divergence"), (cypher, good, bad, "divergence"),
            (cypher, good, error, "neo4j_error"), (cypher, bad, bad, "wrong"), (sql, bad, None, "wrong"),
        ):
            got = score.verdict(task, answer, expected[tid], reply, h, n)
            assert got == want, f"{tid}: verdict {got}, expected {want}"
    fenced = '```json\n{"language": "SQL", "statements": [{"text": "SELECT 1"}]}\n```'
    assert score.parse_response(fenced) == {"language": "sql", "statements": [{"text": "SELECT 1", "params": {}}]}
    assert score.parse_response("SELECT 1") is None
    hashes = {p["task_id"]: p["prompt_sha256"] for p in score.prompt.prompts()}
    reply = json.dumps({"language": "sql", "statements": [{"text": "x"}]})
    keys = [(t, r) for t in tasks for r in common.GATE_RUNS]
    statements = {(t, r): {"model": common.GATE_MODEL, "prompt_sha256": hashes[t], "response": reply} for t, r in keys}
    results = {(t, r): {"status": "ok", **expected[t]} for t, r in keys}
    full = score.score(statements, results, {})
    assert full["task_gate"] == "met" and full["median_share"] == 1.0 and score.markdown(full)
    del statements[(keys[0])]
    assert score.score(statements, results, {})["task_gate"] == "not evaluated"


def reference_statements(tasks, answers):
    """The reference Cypher written as replies, to run the Neo4j runner and the scorer end to end."""
    hashes = {p["task_id"]: p["prompt_sha256"] for p in score.prompt.prompts()}
    for run in common.GATE_RUNS:
        for tid in tasks:
            reply = {"language": "cypher", "statements": [{"text": q} for q in answers[tid]["cypher"]]}
            yield {"task_id": tid, "run": run, "model": "reference", "prompt_sha256": hashes[tid], "response": json.dumps(reply)}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--reference-statements", help="also write the reference Cypher as a statements file")
    args = ap.parse_args()
    schema, fixtures, tasks, answers = common.load_set()
    assert len(tasks) == 100 and tasks.keys() == answers.keys()
    assert len({t["task"] for t in tasks.values()}) == len(tasks), "two tasks have the same text"
    for task in tasks.values():
        assert set(task) == {"id", "schema", "op", "task"}, "tasks.jsonl holds only what the prompt may use"
    for name, spec in schema.items():
        check_integrity(spec, fixtures[name])
    _, _, expected = score.expected_results()
    failures = []
    for tid, task in tasks.items():
        try:
            check_task(schema, fixtures, task, answers[tid], expected[tid])
        except (AssertionError, ValueError, sqlite3.Error) as error:
            failures.append(f"{tid}: {error}")
    if failures:
        raise SystemExit("\n".join(failures))
    got = mix(tasks, answers)
    print(json.dumps(got, indent=1))
    assert got == EXPECTED_MIX, "the mix differs from the one the README states"
    check_scorer(tasks, answers, expected)
    if args.reference_statements:
        lines = [json.dumps(s) + "\n" for s in reference_statements(tasks, answers)]
        Path(args.reference_statements).write_text("".join(lines), encoding="utf-8")
    print(f"ok: {len(tasks)} tasks, SQLite {sqlite3.sqlite_version}, set digest {common.digest()}")


if __name__ == "__main__":
    main()
