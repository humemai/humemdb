"""Checks the task set itself. It needs only the standard library and scores nothing.

Every reference SQL statement runs on SQLite and must give the hand-written expected rows or end
state. The other checks guard against tasks that are ambiguous or that a wrong statement could
pass by accident. The reference Cypher is checked against Neo4j by run_neo4j.py --references.

--reference-statements writes the reference statements as replies, and --check-results checks what
run_humemdb.py recorded for them. That tests the runner and scores nothing.
"""

import argparse
import collections
import json
import math
import re
import sqlite3
from pathlib import Path

import common
import prompt
import score

EXPECTED_MIX = {
    "op": {"read": 65, "write": 35},
    "ability": {
        "extraction": 19,
        "multi-session": 16,
        "temporal": 17,
        "update": 21,
        "abstention": 4,
        "add": 12,
        "delete": 11,
    },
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
    db.execute("PRAGMA foreign_keys = ON")  # HumemDB enforces them
    # the two functions of HumemDB that the reference SQL calls (docs/cypher.md), for SQLite
    db.create_function(
        "vector_from_json", 1, lambda text: None if text is None else json.dumps(json.loads(text)), deterministic=True
    )

    def distance(a, b, metric):
        assert metric == "cosine", metric
        return 1 - cosine(a, b)

    db.create_function("vector_distance", 3, distance, deterministic=True)
    for n in spec["nodes"].values():
        cols = ", ".join(
            f'"{c}" {SQL_AFFINITY[t]}' + (" PRIMARY KEY" if c == "id" else "") for c, t in n["columns"].items()
        )
        db.execute(f'CREATE TABLE "{n["table"]}" ({cols})')
    for r in spec["relationships"].values():
        cols = ", ".join(
            [
                *([] if common.join_table(r) else ["humemdb_id INTEGER PRIMARY KEY"]),
                f'src TEXT NOT NULL REFERENCES "{spec["nodes"][r["from"]]["table"]}" (id)',
                f'dst TEXT NOT NULL REFERENCES "{spec["nodes"][r["to"]]["table"]}" (id)',
                *(f'"{c}" {SQL_AFFINITY[t]}' for c, t in r["columns"].items()),
                ("PRIMARY KEY (" if common.join_table(r) else "UNIQUE (")
                + ", ".join(f'"{c}"' for c in common.relationship_key(r))
                + ")",
            ]
        )
        db.execute(f'CREATE TABLE "{r["table"]}" ({cols})')
    for table, columns in common.tables(spec).items():
        for row in fixture[table]:
            assert set(row) == set(columns), (table, row)
            values = [json.dumps(v) if isinstance(v, list) else v for v in (row[c] for c in columns)]
            names = ",".join(f'"{c}"' for c in columns)
            db.execute(f'INSERT INTO "{table}" ({names}) VALUES ({",".join("?" * len(columns))})', values)
    return db


def sqlite_state(spec, db):
    state = {}
    vectors = vector_columns(spec)
    for table, columns in common.tables(spec).items():
        rows = db.execute(f'SELECT {",".join(columns)} FROM "{table}"').fetchall()
        state[table] = [
            {c: json.loads(v) if (table, c) in vectors and v is not None else v for c, v in zip(columns, r)}
            for r in rows
        ]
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
    db.commit()
    db.execute("BEGIN")  # a reply is one transaction, and a deferred foreign key is checked at its end
    for statement in answer["sql"]:
        rows = [list(r) for r in db.execute(statement).fetchall()]
    db.commit()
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
        for dimension, value in (
            ("op", task["op"]),
            ("ability", answers[tid]["ability"]),
            ("search", answers[tid]["search"]),
            ("schema", task["schema"]),
        ):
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
            (cypher, good, good, "pass"),
            (sql, good, None, "pass"),
            (None, None, None, "invalid_reply"),
            (cypher, error, good, "refused"),
            (cypher, bad, good, "divergence"),
            (cypher, good, bad, "divergence"),
            (cypher, good, error, "neo4j_error"),
            (cypher, bad, bad, "wrong"),
            (sql, bad, None, "wrong"),
        ):
            got = score.verdict(task, answer, expected[tid], reply, h, n)
            assert got == want, f"{tid}: verdict {got}, expected {want}"
    fenced = '```json\n{"language": "SQL", "statements": [{"text": "SELECT 1"}]}\n```'
    assert score.parse_response(fenced) == {"language": "sql", "statements": [{"text": "SELECT 1", "params": []}]}
    for language, params, accepted in (
        ("sql", [1], True),
        ("sql", {"a": 1}, False),
        ("cypher", {"a": 1}, True),
        ("cypher", [1], False),
    ):
        text = json.dumps({"language": language, "statements": [{"text": "x", "params": params}]})
        assert (score.parse_response(text) is not None) == accepted, text
    assert score.parse_response("SELECT 1") is None
    # prose around the object is a reply only where the run allows it (README, "Replies")
    prose = 'I use SQL.\n\n```json\n{"language": "sql", "statements": [{"text": "SELECT 1"}]}\n```\nDone.'
    assert score.parse_response(prose, prose_allowed=False) is None
    assert score.parse_response(prose, prose_allowed=True) == {
        "language": "sql",
        "statements": [{"text": "SELECT 1", "params": []}],
    }
    assert (
        score.parse_response(
            'a {b} then {"language": "cypher", "statements": [{"text": "RETURN 1"}]}', prose_allowed=True
        )["language"]
        == "cypher"
    )
    assert score.parse_response("no object here", prose_allowed=True) is None
    hashes = {p["task_id"]: p["prompt_sha256"] for p in score.prompt.prompts()}
    reply = json.dumps({"language": "sql", "statements": [{"text": "x"}]})
    keys = [(t, r) for t in tasks for r in common.GATE_RUNS]
    statements = {(t, r): {"model": common.GATE_MODEL, "prompt_sha256": hashes[t], "response": reply} for t, r in keys}
    results = {(t, r): {"status": "ok", **expected[t]} for t, r in keys}
    full = score.score(statements, results, {})
    assert full["task_gate"] == "met" and full["median_share"] == 1.0 and score.markdown(full)
    del statements[(keys[0])]
    assert score.score(statements, results, {})["task_gate"] == "not evaluated"


def check_pin():
    """The pinned pages are exactly the pages of the documentation site at the pinned commit."""
    pin = common.load_json("docs_pin.json")
    assert re.fullmatch(r"[0-9a-f]{40}", pin["commit"]), "pin a full commit id"
    nav = prompt.git_show(pin["commit"], "mkdocs.yml").partition("\nnav:\n")[2]
    pages = []
    for line in nav.splitlines():
        if line and not line.startswith(" "):
            break
        pages += (f"docs/{page}" for page in re.findall(r"(?:- |: )([\w/-]+\.md)\s*$", line))
    assert pages and pin["pages"] == pages, f"the pin lists {pin['pages']}, the site at that commit has {pages}"


def check_results(language, path, tasks, answers, expected):
    """What run_humemdb.py must record when the reference statements are the replies."""
    results = score.index(path, "results")
    assert results.keys() == {(t, r) for t in tasks for r in common.GATE_RUNS}, "a reply has no result"
    correct = {
        (tid, run)
        for (tid, run), got in results.items()
        if got["status"] == "ok" and score.same_result(tasks[tid], answers[tid], got, expected[tid])
    }
    # one right Cypher write shows that writes are built: until then each must be refused
    writes_built = any(tasks[tid]["op"] == "write" for tid, _ in correct)
    failures = []
    for (tid, run), got in sorted(results.items()):
        task, right = tasks[tid], (tid, run) in correct
        if got.get("setup_gaps"):
            # the 7 search indexes of the four schemas have text keys, which HumemDB indexes (#238)
            failures.append(f"{tid} run {run}: a search index was refused: {got['setup_gaps']}")
            continue
        if got.get("error_type") in ("Crash", "Timeout"):
            ok = False
        elif language == "sql":
            ok = right
        elif task["op"] == "write":
            # once one write is built, others can still be refused
            ok = writes_built or got.get("error_type") == "NotSupportedError"
        else:
            # many Cypher reads need what HumemDB cannot do yet; one node lookup and one read over a
            # declared relationship must work
            ok = right or tid not in ("K01", "K02")
        if not ok:
            failures.append(f"{tid} run {run}: {json.dumps(got)[:600]}")
    if failures:
        raise SystemExit("\n".join(failures[:40]) + f"\n{len(failures)} unexpected results")
    print(f"ok: the runner's results for the reference {language} are as expected")


def reference_statements(tasks, answers, language="cypher"):
    """The reference statements written as replies, to run the runners and the scorer end to end."""
    hashes = {p["task_id"]: p["prompt_sha256"] for p in score.prompt.prompts()}
    for run in common.GATE_RUNS:
        for tid in tasks:
            reply = {"language": language, "statements": [{"text": q} for q in answers[tid][language]]}
            yield {
                "task_id": tid,
                "run": run,
                "model": "reference",
                "prompt_sha256": hashes[tid],
                "response": json.dumps(reply),
            }


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--reference-statements", help="also write the reference statements as a statements file")
    ap.add_argument("--reference-language", choices=("cypher", "sql"), default="cypher")
    ap.add_argument(
        "--check-results",
        metavar="RESULTS",
        help="only check what run_humemdb.py recorded for the reference statements",
    )
    args = ap.parse_args()
    schema, fixtures, tasks, answers = common.load_set()
    if args.check_results:
        _, _, expected = score.expected_results()
        check_results(args.reference_language, args.check_results, tasks, answers, expected)
        return
    check_pin()
    first = common.SET == common.HERE
    assert tasks.keys() == answers.keys() and (len(tasks) == 100 or not first)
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
    assert got == EXPECTED_MIX or not first, "the mix differs from the one the README states"
    check_scorer(tasks, answers, expected)
    if args.reference_statements:
        lines = [json.dumps(s) + "\n" for s in reference_statements(tasks, answers, args.reference_language)]
        Path(args.reference_statements).write_text("".join(lines), encoding="utf-8")
    print(f"ok: {len(tasks)} tasks, SQLite {sqlite3.sqlite_version}, set digest {common.digest()}")


if __name__ == "__main__":
    main()
