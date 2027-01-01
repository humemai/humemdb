"""Builds the held-out task set: tasks and data written by a model that saw neither HumemDB's code
nor its documentation nor the first 100 tasks.

    ANTHROPIC_API_KEY=... uv run --no-project --with anthropic python make_heldout.py generate --max-cost 3.00
    uv run --no-project python make_heldout.py assemble

`generate` asks claude-sonnet-5-5 once per schema for a fresh fixture (new data in the same tables)
and about 34 tasks over it, each with the expected result written in plain rows or as a change, and
reference SQL and Cypher. The brief below is all it is told. The replies are kept as they came in
heldout/generated/. `assemble` runs no model: it loads every fixture and every task into SQLite,
drops each task whose reference SQL does not give the expected result it was written with, or that
fails one of the checks of validate.py, drops the near copies of the first 100 tasks, and keeps up to
25 tasks per schema. It writes heldout/tasks.jsonl, answers.jsonl, fixtures.json, and a report of
what it dropped and why.
"""

import argparse
import difflib
import json
import math
import re
import sqlite3
import sys
from pathlib import Path

import common
import prompt
import validate

HERE = Path(__file__).resolve().parent
OUT = HERE / "heldout"
# generated/ holds the replies as they came, with the table names the schema had then
RENAMED_TABLES = {"user_account": "User", "history_entry": "HistoryEntry"}
MODEL = "claude-sonnet-5-5"
PRICE_IN, PRICE_OUT = 2.00, 10.00  # USD per million tokens (the price list cached 2026-11-03)
KEEP_PER_SCHEMA = 25
ASK = {"read": 22, "write": 12}

BRIEF = """You write test tasks for a database that gives AI agents a long-term memory. An agent keeps what it learns about people, places, projects, and conversations in a small database, and later it remembers facts, links entities, retrieves by time, by relation, or by similarity, corrects what changed, and forgets what is no longer true. The tasks you write are requests that such an agent, or its user, makes of the database, in plain language.

You get the schema of one memory store. Do three things.

1. Invent a FRESH fixture for it: new data in the same tables, with the same columns, about 8 to 13 rows per node table and the matching rows in the relationship tables. Make the data realistic and varied (names, places, dates in 2026, short sentences). Rules for the data:
   - ids are short text, as in "e1", "m7", "k3"; every relationship row joins two ids that exist.
   - a datetime is text in UTC in exactly this form: 2026-03-01T10:00:00+00:00
   - a vector column holds a list of 4 numbers, and every vector has length 1 (for example [0.6, 0.0, 0.8, 0.0] or [0.5, 0.5, 0.5, 0.5]); spread them so that similarity to a query vector has clear winners, with no near ties.
   - a column that is unique by the schema notes is unique.

2. Write {n_read} READ tasks and {n_write} WRITE tasks over that fixture. Cover what agents do: extraction (look up a stored fact), multi-session (join facts across entities, sessions, or episodes), temporal (before, after, between, latest, valid at a time), update (current value after a correction), abstention (the memory holds nothing about it), and for writes: add (remember something new and link it), update (correct a value or move a relation), delete (forget). About a quarter of the reads should search: by words in a text column (`search` is "text"), by similarity to a query vector (`search` is "vector", the answer lists the k nearest by cosine similarity), or both ("text+vector": rows whose text contains a word, ranked by similarity).

3. For every task give the expected result and reference statements.

Style of a task text (one string, a request in plain language, names and values spelled out so that one reading is right):
   - a READ task ends with the shape of the answer: "Columns, in this order: name, type." and then either "Any row order." or, when the order matters, "Row order: most similar first." (name the order). A question may use the ids or the names in the data.
   - a WRITE task describes the change and ends with "Make exactly this change and nothing else."
   - never mention SQL, Cypher, tables, or any product; speak of the people, places, memories, and conversations.

The reference results must be correct for YOUR fixture: work each one out from the rows. A read task must have at least one expected row and no ties where the order matters. A write task must change the data and keep every relationship pointing at rows that exist.

Reply with ONE JSON object and nothing else:
{{
 "fixture": {{ "<table>": [ {{"<column>": value, ...}}, ... ], ... }},   // every table of the schema; vectors as lists of 4 numbers
 "tasks": [
  {{ "id": "<unique short id>", "op": "read" or "write", "ability": "extraction"|"multi-session"|"temporal"|"update"|"abstention"|"add"|"delete",
    "search": "none"|"text"|"vector"|"text+vector",
    "task": "<the request>",
    // for a read: "columns": [..], "ordered": true|false, "rows": [[..], ..]
    // for a write: "delta": {{ "insert": {{"<table>": [full rows]}}, "update": {{"<table>": [{{"match": {{col: value}}, "set": {{col: value}}}}]}}, "delete": {{"<table>": [{{col: value}}]}} }}  (leave out the kinds you do not use)
    // for a search: "terms": {{"table": "<table>", "column": "<text column>", "words": ["<lowercase word>"]}} when the task matches words (each word must match as a whole word and as a substring in the same rows),
    //               "vector": {{"table": "<table>", "q": [4 numbers], "k": <how many rows>, "where": "<SQLite condition on that table's own columns that selects the candidate rows, or 1>"}} when the task ranks by similarity
    "sql": ["<SQLite statement>", ...],      // for a read the last statement returns the rows; a vector ranking uses vector_distance(embedding, vector_from_json('<json list>'), 'cosine') ascending
    "cypher": ["<openCypher statement>", ...] // the labels and relationship types as the schema lists them; parameters not needed, write the values in the statement
  }}
 ]
}}"""


def render_brief(spec, name):
    return (
        BRIEF.format(n_read=ASK["read"], n_write=ASK["write"])
        + "\n\nSchema:\n\n"
        + prompt.render_schema(spec)
        + "\n"
        + prompt.CONVENTIONS
    )


def parse_json(text):
    text = text.strip()
    if text.startswith("```"):
        text = text[text.index("\n") + 1 :]
        text = text[: text.rindex("```")]
    return json.loads(text)


def generate(args):
    import anthropic

    client = anthropic.Anthropic()
    schema = common.load_json("schema.json")
    (OUT / "generated").mkdir(parents=True, exist_ok=True)
    spent = 0.0
    for name, spec in schema.items():
        target = OUT / "generated" / f"{name}.json"
        if target.exists():
            print(f"{name}: already generated", file=sys.stderr)
            continue
        if spent >= args.max_cost:
            print(f"{name}: not asked, the cost limit was reached", file=sys.stderr)
            continue
        with client.messages.stream(
            model=MODEL, max_tokens=64000, messages=[{"role": "user", "content": render_brief(spec, name)}]
        ) as stream:
            message = stream.get_final_message()
        text = "".join(b.text for b in message.content if b.type == "text")
        u = message.usage
        cost = (u.input_tokens * PRICE_IN + u.output_tokens * PRICE_OUT) / 1e6
        spent += cost
        target.write_text(
            json.dumps(
                {
                    "model": MODEL,
                    "schema": name,
                    "input_tokens": u.input_tokens,
                    "output_tokens": u.output_tokens,
                    "stop_reason": message.stop_reason,
                    "cost_usd": round(cost, 4),
                    "reply": text,
                },
                ensure_ascii=False,
                indent=1,
            )
            + "\n",
            encoding="utf-8",
        )
        print(
            f"{name}: {u.input_tokens} in, {u.output_tokens} out, {cost:.3f} USD, {message.stop_reason}",
            file=sys.stderr,
        )
    print(f"generated; cost {spent:.3f} USD", file=sys.stderr)


def round_robin(pairs):
    """The pairs in turn by ability, each ability in the order written."""
    groups = {}
    for pair in pairs:
        groups.setdefault(pair[1]["ability"], []).append(pair)
    out = []
    while any(groups.values()):
        for g in groups.values():
            if g:
                out.append(g.pop(0))
    return out


def normalize(vector):
    n = math.hypot(*vector)
    return [x / n for x in vector]


def assemble(_args):
    schema = common.load_json("schema.json")
    first = [t["task"] for t in common.load_jsonl(HERE / "tasks.jsonl")]
    fixtures, tasks, answers, dropped, counts = {}, [], [], [], {}
    letter = {"knowledge": "K", "facts": "F", "chat": "C", "store": "M"}
    for name, spec in schema.items():
        path = OUT / "generated" / f"{name}.json"
        if not path.exists():
            dropped.append((name, "-", "no generated file"))
            continue
        try:
            reply = json.loads(path.read_text(encoding="utf-8"))["reply"]
            for old, new in RENAMED_TABLES.items():
                reply = re.sub(rf"\b{old}\b", new, reply)
            made = parse_json(reply)
            fixture = {t: made["fixture"][t] for t in common.tables(spec)}
        except (ValueError, KeyError) as error:
            dropped.append((name, "-", f"the reply does not hold the fixture: {error}"))
            continue
        for node in spec["nodes"].values():
            for column, kind in node["columns"].items():
                if kind == "vector4":
                    for row in fixture[node["table"]]:
                        row[column] = normalize(row[column])
        try:
            validate.check_integrity(spec, fixture)
            validate.sqlite_db(spec, fixture)
        except (AssertionError, KeyError, ValueError, sqlite3.Error) as error:
            dropped.append((name, "-", f"the fixture does not load: {error}"))
            continue
        fixtures[name] = fixture
        valid = []
        for raw in made.get("tasks", []):
            tid = str(raw.get("id", "?"))
            try:
                task, answer = build_task(raw, name, letter[name], spec, fixture)
            except (AssertionError, KeyError, ValueError, TypeError, sqlite3.Error) as error:
                dropped.append((name, tid, f"malformed: {error}"))
                continue
            valid.append((task, answer))
        counts[name] = {"asked": len(made.get("tasks", []))}
        kept = []
        seen = list(first)
        for task, answer in valid:
            near = max(difflib.SequenceMatcher(None, task["task"].lower(), t.lower()).ratio() for t in seen)
            if near > 0.8:
                dropped.append((name, task["id"], f"near copy of an earlier task ({near:.2f})"))
                continue
            seen.append(task["task"])
            kept.append((task, answer))
        counts[name]["valid"] = len(kept)
        reads = [x for x in kept if x[0]["op"] == "read"]
        writes = [x for x in kept if x[0]["op"] == "write"]
        # the search tasks first, then the others by ability in turn; the writes by kind in turn
        writes = round_robin(writes)[:9]
        searching = [x for x in reads if x[1]["search"] != "none"]
        keep = searching[: KEEP_PER_SCHEMA - len(writes)]
        keep += round_robin([x for x in reads if x[1]["search"] == "none"])[: KEEP_PER_SCHEMA - len(writes) - len(keep)]
        keep += writes
        for task, answer in kept:
            if (task, answer) not in keep:
                dropped.append((name, task["id"], "over the 25 of this schema"))
        for number, (task, answer) in enumerate(sorted(keep, key=lambda x: (x[0]["op"] != "read", x[0]["id"])), 1):
            new = f"H{letter[name]}{number:02d}"
            task["id"] = answer["id"] = new
            tasks.append(task)
            answers.append(answer)
        counts[name]["kept"] = len(keep)
    (OUT / "tasks.jsonl").write_text("".join(json.dumps(t, ensure_ascii=False) + "\n" for t in tasks), encoding="utf-8")
    (OUT / "answers.jsonl").write_text(
        "".join(json.dumps(a, ensure_ascii=False) + "\n" for a in answers), encoding="utf-8"
    )
    (OUT / "fixtures.json").write_text(json.dumps(fixtures, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    lines = [
        "# What the assembly dropped",
        "",
        f"Kept {len(tasks)} tasks. By schema: {json.dumps(counts)}",
        "",
        "| schema | task | reason |",
        "|---|---|---|",
    ]
    lines += [f"| {s} | {t} | {str(r).replace('|', '/')[:200]} |" for s, t, r in dropped]
    (OUT / "dropped.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"kept {len(tasks)}; dropped {len(dropped)}; {json.dumps(counts)}", file=sys.stderr)


def build_task(raw, name, letter, spec, fixture):
    """One task and its answer from the model's object, checked on SQLite. Raises when it is broken."""
    task = {"id": raw["id"], "schema": name, "op": raw["op"], "task": raw["task"].strip()}
    assert task["op"] in ("read", "write")
    answer = {
        "id": raw["id"],
        "ability": raw["ability"],
        "search": raw["search"],
        "source": "held-out, written by claude-sonnet-5-5",
    }
    if task["op"] == "read":
        answer.update({"columns": raw["columns"], "ordered": bool(raw["ordered"]), "rows": raw["rows"]})
    else:
        answer["delta"] = raw["delta"]
    for key in ("terms", "vector"):
        if key in raw:
            answer[key] = raw[key]
    answer["cypher"] = [str(s) for s in raw["cypher"]]
    answer["sql"] = [str(s) for s in raw["sql"]]
    assert answer["sql"] and answer["cypher"], "reference statements are missing"
    schema_all = {name: spec}
    fixtures_all = {name: fixture}
    expected = (
        {"rows": answer["rows"]}
        if task["op"] == "read"
        else {"state": common.apply_delta(spec, fixture, answer["delta"])}
    )
    validate.check_task(schema_all, fixtures_all, task, answer, expected)
    return task, answer


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="command", required=True)
    g = sub.add_parser("generate")
    g.add_argument("--max-cost", type=float, required=True)
    sub.add_parser("assemble")
    args = ap.parse_args()
    {"generate": generate, "assemble": assemble}[args.command](args)


if __name__ == "__main__":
    main()
