"""Renders what a statement-writing model sees: the HumemDB documentation, the schema, and one task.

This script reads schema.json, tasks.jsonl, docs_pin.json, and the documentation pages at the
commit that docs_pin.json names (from git, so the checkout must hold that commit). It never opens
the answers or the data.

    uv run --no-project python prompt.py --task K01
    uv run --no-project python prompt.py --out prompts.jsonl
"""

import argparse
import functools
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import common

HERE = Path(__file__).resolve().parent
SQL_TYPES = {"text": "TEXT", "integer": "INTEGER", "datetime": "TEXT (datetime)", "vector4": "BLOB (vector)"}

INTRO = """You answer one request against a HumemDB database. The same data is available as SQL tables and as a property graph. Write either SQL (SQLite's dialect) or Cypher. Your statements run through HumemDB's Python package.

The documentation of HumemDB comes first, then the schema of this database and the task.
"""

CONVENTIONS = """Conventions:
- A datetime is in UTC. SQL tables store it as text in the form 2026-01-31T09:30:00+00:00. In the graph it is a datetime value.
- A vector is 4 floating-point numbers. SQL tables store it as a BLOB of 4 32-bit floats: write it with vector_from_json('[0.6, 0.0, 0.8, 0.0]'). Compare it with vector_distance(column, vector_from_json('[...]'), 'cosine'). In the graph it is a list of 4 floats.
"""

ANSWER_FORMAT = """Reply with one JSON object and nothing else:
{"language": "sql" or "cypher", "statements": [{"text": "...", "params": ...}]}
The statements run in order in one transaction. For a question, the rows of the last statement are the answer. "params" is optional. In Cypher, write $name and give "params" as an object of names and values. In SQL, write ? and give "params" as a list of the values in order.
"""


# AGENT_TASKS_LANGUAGE=cypher is the Cypher-only variant (#226): the one sentence of the introduction that
# lets the model choose its language says "Write Cypher." instead. Nothing else in a prompt changes.
CHOICE = "Write either SQL (SQLite's dialect) or Cypher."
CYPHER_ONLY = "Write Cypher."


def intro():
    if os.environ.get("AGENT_TASKS_LANGUAGE") == "cypher":
        assert CHOICE in INTRO
        return INTRO.replace(CHOICE, CYPHER_ONLY)
    return INTRO


def git_show(commit, path):
    """The text of one file at a commit."""
    done = subprocess.run(["git", "-C", str(HERE), "show", f"{commit}:{path}"], capture_output=True)
    if done.returncode:
        sys.exit(
            f"cannot read {path} at {commit}. Fetch it first: git fetch --depth=1 origin {commit}\n"
            + done.stderr.decode(errors="replace")
        )
    return done.stdout.decode("utf-8")


@functools.cache
def documentation():
    """The pinned documentation pages, unchanged, in the order of the pin file."""
    pin = json.loads((HERE / "docs_pin.json").read_text(encoding="utf-8"))
    pages = (f"===== {page} =====\n\n{git_show(pin['commit'], page)}" for page in pin["pages"])
    return "Documentation of HumemDB:\n\n" + "\n".join(pages) + "\n===== end of the documentation =====\n"


def render_schema(spec):
    out = [
        f"Schema: {spec['about']}",
        "",
        "SQL tables (relationship tables hold the id of the source node in src and of the target node in dst, as foreign keys):",
    ]
    for n in spec["nodes"].values():
        cols = ", ".join(f"{c} {SQL_TYPES[t]}" + (" PRIMARY KEY" if c == "id" else "") for c, t in n["columns"].items())
        out.append(f"- {n['table']}({cols})")
    for r in spec["relationships"].values():
        cols = ", ".join(
            [
                *(
                    []
                    if common.join_table(r)
                    else ["humemdb_id INTEGER PRIMARY KEY (the database fills it: leave it out of rows and inserts)"]
                ),
                "src TEXT",
                "dst TEXT",
                *(f"{c} {SQL_TYPES[t]}" for c, t in r["columns"].items()),
                f"{'PRIMARY KEY' if common.join_table(r) else 'UNIQUE'} ({', '.join(common.relationship_key(r))})",
            ]
        )
        out.append(f"- {r['table']}({cols})")
    out += ["", "Property graph over the same rows (each label and relationship type is one of the tables above):"]
    for label, n in spec["nodes"].items():
        out.append(f"- (:{label} {{{', '.join(n['columns'])}}}) is table {n['table']}")
    for kind, r in spec["relationships"].items():
        props = f" {{{', '.join(r['columns'])}}}" if r["columns"] else ""
        out.append(f"- (:{r['from']})-[:{kind}{props}]->(:{r['to']}) is table {r['table']}")
    out += ["", "Search indexes:"]
    for i in spec["indexes"]:
        metric = ", cosine similarity" if i["kind"] == "vector" else ""
        out.append(f"- {i['kind']} index {i['name']} on {i['label']}.{i['property']}{metric}")
    out += ["", "Notes:", *(f"- {note}" for note in spec["notes"])]
    return "\n".join(out) + "\n"


def render(schema, task):
    return "\n".join(
        [
            intro(),
            documentation(),
            render_schema(schema[task["schema"]]),
            CONVENTIONS,
            f"Task: {task['task']}",
            "",
            ANSWER_FORMAT,
        ]
    )


def prompts():
    schema = json.loads((HERE / "schema.json").read_text(encoding="utf-8"))
    for line in (common.SET / "tasks.jsonl").read_text(encoding="utf-8").splitlines():
        task = json.loads(line)
        text = render(schema, task)
        yield {"task_id": task["id"], "prompt": text, "prompt_sha256": hashlib.sha256(text.encode()).hexdigest()}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--task", help="print the prompt of one task")
    group.add_argument("--out", help="write every prompt as JSON lines")
    args = ap.parse_args()
    if args.task:
        found = [p for p in prompts() if p["task_id"] == args.task]
        if not found:
            ap.error(f"no task {args.task}")
        print(found[0]["prompt"], end="")
    else:
        Path(args.out).write_text("".join(json.dumps(p) + "\n" for p in prompts()), encoding="utf-8")


if __name__ == "__main__":
    main()
