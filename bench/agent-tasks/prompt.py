"""Renders what a statement-writing model sees: the schema and one task, and nothing else.

This script reads schema.json and tasks.jsonl only. It never opens the answers or the data.

    uv run --no-project python prompt.py --task K01
    uv run --no-project python prompt.py --out prompts.jsonl
"""

import argparse
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
SQL_TYPES = {"text": "TEXT", "integer": "INTEGER", "datetime": "TEXT (datetime)", "vector4": "VECTOR(4)"}

INTRO = """You answer one request against an embedded database. The same data is available as SQL tables and as a property graph. Write either SQLite SQL or Cypher.
"""

CONVENTIONS = """Conventions:
- A datetime is in UTC. SQL tables store it as text in the form 2026-01-31T09:30:00+00:00. In the graph it is a datetime value.
- VECTOR(4) is a vector of 4 floating-point numbers, a list of 4 floats in the graph.
"""

ANSWER_FORMAT = """Reply with one JSON object and nothing else:
{"language": "sql" or "cypher", "statements": [{"text": "...", "params": {}}]}
The statements run in order in one transaction. For a question, the rows of the last statement are the answer. Parameters are optional: write $name in Cypher or :name in SQL and give the values in "params".
"""


def render_schema(spec):
    out = [f"Schema: {spec['about']}", "", "SQL tables (relationship tables hold the id of the source node in src and of the target node in dst):"]
    for n in spec["nodes"].values():
        cols = ", ".join(f"{c} {SQL_TYPES[t]}" + (" PRIMARY KEY" if c == "id" else "") for c, t in n["columns"].items())
        out.append(f"- {n['table']}({cols})")
    for r in spec["relationships"].values():
        cols = ", ".join(["src TEXT", "dst TEXT", *(f"{c} {SQL_TYPES[t]}" for c, t in r["columns"].items())])
        out.append(f"- {r['table']}({cols})")
    out += ["", "Property graph over the same rows:"]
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
    return "\n".join([INTRO, render_schema(schema[task["schema"]]), CONVENTIONS, f"Task: {task['task']}", "", ANSWER_FORMAT])


def prompts():
    schema = json.loads((HERE / "schema.json").read_text(encoding="utf-8"))
    for line in (HERE / "tasks.jsonl").read_text(encoding="utf-8").splitlines():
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
