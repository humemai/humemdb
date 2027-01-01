"""Shared pieces of the agent memory task set: loading, expected end states, and comparison."""

import copy
import hashlib
import json
import math
import os
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
# The set of tasks: this folder, or the subfolder that AGENT_TASKS_SET names (heldout), which then holds
# its own tasks.jsonl, answers.jsonl, and fixtures.json; the schema, the pin, and the code are shared.
SET = HERE / os.environ.get("AGENT_TASKS_SET", "")
FROZEN_FILES = (
    "schema.json",
    "fixtures.json",
    "tasks.jsonl",
    "answers.jsonl",
    "docs_pin.json",
    "prompt.py",
    "common.py",
    "score.py",
    "run_humemdb.py",
    "run_neo4j.py",
)
GATE_MODEL = "claude-sonnet-5-5"
GATE_RUNS = (1, 2, 3)
BAR = 0.80
# Absolute tolerance for numbers: a vector stored as 32-bit floats reads back within it.
TOLERANCE = 1e-6
_DATETIME = re.compile(r"^(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d)(?::(\d\d)(?:\.(\d+))?)?(Z|[+-]00:?00)$")


def load_json(name):
    return json.loads((HERE / name).read_text(encoding="utf-8"))


def load_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def load_set():
    """Returns (schema, fixtures, tasks by id, answers by id)."""
    tasks = {t["id"]: t for t in load_jsonl(SET / "tasks.jsonl")}
    answers = {a["id"]: a for a in load_jsonl(SET / "answers.jsonl")}
    return load_json("schema.json"), load_fixtures(), tasks, answers


def load_fixtures():
    return json.loads((SET / "fixtures.json").read_text(encoding="utf-8"))


def digest():
    """One hash over every file that decides what a task asks and how it is judged."""
    h = hashlib.sha256()
    for name in FROZEN_FILES:
        # Line endings are normalised so that a checkout on Windows gives the same digest.
        folder = SET if name in ("fixtures.json", "tasks.jsonl", "answers.jsonl") else HERE
        h.update(name.encode() + b"\0" + (folder / name).read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return h.hexdigest()


def tables(spec):
    """{table: [column, ...]} of one schema: node tables first, then relationship tables."""
    out = {n["table"]: list(n["columns"]) for n in spec["nodes"].values()}
    for r in spec["relationships"].values():
        out[r["table"]] = ["src", "dst", *r["columns"]]
    return out


def relationship_key(r):
    """The unique key of a relationship table: its `id`, or else `src`, `dst`, and every property."""
    return ["id"] if "id" in r["columns"] else ["src", "dst", *r["columns"]]


def join_table(r):
    """Whether the relationship table is a plain SQL join table, keyed by its two foreign keys, from
    which HumemDB infers the relationship type. One with properties is declared with CREATE REL TABLE,
    which adds the column humemdb_id."""
    return not r["columns"]


def apply_delta(spec, fixture, delta):
    """The expected end state of a write task: the fixture with the delta applied."""
    state = {t: copy.deepcopy(fixture[t]) for t in tables(spec)}

    def matching(table, match):
        found = [row for row in state[table] if all(row[k] == v for k, v in match.items())]
        if not found:
            raise ValueError(f"no row of {table} matches {match}")
        return found

    for table, changes in delta.get("update", {}).items():
        for change in changes:
            for row in matching(table, change["match"]):
                if not set(change["set"]) <= set(row):
                    raise ValueError(f"unknown column in {change['set']}")
                row.update(change["set"])
    for table, matches in delta.get("delete", {}).items():
        for match in matches:
            for row in matching(table, match):
                state[table].remove(row)
    for table, rows in delta.get("insert", {}).items():
        for row in rows:
            if set(row) != set(tables(spec)[table]):
                raise ValueError(f"insert into {table} must name every column: {row}")
            state[table].append(copy.deepcopy(row))
    return state


def canon(value):
    """One form for values that mean the same: datetimes in UTC as text, sequences as lists."""
    if isinstance(value, str):
        m = _DATETIME.match(value)
        if m:
            day, minute, second, fraction, _ = m.groups()
            fraction = (fraction or "").rstrip("0")
            return f"{day}T{minute}:{second or '00'}{'.' + fraction if fraction else ''}+00:00"
        return value
    if hasattr(value, "isoformat"):
        return canon(value.isoformat())
    if isinstance(value, (list, tuple)):
        return [canon(v) for v in value]
    if isinstance(value, dict):
        return {k: canon(v) for k, v in value.items()}
    return value


def same_value(a, b):
    if a is None or b is None or isinstance(a, (bool, str)) or isinstance(b, (bool, str)):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(a, b, rel_tol=0.0, abs_tol=TOLERANCE)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(same_value, a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same_value(a[k], b[k]) for k in a)
    return False


def _sort_key(value):
    """A total order that ignores differences within the tolerance."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return repr(value)
    if isinstance(value, (int, float)):
        return f"{float(value):.4f}"
    if isinstance(value, list):
        return "[" + ",".join(map(_sort_key, value)) + "]"
    return "{" + ",".join(f"{k}:{_sort_key(value[k])}" for k in sorted(value)) + "}"


def same_rows(a, b, ordered):
    """Rows are compared by position. Column names are not compared."""
    a, b = canon(a), canon(b)
    if len(a) != len(b):
        return False
    if not ordered:
        a, b = sorted(a, key=_sort_key), sorted(b, key=_sort_key)
    return all(map(same_value, a, b))


def same_state(a, b):
    """Two end states are the same when every table holds the same rows, in any order."""
    return a.keys() == b.keys() and all(same_rows(a[t], b[t], ordered=False) for t in a)
