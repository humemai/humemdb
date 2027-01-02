"""The statements that models wrote for the agent memory tasks, on their own schemas and fixtures
(humemdb#616), held out of training as a whole.

    uv run --no-project python -I -B agent.py <bench/agent-tasks> <out-folder>

Writes `<domain>.setup.sql` and `<domain>.tsv` for each domain: the tables as `run_humemdb.py` declares them (no
search index and no datetime preparation: a statement that needs one is recorded with its error), and each read
once, with its parameter values written into the text. The fixtures are a few rows, so these are small reads.
"""

import json
import pathlib
import re
import struct
import sys

TYPES = {"text": "STRING", "integer": "INT64", "datetime": "TIMESTAMPTZ", "vector4": "BLOB"}
READ = re.compile(r"^\s*(SELECT|WITH|MATCH)\b", re.I)
WRITE = re.compile(r"\b(CREATE|MERGE|SET|DELETE|INSERT|UPDATE|CALL)\b", re.I)
QUOTED = re.compile(r"'(?:\\.|''|[^'\\])*'")
# the replies were written when these two tables had other names
RENAMED = {"user_account": "User", "history_entry": "HistoryEntry"}


def jsonl(path):
    return [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]


def literal(v, cypher):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return ("true" if v else "false") if cypher else str(int(v))
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, str):
        return "'" + (v.replace("\\", "\\\\").replace("'", "\\'") if cypher else v.replace("'", "''")) + "'"
    if isinstance(v, list):
        return "[" + ", ".join(literal(x, cypher) for x in v) + "]"
    raise ValueError(v)


def inline(text, params):
    cypher = text.lstrip().upper().startswith("MATCH")
    if not params:
        return text
    if isinstance(params, dict):
        return re.sub(r"\$(\w+)", lambda m: literal(params[m.group(1)], cypher), text)
    left = list(params)
    return re.sub(r"\?\d*", lambda m: literal(left.pop(0), cypher), text)


def setup(spec, fixture):
    lines = []
    for label, n in spec["nodes"].items():
        columns = ", ".join(f"`{c}` {TYPES[t]}" for c, t in n["columns"].items())
        lines.append(f"CREATE NODE TABLE `{label}` ({columns}, PRIMARY KEY (`id`))")
    for kind, r in spec["relationships"].items():
        key = ["id"] if "id" in r["columns"] else ["src", "dst", *r["columns"]]
        key = ", ".join(f"`{c}`" for c in key)
        if not r["columns"]:
            ends = ", ".join(
                f"`{end}` TEXT NOT NULL REFERENCES `{label}` (`id`)"
                for end, label in (("src", r["from"]), ("dst", r["to"]))
            )
            lines.append(f"CREATE TABLE `{kind}` ({ends}, PRIMARY KEY ({key}))")
        else:
            columns = ", ".join(f"`{c}` {TYPES[t]}" for c, t in r["columns"].items())
            lines.append(f"CREATE REL TABLE `{kind}` (FROM `{r['from']}` TO `{r['to']}`, {columns})")
            lines.append(f"CREATE UNIQUE INDEX `{r['table']}_key` ON `{r['table']}` ({key})")
    vectors = {(n["table"], c) for n in spec["nodes"].values() for c, t in n["columns"].items() if t == "vector4"}
    tables = {n["table"]: list(n["columns"]) for n in spec["nodes"].values()}
    tables.update({r["table"]: ["src", "dst", *r["columns"]] for r in spec["relationships"].values()})
    for table, columns in tables.items():
        for row in fixture[table]:
            values = []
            for c in columns:
                if (table, c) in vectors and row[c] is not None:
                    values.append("X'" + struct.pack(f"<{len(row[c])}f", *row[c]).hex() + "'")
                else:
                    values.append(literal(row[c], False).replace("\n", " "))
            names = ", ".join(f"`{c}`" for c in columns)
            lines.append(f"INSERT INTO `{table}` ({names}) VALUES ({', '.join(values)})")
    return lines


def main(tasks, out):
    tasks, out = pathlib.Path(tasks), pathlib.Path(out)
    out.mkdir(parents=True, exist_ok=True)
    spec = json.loads((tasks / "schema.json").read_text(encoding="utf-8"))
    # the heldout set has its own rows in the same schemas: its statements go to databases of their own
    for part, folder in (("first", tasks), ("heldout", tasks / "heldout")):
        fixtures = json.loads((folder / "fixtures.json").read_text(encoding="utf-8"))
        domain_of = {t["id"]: t["schema"] for t in jsonl(folder / "tasks.jsonl")}
        seen, found = set(), {d: [] for d in spec}
        for f in sorted(tasks.glob(f"gate/*/**/{part}/statements.jsonl")):
            for reply in jsonl(f):
                try:
                    statements = json.loads(reply["response"])["statements"]
                    for s in statements:
                        text = " ".join(inline(s["text"], s.get("params")).split()).rstrip("; ")
                        d = domain_of[reply["task_id"]]
                        for old, new in RENAMED.items():
                            text = re.sub(rf"\b{old}\b", new, text)
                        # a vector search stays on SQLite: there is no choice to study
                        read = READ.match(text) and not WRITE.search(QUOTED.sub("''", text)) and "vec1_" not in text
                        if read and (d, text) not in seen:
                            seen.add((d, text))
                            found[d].append(f"agent\t{part}-{d}-{reply['task_id']}-{len(found[d])}\t{text}")
                except (KeyError, ValueError, TypeError, IndexError):
                    continue
        for domain, lines in found.items():
            name = f"{part}-{domain}"
            (out / f"{name}.tsv").write_text("".join(x + "\n" for x in lines), encoding="utf-8")
            (out / f"{name}.setup.sql").write_text(
                "".join(x + "\n" for x in setup(spec[domain], fixtures[domain])), encoding="utf-8"
            )
            print(f"{name}: {len(lines)} reads")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
