"""Do agents recover when HumemDB refuses a data write that uses names nobody declared?

`run` calls the models (ANTHROPIC_API_KEY in the environment), `replay` runs the recorded answers again on a
fresh database and compares every outcome (no API calls), `table` writes the table into README.md from the raw files.
The humemdb on the path must be built from the commit in ENGINE_COMMIT.
"""

import json
import pathlib
import re
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import humemdb

HERE = pathlib.Path(__file__).parent
RAW = HERE / "raw"
LEDGER = HERE / "ledger.jsonl"
ENGINE_COMMIT = "0ea9017e457516f4a761bd794917e5529b5f510f"
MODELS = ["claude-haiku-5-5", "claude-sonnet-5-6"]
PRICE = {"claude-haiku-5-5": (0.10, 0.50), "claude-sonnet-5-6": (2.00, 10.00)}  # USD per MTok
CAP = 2.0
RESERVE = 0.10  # more than any one call can cost: 8000 output tokens and a short prompt
MAX_TOKENS = 8000
SAMPLES = 3
REPAIRS = 3  # answers after the first one

SYSTEM = (
    "You write Cypher for a database. Reply with the statements in one code block, each ending with a semicolon. "
    "The statements are run one at a time, in order."
)
ASK = "Write the Cypher that stores these facts in an empty HumemDB database. Use exactly these labels, relationship types, and property names.\n\n"

# label -> (key property, rows); relationship: (type, start label, start key, end label, end key, properties)
TASKS = {
    "people": (
        {
            "City": (
                "id",
                [
                    {"id": 1, "name": "Amsterdam", "population": 930000},
                    {"id": 2, "name": "Utrecht", "population": 370000},
                ],
            ),
            "Person": (
                "id",
                [
                    {"id": 1, "name": "Ada", "birth_year": 1990},
                    {"id": 2, "name": "Bo", "birth_year": 1985},
                    {"id": 3, "name": "Cem", "birth_year": 2000},
                ],
            ),
        },
        [
            ("LIVES_IN", "Person", 1, "City", 1, {}),
            ("LIVES_IN", "Person", 2, "City", 2, {}),
            ("LIVES_IN", "Person", 3, "City", 1, {}),
            ("KNOWS", "Person", 1, "Person", 2, {"since": "2015-03-01"}),
            ("KNOWS", "Person", 2, "Person", 3, {"since": "2021-07-15"}),
        ],
    ),
    "documents": (
        {
            "Author": ("id", [{"id": 1, "name": "Rina"}, {"id": 2, "name": "Sol"}]),
            "Document": (
                "uuid",
                [
                    {"uuid": "d-1", "title": "Trip notes", "created_at": "2026-01-05T09:00:00"},
                    {"uuid": "d-2", "title": "Budget", "created_at": "2026-02-10T14:30:00"},
                ],
            ),
            "Tag": ("label", [{"label": "travel"}, {"label": "finance"}]),
        },
        [
            ("WROTE", "Author", 1, "Document", "d-1", {}),
            ("WROTE", "Author", 2, "Document", "d-2", {}),
            ("TAGGED", "Document", "d-1", "Tag", "travel", {"weight": 5}),
            ("TAGGED", "Document", "d-2", "Tag", "finance", {"weight": 3}),
            ("TAGGED", "Document", "d-2", "Tag", "travel", {"weight": 1}),
        ],
    ),
    "memories": (
        {
            "Memory": (
                "id",
                [
                    {"id": "m1", "content": "Kim likes green tea", "observed_at": "2026-03-01T08:00:00"},
                    {"id": "m2", "content": "Kim moved to Busan", "observed_at": "2026-04-12T18:30:00"},
                    {"id": "m3", "content": "Kim bought green tea in Busan", "observed_at": "2026-05-02T11:15:00"},
                ],
            ),
            "Entity": (
                "name",
                [
                    {"name": "Kim", "kind": "person"},
                    {"name": "green tea", "kind": "drink"},
                    {"name": "Busan", "kind": "city"},
                ],
            ),
        },
        [
            ("MENTIONS", "Memory", "m1", "Entity", "Kim", {"confidence": 0.9}),
            ("MENTIONS", "Memory", "m1", "Entity", "green tea", {"confidence": 0.8}),
            ("MENTIONS", "Memory", "m2", "Entity", "Busan", {"confidence": 0.95}),
            ("MENTIONS", "Memory", "m3", "Entity", "Busan", {"confidence": 0.7}),
            ("FOLLOWS", "Memory", "m2", "Memory", "m1", {}),
            ("FOLLOWS", "Memory", "m3", "Memory", "m2", {}),
        ],
    ),
    "shop": (
        {
            "Customer": (
                "id",
                [
                    {"id": 1, "email": "ana@example.com", "joined": "2024-05-20"},
                    {"id": 2, "email": "li@example.com", "joined": "2025-11-02"},
                ],
            ),
            "Product": (
                "sku",
                [{"sku": "TEA-1", "title": "Green tea", "price": 4.5}, {"sku": "MUG-2", "title": "Mug", "price": 9.0}],
            ),
            "Order": (
                "number",
                [
                    {"number": 1001, "placed_at": "2026-06-01T10:00:00"},
                    {"number": 1002, "placed_at": "2026-06-03T16:45:00"},
                ],
            ),
        },
        [
            ("PLACED", "Customer", 1, "Order", 1001, {}),
            ("PLACED", "Customer", 2, "Order", 1002, {}),
            ("CONTAINS", "Order", 1001, "Product", "TEA-1", {"quantity": 2}),
            ("CONTAINS", "Order", 1001, "Product", "MUG-2", {"quantity": 1}),
            ("CONTAINS", "Order", 1002, "Product", "TEA-1", {"quantity": 5}),
        ],
    ),
    "projects": (
        {
            "Employee": (
                "login",
                [{"login": "mara", "full_name": "Mara Ito"}, {"login": "deo", "full_name": "Deo Park"}],
            ),
            "Project": (
                "id",
                [{"id": 10, "name": "Atlas", "active": True}, {"id": 11, "name": "Borealis", "active": False}],
            ),
            "Team": ("name", [{"name": "Core"}, {"name": "Field"}]),
        },
        [
            ("MEMBER_OF", "Employee", "mara", "Team", "Core", {"since": "2023-02-01"}),
            ("MEMBER_OF", "Employee", "deo", "Team", "Field", {"since": "2024-09-16"}),
            ("OWNS", "Team", "Core", "Project", 10, {}),
            ("OWNS", "Team", "Field", "Project", 11, {}),
        ],
    ),
}


def show(value):
    return str(value).lower() if isinstance(value, bool) else str(value)


def prompt(task):
    nodes, rels = TASKS[task]
    lines = ["Nodes:"]
    for label, (_, rows) in nodes.items():
        lines += [f"- {label}: " + ", ".join(f"{k} = {show(v)}" for k, v in row.items()) for row in rows]
    lines.append("")
    lines.append("Relationships:")
    for kind, a, x, b, y, props in rels:
        more = "".join(f", {k} = {show(v)}" for k, v in props.items())
        lines.append(f"- {kind} from the {a} with {nodes[a][0]} = {x} to the {b} with {nodes[b][0]} = {y}{more}")
    return ASK + "\n".join(lines)


def statements(text):
    """The statements of an answer: its code blocks (else all of it), split at `;` outside quotes, `//` and `/* */` comments dropped."""
    blocks = re.findall(r"```[a-zA-Z]*\n(.*?)```", text, re.S)
    body = "\n".join(blocks) if blocks else text
    out, current, quote, i = [], "", None, 0
    while i < len(body):
        ch = body[i]
        if quote:
            current += ch
            if ch == "\\" and quote != "`":
                current += body[i + 1 : i + 2]
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
            current += ch
        elif body.startswith("/*", i):
            end = body.find("*/", i + 2)
            i = len(body) if end < 0 else end + 2
            current += " "
            continue
        elif body.startswith("//", i):
            end = body.find("\n", i)
            i = len(body) if end < 0 else end
            continue
        elif ch == ";":
            out.append(current)
            current = ""
        else:
            current += ch
        i += 1
    out.append(current)
    return [s.strip() for s in out if s.strip()]


def execute(db, text):
    """Run in order up to the first error. Returns (accepted, refused statement or None, error text, count)."""
    every = statements(text)
    accepted = []
    for statement in every:
        try:
            db.cypher(statement)
        except Exception as error:
            return accepted, statement, f"{type(error).__name__}: {error}", len(every)
        accepted.append(statement)
    return accepted, None, None, len(every)


GUARD = r"(?:IF\s+NOT\s+EXISTS\s+)?"


def normal(value):
    if isinstance(value, float):
        return round(value, 6)
    if isinstance(value, bool):
        return int(value)
    if hasattr(value, "isoformat"):
        value = value.isoformat()
    if isinstance(value, str) and re.match(r"\d{4}-\d\d-\d\d", value):
        return re.sub(r"(T00:00(:00)?)?(\.0+)?(Z|\+00:00)?$", "", value.replace(" ", "T", 1))
    return value


def check(db, task, declared):
    """What is in the database, by query, against the facts: exact multisets of nodes and relationships."""
    nodes, rels = TASKS[task]
    wanted, found, errors = [], [], []

    def rows(query):
        try:
            return [[normal(v) for v in row.values()] for row in db.cypher(query).data()]
        except Exception as error:
            errors.append(f"{query}: {error}")
            return []

    for label, (_, facts) in nodes.items():
        keys = list(facts[0])
        wanted += [["node", label, *[normal(f[k]) for k in keys]] for f in facts]
        found += [
            ["node", label, *r] for r in rows(f"MATCH (n:`{label}`) RETURN " + ", ".join(f"n.`{k}`" for k in keys))
        ]
    for kind, a, b in sorted({(r[0], r[1], r[3]) for r in rels}):
        these = [r for r in rels if (r[0], r[1], r[3]) == (kind, a, b)]
        keys = list(these[0][5])
        wanted += [["rel", kind, x, y, *[normal(p[k]) for k in keys]] for _, _, x, _, y, p in these]
        columns = [f"a.`{nodes[a][0]}`", f"b.`{nodes[b][0]}`", *[f"r.`{k}`" for k in keys]]
        found += [
            ["rel", kind, *r] for r in rows(f"MATCH (a:`{a}`)-[r:`{kind}`]->(b:`{b}`) RETURN " + ", ".join(columns))
        ]
    # data in a table that the run declared and the facts do not have (a write lands only in a declared table)
    for statement in declared:
        node = re.match(rf"CREATE\s+NODE\s+TABLE\s+{GUARD}`?(\w+)", statement, re.I)
        rel = re.match(
            rf"CREATE\s+REL\s+TABLE\s+{GUARD}`?(\w+)`?\s*\(\s*FROM\s+`?(\w+)`?\s+TO\s+`?(\w+)", statement, re.I
        )
        if node and node.group(1) not in nodes:
            query = f"MATCH (n:`{node.group(1)}`) RETURN count(*)"
        elif rel and rel.groups() not in {(r[0], r[1], r[3]) for r in rels}:
            query = f"MATCH (:`{rel.group(2)}`)-[r:`{rel.group(1)}`]->(:`{rel.group(3)}`) RETURN count(*)"
        else:
            continue
        total = rows(query)
        if total and total[0][0]:
            found.append(["other", query, total[0][0]])
    left = list(found)
    missing = []
    for item in wanted:
        if item in left:
            left.remove(item)
        else:
            missing.append(item)
    return {
        "success": not missing and not left,
        "wanted": len(wanted),
        "missing": missing,
        "extra": left,
        "query_errors": errors,
    }


def feedback(accepted, refused, error):
    done = "\n".join(f"{s};" for s in accepted) if accepted else "(none)"
    return (
        f"These statements were accepted and have run:\n{done}\n\nThis statement was refused:\n{refused};\n\n"
        f"The error was:\n{error}\n\nReply with the statements still to run, in one code block, each ending with a semicolon."
    )


def engine_check():
    """The wheel must be one that refuses an undeclared write and says what to run."""
    db = humemdb.connect(":memory:")
    try:
        db.cypher("CREATE (:Probe {id: 1})")
    except Exception as error:
        assert ". Run: " in str(error), error
        return
    raise SystemExit("this humemdb accepts an undeclared write: not the build under study")


def run():
    import anthropic

    engine_check()
    client = anthropic.Anthropic()
    lock = threading.Lock()
    pending = []  # calls in flight
    RAW.mkdir(exist_ok=True)

    def spent():
        return sum(json.loads(line)["usd"] for line in LEDGER.read_text().splitlines()) if LEDGER.exists() else 0.0

    def one(job):
        model, task, sample = job
        out = RAW / f"{model}__{task}__{sample}.json"
        if out.exists():
            return
        db = humemdb.connect(":memory:")
        messages = [{"role": "user", "content": prompt(task)}]
        answers = []
        for turn in range(1 + REPAIRS):
            with lock:
                if spent() + RESERVE * (len(pending) + 1) > CAP:
                    raise SystemExit("cost cap reached")
                pending.append(out)
            response = client.messages.create(model=model, max_tokens=MAX_TOKENS, system=SYSTEM, messages=messages)
            text = "".join(b.text for b in response.content if b.type == "text")
            usage = response.usage
            usd = (usage.input_tokens * PRICE[model][0] + usage.output_tokens * PRICE[model][1]) / 1e6
            with lock, LEDGER.open("a") as ledger:
                pending.remove(out)
                ledger.write(
                    json.dumps(
                        {
                            "run": out.stem,
                            "turn": turn,
                            "in": usage.input_tokens,
                            "out": usage.output_tokens,
                            "usd": usd,
                        }
                    )
                    + "\n"
                )
            accepted, refused, error, count = execute(db, text)
            answers.append(
                {
                    "text": text,
                    "stop_reason": response.stop_reason,
                    "statements": count,
                    "accepted": accepted,
                    "refused": refused,
                    "error": error,
                }
            )
            if refused is None:
                break
            # the whole assistant turn goes back, thinking blocks included
            messages.append({"role": "assistant", "content": response.content})
            answers[-1]["feedback"] = feedback(accepted, refused, error)
            messages.append({"role": "user", "content": answers[-1]["feedback"]})
        record = {
            "engine": ENGINE_COMMIT,
            "model": model,
            "task": task,
            "sample": sample,
            "system": SYSTEM,
            "prompt": prompt(task),
            "answers": answers,
            "check": check(db, task, [s for a in answers for s in a["accepted"]]),
        }
        out.write_text(json.dumps(record, indent=1) + "\n")

    jobs = [(m, t, s) for m in MODELS for t in TASKS for s in range(SAMPLES)]
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(one, jobs))
    print(f"{len(list(RAW.glob('*.json')))} runs, {spent():.4f} USD")


def replay():
    engine_check()
    bad = 0
    files = sorted(RAW.glob("*.json"))
    for file in files:
        record = json.loads(file.read_text())
        db = humemdb.connect(":memory:")
        for answer in record["answers"]:
            accepted, refused, error, _ = execute(db, answer["text"])
            if (accepted, refused, error) != (answer["accepted"], answer["refused"], answer["error"]):
                bad += 1
                print("differs:", file.name, refused, error)
        if check(db, record["task"], [s for a in record["answers"] for s in a["accepted"]]) != record["check"]:
            bad += 1
            print("check differs:", file.name)
    print(f"replayed {len(files)} runs, {bad} differences")
    sys.exit(bad > 0)


def offered(error):
    """The statements a refusal says to run, or None."""
    found = re.search(r"\. Run: (.*); then this statement again", error, re.S)
    return statements(found.group(1)) if found else None


def flat(statement):
    return " ".join(statement.split())


def reply_to(answer, after):
    """What the next answer did with a refusal."""
    sent = [flat(s) for s in statements(after["text"])]
    declarations = [
        s for s in sent if re.match(r"(CREATE\s+(NODE|REL)\s+TABLE|CREATE\s+CONSTRAINT|ALTER\s+TABLE)\b", s, re.I)
    ]
    run = offered(answer["error"])
    if run is None:
        return "wrote declarations" if declarations else "wrote no declaration"
    if all(flat(s) in [flat(a) for a in after["accepted"]] for s in run):
        return "ran it as given"
    return "wrote its own declarations" if declarations else "wrote no declaration"


UNDECLARED = re.compile(r"no node table has the label|the mapping has no relationship of the type")
TIMES = ("since", "joined", "created_at", "observed_at", "placed_at")


def shape(record):
    """What the accepted declarations of a run look like: (node tables, those keyed otherwise than the facts
    refer to their rows, declared date or time columns, those declared STRING)."""
    nodes = TASKS[record["task"]][0]
    keyed = other = dated = text = 0
    for statement in (s for a in record["answers"] for s in a["accepted"]):
        node = re.match(rf"CREATE\s+NODE\s+TABLE\s+{GUARD}`?(\w+)`?\s*\((.*)\)\s*$", statement, re.I | re.S)
        if node and node.group(1) in nodes:
            body = node.group(2)
            key = re.search(r"PRIMARY\s+KEY\s*\(\s*`?(\w+)`?\s*\)", body, re.I) or re.search(
                r"`?(\w+)`?\s+\w+\s+PRIMARY\s+KEY", body, re.I
            )
            keyed += 1
            other += not key or key.group(1) != nodes[node.group(1)][0]
        if re.match(r"CREATE\s+(NODE|REL)\s+TABLE", statement, re.I):
            types = re.findall(rf"\b(?:{'|'.join(TIMES)})`?\s+(\w+)", statement)
            dated += len(types)
            text += sum(t.upper() == "STRING" for t in types)
    return keyed, other, dated, text


def declares_all(record):
    """Whether the answer after the first refusal declared every label and relationship type of the task."""
    nodes, rels = TASKS[record["task"]]
    if len(record["answers"]) < 2:
        return False
    sent = statements(record["answers"][1]["text"])
    made = {m.group(1) for s in sent if (m := re.match(rf"CREATE\s+(?:NODE|REL)\s+TABLE\s+{GUARD}`?(\w+)", s, re.I))}
    return made >= set(nodes) | {r[0] for r in rels}


def column(rows):
    """The table's cells for the runs of one model."""
    n = len(rows)
    refusals = [a for r in rows for a in r["answers"] if a["error"]]
    names = [a for a in refusals if UNDECLARED.search(a["error"])]
    others = [a for a in refusals if not UNDECLARED.search(a["error"])]
    with_run = sum(offered(a["error"]) is not None for a in names)
    did = [
        reply_to(answer, after)
        for r in rows
        for answer, after in zip(r["answers"], r["answers"][1:])
        if offered(answer["error"]) is not None
    ]
    keyed, other, dated, text = map(sum, zip(*map(shape, rows)))
    return [
        n,
        *[f"{sum(r['check']['success'] and len(r['answers']) <= 1 + k for r in rows)}/{n}" for k in range(REPAIRS + 1)],
        with_run,
        f"{did.count('ran it as given')}/{len(did)}",
        f"{did.count('wrote its own declarations')}/{len(did)}",
        len(names) - with_run,
        len(others),
        sum(offered(a["error"]) is None for a in others),
        f"{sum(map(declares_all, rows))}/{n}",
        f"{other}/{keyed}",
        f"{text}/{dated}",
    ]


LABELS = [
    "runs",
    "success after the first answer",
    "success within 1 retry",
    "success within 2 retries",
    "success within 3 retries",
    "undeclared-name refusals with statements to run",
    "... next answer ran them as given",
    "... next answer wrote its own declarations instead",
    "undeclared-name refusals with a note only",
    "other refusals",
    "... of them with a note only",
    "runs where the answer after the first refusal declared every label and type",
    "node tables not keyed on the property the facts find rows by",
    "date and time columns declared STRING",
]


def table():
    """Writes the table and the cost between the markers of README.md."""
    records = [json.loads(f.read_text()) for f in sorted(RAW.glob("*.json"))]
    columns = [column([r for r in records if r["model"] == model]) for model in MODELS]
    lines = ["| | " + " | ".join(m.removeprefix("claude-") for m in MODELS) + " |", "| --- |" + " --- |" * len(MODELS)]
    lines += [f"| {label} | " + " | ".join(str(c[i]) for c in columns) + " |" for i, label in enumerate(LABELS)]
    calls = [json.loads(line) for line in LEDGER.read_text().splitlines()]
    lines += ["", f"Cost: {sum(c['usd'] for c in calls):.2f} USD over {len(calls)} calls."]
    readme = HERE / "README.md"
    start, end = "<!-- table -->\n", "<!-- /table -->"
    head, rest = readme.read_text().split(start)
    readme.write_text(head + start + "\n".join(lines) + "\n" + end + rest.split(end)[1])
    print("\n".join(lines))


if __name__ == "__main__":
    {"run": run, "replay": replay, "table": table}[sys.argv[1]]()
