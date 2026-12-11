"""The agent check of #511: an agent gets the documentation section "Declaring a graph in graph
terms" and a small graph task, and sets the schema up statement by statement through a real
HumemDB connection, up to 3 repair rounds. Each refusal is fed back as HumemDB wrote it.

    ANTHROPIC_API_KEY=... uv run --with anthropic --with <wheel> python agent_check.py MODELS N

Every call is logged in ledger.jsonl before the next one; the run stops at the cap.
"""
import json
import pathlib
import re
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import anthropic
import humemdb

HERE = pathlib.Path(__file__).parent
ROOT = HERE.parents[3]
sys.path.insert(0, str(HERE.parent))
from tasks import PROP_ALIASES, TASKS  # noqa: E402

RAW = HERE / "raw"
RAW.mkdir(exist_ok=True)
LEDGER = HERE / "ledger.jsonl"
# USD per million tokens, input and output (the claude-api skill table of 2026-11-03)
PRICE = {"claude-haiku-5-5": (0.10, 0.50), "claude-sonnet-5-5": (2.00, 10.00)}
CAP = 3.0
USE = ["people", "documents", "memories", "shop", "projects"]
lock = threading.Lock()
_client = None


def client_():
    global _client
    if _client is None:
        _client = anthropic.Anthropic()
    return _client


def docs_section() -> str:
    text = (ROOT / "docs/mapping.md").read_text()
    a = text.index("## Declaring a graph in graph terms")
    b = text.index("## The inferred mapping")
    return text[a:b].strip()


def spent() -> float:
    if not LEDGER.exists():
        return 0.0
    return sum(json.loads(x)["usd"] for x in LEDGER.read_text().splitlines() if x.strip())


SYSTEM = (
    "You set up a graph database for a user. You only know what the documentation page below says. "
    "You send statements through a Python connection, `conn.cypher(statement)`, to an empty database."
)


# cell "page": the task alone. Cell "constraints": the user's code base declares schemas with Neo4j
# constraints, the form that agents write most often unprompted (#514), so the loop is the one that
# the refusals serve.
FORMS = {
    "page": "",
    "constraints": (
        "Write the schema the way the rest of the user's code does, with Neo4j constraints "
        "(`CREATE CONSTRAINT FOR (n:Label) REQUIRE n.property ...`).\n\n"
    ),
    # a stress cell: the constraint form for every statement, relationships included, which is
    # the one place where HumemDB must refuse
    "constraints_only": (
        "Write every statement as a Neo4j constraint, relationships included "
        "(`CREATE CONSTRAINT FOR ()-[r:TYPE]-() REQUIRE r.property IS :: TYPE`): the user's tooling "
        "reads no other form.\n\n"
    ),
}

# the same prompt, run again after #520: a script that ran with notices is answered with them
FORMS["constraints_only_notice"] = FORMS["constraints_only"]


def first_prompt(task: str, form: str) -> str:
    return (
        f"Documentation:\n\n{docs_section()}\n\n---\n\n{FORMS[form]}Task: {TASKS[task]['text']}\n\n"
        "Declare the schema for this data in the database: the types of the properties, a key for "
        "every label, and for every relationship the labels it connects. Use exactly the label, "
        "relationship, and property names given. Reply with the statements in one code block, each "
        "ending with a semicolon, and nothing else."
    )


def statements(reply: str) -> list[str]:
    m = re.search(r"```[a-zA-Z]*\n(.*?)```", reply, re.S)
    body = m.group(1) if m else reply
    body = re.sub(r"--[^\n]*|//[^\n]*", "", body)
    return [s.strip() for s in body.split(";") if s.strip()]


def run_script(conn, script: list[str]):
    """Run statement by statement; stop at the first refusal. Returns (accepted, refused, notices)."""
    accepted, notices = [], []
    for s in script:
        try:
            notices += conn.cypher(s).notices
        except Exception as e:  # noqa: BLE001 - the text is what the agent sees
            return accepted, (s, str(e)), notices
        accepted.append(s)
    return accepted, None, notices


CLASSES = [
    ("relationship constraint refused, CREATE REL TABLE named", r"has no declaration"),
    ("end label has no table, CREATE NODE TABLE named", r"has no table"),
    ("node table needs a key", r"needs a primary key"),
    ("table or label declared already", r"declared already"),
    ("property not declared, ALTER TABLE named", r"ALTER TABLE \w+ ADD"),
    ("key naming needs an empty table", r"holds rows"),
    ("type not built", r"is not built"),
    ("type conflicts with the declared one", r"nothing is changed"),
    ("relationship has several pairs or a multiplicity", r"one relationship table per pair|multiplicity"),
    ("not Cypher or not a statement of the page", r"Syntax|syntax|expected"),
]


def classify(msg: str) -> str:
    for name, rx in CLASSES:
        if re.search(rx, msg):
            return name
    return "other"


def followed(cls: str, refused_stmt: str, msg: str, next_accepted: list[str]) -> bool:
    """Whether the answer after a refusal holds the statement that the refusal named. Only the
    statements that HumemDB accepted count: prose or a statement that failed is not followed."""
    joined = "\n".join(next_accepted)
    if cls.startswith("relationship constraint"):
        t = re.search(r"relationship type (\w+) has no declaration", msg)
        return bool(t and re.search(rf"CREATE REL TABLE\s+{t.group(1)}\b", joined, re.I))
    if cls.startswith("end label"):
        t = re.search(r"node label (\w+) has no table", msg)
        return bool(t and re.search(rf"CREATE NODE TABLE\s+{t.group(1)}\b", joined, re.I))
    if cls.startswith("property not declared"):
        return bool(re.search(r"ALTER TABLE", joined, re.I))
    return bool(next_accepted) and next_accepted != [refused_stmt]


def inspect(conn, task: str) -> dict:
    spec = TASKS[task]
    sqlite = {r[0].lower(): r[0] for r in conn.execute(
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'humemdb\\_%' ESCAPE '\\' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'")}
    graph = conn.property_graph()

    def column_type(table: str, column: str) -> str:
        # the column is written bare or quoted ("x", `x`) by the property graph
        q = rf"""["`]?{re.escape(column)}["`]?"""
        # only the entry of this table: another table's cast must not type this column
        entry = next((e for e in re.split(r"\n {4}(?=\S)", graph) if re.match(rf"""["`]?{re.escape(table)}["`]?\b""", e, re.I)), "")
        m = re.search(rf"CAST\({q} AS ([A-Z ]+)\) AS {q}", entry, re.I)
        if m:
            return m.group(1).upper()
        for r in conn.execute(f"SELECT name, type FROM pragma_table_info('{table}')"):
            if r[0].lower() == column.lower():
                return r[1].upper()
        return ""

    ok_type = {
        "int": lambda t: "INT" in t,
        "str": lambda t: t in ("TEXT", "STRING", "VARCHAR"),
        "float": lambda t: t in ("REAL", "FLOAT", "DOUBLE"),
        "bool": lambda t: "BOOL" in t,
        "date": lambda t: "DATE" in t or "TIMESTAMP" in t or "INT" in t,
    }
    out = {"typed": 0, "props": 0, "keyed": 0, "labels": 0, "ends": 0, "rels": 0, "indexed": 0}
    for label, n in spec["nodes"].items():
        out["labels"] += 1
        table = sqlite.get(label.lower())
        if not table:
            out["props"] += len(n["props"])
            continue
        for p, fam in n["props"].items():
            out["props"] += 1
            names = (p, *PROP_ALIASES.get(p, ()))
            for nm in names:
                t = column_type(table, nm)
                if t and ok_type[fam](t):
                    out["typed"] += 1
                    break
        pk = {r[0].lower() for r in conn.execute(f"SELECT name FROM pragma_table_info('{table}') WHERE pk > 0")}
        uniq = []
        for ix in conn.execute(f"SELECT name FROM pragma_index_list('{table}') WHERE \"unique\" = 1").fetchall():
            uniq.append({r[0].lower() for r in conn.execute(f"SELECT name FROM pragma_index_info('{ix[0]}')")})
        key = {k.lower() for k in n["key"]}
        if pk == key or key in uniq:
            out["keyed"] += 1
    for rel, (a, b, props) in spec["rels"].items():
        out["rels"] += 1
        table = sqlite.get(rel.lower())
        if not table:
            out["props"] += len(props)
            continue
        for p, fam in props.items():
            out["props"] += 1
            t = column_type(table, p)
            out["typed"] += bool(t and ok_type[fam](t))
        fks = conn.execute(f"SELECT \"from\", \"table\" FROM pragma_foreign_key_list('{table}')").fetchall()
        tables = sorted(f[1].lower() for f in fks)
        if tables == sorted([a.lower(), b.lower()]):
            out["ends"] += 1
            cols = [f[0] for f in fks]
            if all(
                "SEARCH" in "".join(str(r[3]) for r in conn.execute(f"EXPLAIN QUERY PLAN SELECT * FROM {table} WHERE {c} = 1"))
                and "SCAN" not in "".join(str(r[3]) for r in conn.execute(f"EXPLAIN QUERY PLAN SELECT * FROM {table} WHERE {c} = 1"))
                for c in cols
            ):
                out["indexed"] += 1
    out["full"] = (
        out["typed"] == out["props"]
        and out["keyed"] == out["labels"]
        and out["ends"] == out["rels"]
        and out["indexed"] == out["rels"]
    )
    return out


def call(model: str, messages: list[dict], tag: str) -> str:
    with lock:
        if spent() >= CAP:
            raise SystemExit("cap reached")
    r = client_().messages.create(model=model, max_tokens=4000, system=SYSTEM, messages=messages)
    u = r.usage
    pin, pout = PRICE[model]
    usd = (u.input_tokens * pin + u.output_tokens * pout) / 1e6
    with lock:
        with LEDGER.open("a") as f:
            f.write(json.dumps({"call": tag, "model": model, "in": u.input_tokens, "out": u.output_tokens, "usd": round(usd, 6)}) + "\n")
    return "".join(b.text for b in r.content if b.type == "text")


def mark_followed(rounds: list[dict]) -> None:
    """A refusal is followed when the next round accepted what it named."""
    for k, rec in enumerate(rounds[:-1]):
        ref = rec.get("refused")
        if ref:
            ref["followed"] = followed(ref["class"], ref["statement"], ref["message"], rounds[k + 1]["accepted"])


def rescore(path: pathlib.Path) -> None:
    """Replay the accepted statements of a record in order into a fresh database and score again
    (no model call). The recorded notices, refusals and replies stay as the agent saw them."""
    rec = json.loads(path.read_text())
    conn = humemdb.connect(":memory:")
    for rd in rec["rounds"]:
        for s in rd["accepted"]:
            conn.cypher(s)
        rd["score"] = inspect(conn, rec["task"])
    mark_followed(rec["rounds"])
    rec["full"] = rec["rounds"][-1]["score"]["full"]
    rec["full_round"] = next((r["round"] for r in rec["rounds"] if r["score"]["full"]), None)
    path.write_text(json.dumps(rec, indent=1))


def sample(job):
    model, task, form, i = job
    path = RAW / f"{model}__{task}__{form}__{i}.json"
    if path.exists():
        return
    conn = humemdb.connect(":memory:")
    messages = [{"role": "user", "content": first_prompt(task, form)}]
    rounds, accepted_all = [], []
    for r in range(4):  # the first answer and up to 3 repairs
        reply = call(model, messages, f"{model}/{task}/{form}/{i}/r{r}")
        script = statements(reply)
        accepted, refused, notices = run_script(conn, script)
        accepted_all += accepted
        score = inspect(conn, task)
        rec = {"round": r, "script": script, "accepted": accepted, "notices": notices, "score": score}
        if refused:
            stmt, msg = refused
            rec["refused"] = {"statement": stmt, "message": msg, "class": classify(msg)}
        rounds.append(rec)
        if not refused and not (notices and r < 3):
            break
        if not refused:
            # a notice is the signal of a script that ran: the agent sees it and may send more
            messages += [
                {"role": "assistant", "content": reply},
                {
                    "role": "user",
                    "content": "HumemDB accepted every statement and gave these notices:\n" + "\n".join(notices)
                    + "\n\nSend the statements that are still to run, in one code block, each ending with a semicolon, "
                    "or an empty code block if nothing is left.",
                },
            ]
            continue
        messages += [
            {"role": "assistant", "content": reply},
            {
                "role": "user",
                "content": "HumemDB accepted these statements:\n" + "\n".join(accepted or ["(none)"])
                + ("\n\nIt gave these notices for them:\n" + "\n".join(notices) if notices else "")
                + f"\n\nIt refused this one and ran no later one:\n{stmt}\n\nIts answer:\n{msg}\n\n"
                "Send the statements that are still to run, in one code block, each ending with a semicolon.",
            },
        ]
    mark_followed(rounds)
    final = rounds[-1]["score"]
    path.write_text(json.dumps({"model": model, "task": task, "form": form, "sample": i, "rounds": rounds, "full": final["full"], "full_round": next((r["round"] for r in rounds if r["score"]["full"]), None)}, indent=1))


if __name__ == "__main__":
    if sys.argv[1] == "rescore":
        for p in sorted(RAW.glob("*.json")):
            rescore(p)
        sys.exit(0)
    models = sys.argv[1].split(",")
    n = int(sys.argv[2])
    forms = sys.argv[3].split(",") if len(sys.argv) > 3 else ["page"]
    jobs = [(m, t, f, i) for m in models for f in forms for t in USE for i in range(n)]
    with ThreadPoolExecutor(5) as ex:
        list(ex.map(sample, jobs))
    print("total usd", round(spent(), 4))
