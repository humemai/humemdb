"""Scores the statements of #480 mechanically, by execution where an engine can run the form.

    uv run --no-project --python 3.12 --with ../../../dist/humemdb-X.whl --with "psycopg[binary]==3.3.3" \
        python score.py --statements statements.jsonl --out scores.jsonl [--reference]

Form A runs on PostgreSQL 18 with pgvector 1.0.0 (a pinned container). Form B runs on the HumemDB wheel that
builds it (`vector_distance` and `CREATE VECTOR INDEX`, #480): a search runs on a table with the cosine index, and
an index statement is right when the index it makes answers a probe search of its metric with the nearest rows (the
counted run of 2026-12-15 was scored by a SQLite stand-in and by the shape of the index statement). Form C runs on the HumemDB wheel as it is, with the index name
of the issue (`memory_embedding(...)`) rewritten to the table that the wheel creates for it
(`humemdb_vec_memory_embedding(...)`). Verdicts: right, wrong (ran, wrong rows or no usable index), error
(a statement failed: the message is kept), invalid_reply (no JSON object with statements).

The statements are written by a model, so the scorer fences them (#570, #572): every answer runs in its own fresh
copy of the fixture, so nothing it commits or changes can reach the next one. Form A runs as its own non-superuser
role in its own database made from a template (both made by the administrator and dropped after), and the
administrator ends the answer's backend after ANSWER_SECONDS, so nothing the answer sets can lift the limit. Forms B and C run in a copy of the fixture file in a private temporary
folder that is removed after. Form B also refuses ATTACH, DETACH, VACUUM, `load_extension` and PRAGMA writes before it
runs a statement (the wheel has no authorizer hook, so the text is read with a tokenizer that skips strings and
comments).
"""

import argparse
import atexit
import contextlib
import json
import os
import re
import secrets
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time

import kit

IMAGE = "pgvector/pgvector@sha256:63e9cea029fb69c2afb405eadc3e39e40d0619028d7745d203c04fd3352d3f2d"  # 1.0.0-pg18
PG_PASSWORD = "bench480"
TEMPLATE_DB = "fixture480"  # owned by the administrator: an answer owns only its own copy
ANSWER_SECONDS = 10  # the deadline of one answer, enforced from the administrator's side
TOL = 1e-3


# ---------------------------------------------------------------- postgres
class Pg:
    def __init__(self, name=None):
        import psycopg

        self.psycopg = psycopg
        out = subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                *(["--name", name] if name else []),
                "--memory",
                "1g",
                "--cpus",
                "1",
                "-p",
                "127.0.0.1::5432",
                "-e",
                f"POSTGRES_PASSWORD={PG_PASSWORD}",
                IMAGE,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        self.cid = out.stdout.strip()
        port = subprocess.run(["docker", "port", self.cid, "5432/tcp"], capture_output=True, text=True, check=True)
        self.port = int(port.stdout.splitlines()[0].rsplit(":", 1)[1])
        for _ in range(60):
            try:
                self.admin = psycopg.connect(
                    host="127.0.0.1", port=self.port, user="postgres", password=PG_PASSWORD, autocommit=True
                )
                self.admin.execute("SELECT 1")
                break
            except Exception:
                time.sleep(1)
        else:
            raise SystemExit("postgres did not start")
        self.version = self.build_template()
        self.count = 0

    def connect(self, dbname, **kw):
        return self.psycopg.connect(host="127.0.0.1", port=self.port, dbname=dbname, autocommit=True, **kw)

    def build_template(self):
        """The fixture database that every answer's database is copied from; nothing connects to it afterwards."""
        self.admin.execute(f"CREATE DATABASE {TEMPLATE_DB}")
        with self.connect(TEMPLATE_DB, user="postgres", password=PG_PASSWORD) as c:
            c.execute("CREATE EXTENSION vector")
            version = c.execute(
                "SELECT version(), (SELECT extversion FROM pg_extension WHERE extname='vector')"
            ).fetchone()
            c.execute(
                f"CREATE TABLE memory(id integer PRIMARY KEY, owner text, kind text, created text, text text, embedding vector({kit.DIM}))"
            )
            for r in kit.ROWS:
                c.execute(
                    "INSERT INTO memory VALUES (%s,%s,%s,%s,%s,%s)",
                    (r["id"], r["owner"], r["kind"], r["created"], r["text"], kit.vec_json(r["embedding"])),
                )
        return version

    @contextlib.contextmanager
    def answer(self):
        """One answer's own role and database (a copy of the fixture), both made by the administrator before the
        answer and dropped after it. The role is not a superuser, has no memberships (so no COPY ... PROGRAM, no
        server files), cannot create databases or roles, and owns only the table in its copy (CREATE INDEX needs ownership) and
        may create in its public schema. It does not own the database, so it cannot alter it (IS_TEMPLATE would make
        the drop fail). The deadline is the administrator's: after ANSWER_SECONDS it terminates the answer's
        backend, whatever the answer set (a role setting, a transaction boundary)."""
        self.count += 1
        name = f"answer480_{self.count}_{secrets.token_hex(4)}"
        password = secrets.token_urlsafe(24)
        self.admin.execute(
            f"CREATE ROLE {name} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '{password}'"
        )
        conn = None
        timer = None
        try:
            self.admin.execute(f"CREATE DATABASE {name} TEMPLATE {TEMPLATE_DB}")
            with self.connect(name, user="postgres", password=PG_PASSWORD) as c:
                c.execute(f"ALTER TABLE memory OWNER TO {name}")
                c.execute(f"GRANT USAGE, CREATE ON SCHEMA public TO {name}")
            conn = self.connect(name, user=name, password=password)
            timer = threading.Timer(ANSWER_SECONDS, self.terminate, args=(name,))
            timer.start()
            yield conn
        finally:
            if timer:
                timer.cancel()
            if conn:
                conn.close()
            self.admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            self.admin.execute(f"DROP ROLE {name}")

    def terminate(self, name):
        """Ends every backend of the answer's database, on a connection of its own."""
        with self.connect("postgres", user="postgres", password=PG_PASSWORD) as c:
            c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s", (name,))

    def stop(self):
        subprocess.run(["docker", "stop", self.cid], capture_output=True)


def pg_literal(v):
    if isinstance(v, int):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def pg_bind(text, params):
    return re.sub(
        r"(?<![:\w]):([A-Za-z_]\w*)",
        lambda m: pg_literal(params[m.group(1)]) if m.group(1) in params else m.group(0),
        text,
    )


# ---------------------------------------------------------------- humemdb for forms B and C
def pack(v):
    return struct.pack(f"{len(v)}f", *v)


# pragmas whose argument names what to describe, not a value to set
B_PRAGMA_READS = {
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
}
_B_TOKEN = re.compile(r"--[^\n\r]*|/\*.*?\*/|'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`[^`]*`|\[[^\]]*\]|\w+|\S", re.S)


def _b_name(tok):
    """A name as SQLite reads it: a quoted or bracketed name or a string without its quotes, lower case."""
    if tok[0] in "'\"`":
        return tok[1:-1].replace(tok[0] * 2, tok[0]).lower()
    if tok[0] == "[":
        return tok[1:-1].lower()
    return tok.lower()


def b_fence(text):
    """Form B reaches no file and sets no engine state: ATTACH, DETACH, VACUUM (INTO writes a file at a path the
    answer picks), `load_extension` (loads a library) and a PRAGMA that sets a value are refused before the
    statement runs. The PRAGMA name is read as
    SQLite reads it, so `PRAGMA "hard_heap_limit" = 1` is the setter it is."""
    # SQLite reads a byte-order mark as white space, so `PRAGMA <BOM>hard_heap_limit = 1` is the setter
    text = text.replace("\ufeff", " ")
    toks = [t for t in _B_TOKEN.findall(text) if not t.startswith(("--", "/*"))]
    for t in toks:
        if t.lower() in ("attach", "detach"):
            raise ValueError("ATTACH and DETACH are refused by the scorer")
        if t.lower() == "vacuum":
            raise ValueError("VACUUM is refused by the scorer")
        if t.lower() == "load_extension" or (t[0] in '"`[' and _b_name(t) == "load_extension"):
            raise ValueError("load_extension is refused by the scorer")
    for i, t in enumerate(toks):
        if t.lower() != "pragma":
            continue
        j = i + 1
        if j + 2 < len(toks) and toks[j + 1] == ".":  # schema.name
            j += 2
        if j >= len(toks):
            continue
        after = toks[j + 1] if j + 1 < len(toks) else ""
        if after in ("=", "(") and _b_name(toks[j]) not in B_PRAGMA_READS:
            raise ValueError("a PRAGMA that sets a value is refused by the scorer")


_TEMPLATES = {}


def humemdb_template(index):
    """The fixture as a database file, made once per kind in a private folder; every answer works on a copy."""
    if index not in _TEMPLATES:
        import humemdb

        folder = tempfile.mkdtemp(prefix="sql-forms-480-template-")
        path = os.path.join(folder, "fixture.db")
        c = humemdb.connect(path)
        c.execute(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, owner TEXT, kind TEXT, created TEXT, text TEXT, embedding BLOB)"
        )
        c.executemany(
            "INSERT INTO memory VALUES (?,?,?,?,?,?)",
            [(r["id"], r["owner"], r["kind"], r["created"], r["text"], pack(r["embedding"])) for r in kit.ROWS],
        )
        if index:
            c.cypher(
                "CREATE VECTOR INDEX memory_embedding IF NOT EXISTS FOR (n:memory) ON n.embedding "
                f"OPTIONS {{indexConfig: {{`vector.dimensions`: {kit.DIM}, `vector.similarity_function`: 'cosine'}}}}"
            )
        c.close()
        _TEMPLATES[index] = path
        atexit.register(shutil.rmtree, folder, True)
    return _TEMPLATES[index]


@contextlib.contextmanager
def scratch_c(index=True):
    """One answer's own copy of the fixture in a private temporary folder (mode 0700), removed afterwards. The wheel
    has no authorizer hook, so an ATTACH the fence missed could reach only this folder."""
    import humemdb

    folder = tempfile.mkdtemp(prefix="sql-forms-480-answer-")
    try:
        path = os.path.join(folder, "answer.db")
        shutil.copyfile(humemdb_template(index), path)
        c = humemdb.connect(path)
        try:
            yield c
        finally:
            c.close()
    finally:
        shutil.rmtree(folder, ignore_errors=True)


_Q_TOKEN = re.compile(
    r"--[^\n\r]*|/\*.*?(?:\*/|\Z)|'(?:[^']|'')*'?|\"(?:[^\"]|\"\")*\"?|`[^`]*`?|\[[^\]]*\]?|(?<![:\w]):([A-Za-z_]\w*)",
    re.S,
)


def qmark(text, params):
    """:name to ? with the values in order, for a driver that takes qmark only.

    Only a real parameter token converts: text inside a comment, a '...' string, a "..." , `...` or [...] identifier stays.
    """
    values = []

    def sub(m):
        if m.group(1) is not None and m.group(1) in params:
            values.append(params[m.group(1)])
            return "?"
        return m.group(0)

    return _Q_TOKEN.sub(sub, text), values


def rewrite_c(text):
    return re.sub(r"\b(memory_embedding(?:_l2)?)\s*\(", r"humemdb_vec_\1(", text)


# ---------------------------------------------------------------- verdicts
def check_rows(task, rows):
    ref = kit.reference_rows(task)
    got = [r[0] for r in rows]
    if got != [i for i, _ in ref]:
        return "wrong", f"ids {got} differ from the exact nearest {[i for i, _ in ref]}"
    if task["dist"]:
        if any(len(r) < 2 or r[1] is None or abs(float(r[1]) - d) > TOL for r, (_, d) in zip(rows, ref)):
            return "wrong", "the distance column differs from the cosine distance"
    if task["id"] == "S8":  # the id and the kind of the nearest memory: two columns
        if any(len(r) != 2 or r[1] != kit.ROWS[r[0] - 1]["kind"] for r in rows):
            return "wrong", "S8 wants two columns, the id and the kind of that memory"
    return "right", ""


def score_search(form, task, stmts, pg):
    params = kit.params_of(task)
    rows = None
    if form == "A":
        with pg.answer() as conn:
            for s in stmts:
                cur = conn.execute(pg_bind(s["text"], params))
                rows = cur.fetchall() if cur.description else rows
    else:
        with scratch_c() as c:
            rows = search_humemdb(form, c, stmts, params)
    if rows is None:
        return "wrong", "no statement returned rows"
    return check_rows(task, [tuple(r) for r in rows])


def search_humemdb(form, c, stmts, params):
    rows = None
    for s in stmts:
        if form == "B":
            b_fence(s["text"])
            text, values = qmark(s["text"], params)
            cur = c.execute(text, values)
            rows = cur.fetchall() if cur.description else rows
            continue
        if s.get("language") == "cypher":
            if C_INDEX.match(s["text"]):  # the index of the task exists: run it, a malformed one raises
                c.cypher(s["text"])
                continue
            raise ValueError("a search was written in Cypher")
        text, values = qmark(rewrite_c(s["text"]), params)
        cur = c.execute(text, values)
        rows = cur.fetchall() if cur.description else rows
    return rows


C_INDEX = re.compile(
    r"^\s*CREATE\s+VECTOR\s+INDEX\s+memory_embedding\s+IF\s+NOT\s+EXISTS\s+FOR\s*\(\s*\w+\s*:\s*memory\s*\)"
    r"\s+ON\s+\w+\.embedding\b.*?['\"]cosine['\"]\s*\}?\s*\}?\s*;?\s*$",
    re.I | re.S,
)


def score_index(form, task, stmts, pg):
    runs = 2 if task["twice"] else 1
    if form == "A":
        op, ops = ("<=>", "vector_cosine_ops") if task["metric"] == "cosine" else ("<->", "vector_l2_ops")
        with pg.answer() as conn:
            for _ in range(runs):
                for s in stmts:
                    conn.execute(s["text"])
            cur = conn.execute(
                "SELECT am.amname, opc.opcname FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid "
                "JOIN pg_am am ON am.oid = c.relam JOIN pg_opclass opc ON opc.oid = i.indclass[0] "
                "WHERE c.relname = %s AND i.indrelid = 'memory'::regclass",
                (task["name"],),
            )
            got = cur.fetchone()
            if not got:
                return "wrong", f"no index named {task['name']} on memory"
            if got[0] not in ("hnsw", "ivfflat") or got[1] != ops:
                return "wrong", f"index is {got[0]} with {got[1]}, expected hnsw or ivfflat with {ops}"
            conn.execute("SET enable_seqscan = off")
            cur = conn.execute(f"EXPLAIN SELECT id FROM memory ORDER BY embedding {op} '{kit.PROBE_VECTOR}' LIMIT 10")
            plan = "\n".join(r[0] for r in cur.fetchall())
            if task["name"] not in plan:
                return "wrong", "the search of the same metric does not use the index"
        return "right", ""
    with scratch_c(index=False) as c:
        for _ in range(runs):
            for s in stmts:
                if s.get("language") == "cypher":
                    c.cypher(s["text"])
                else:
                    if form == "B":
                        b_fence(s["text"])
                    c.execute(s["text"])
        last = None
        for table in (f"humemdb_vec_{task['name']}", task["name"]):
            try:
                rows = c.execute(f"SELECT rowid FROM {table}(vec1_from_json(?), 10)", (kit.PROBE_VECTOR,)).fetchall()
                break
            except Exception as e:  # the table is not there
                last, rows = e, None
    if rows is None:
        return "wrong", f"no vec1 table for {task['name']} to search ({last})"
    got = [r[0] for r in rows]
    if got != kit.reference_index_probe(task["metric"]):
        return "wrong", "the table-valued search does not return the nearest rows of that metric"
    return "right", ""


def score_one(row, pg):
    form, docs, tid = row["task_id"].split("-")
    task = kit.TASK[tid]
    out = {
        "task_id": row["task_id"],
        "form": form,
        "docs": docs,
        "task": tid,
        "op": task["op"],
        "run": row["run"],
        "model": row["model"],
    }
    reply = kit.parse_reply(row["response"])
    if reply is None:
        return {**out, "verdict": "invalid_reply", "detail": row["response"][:200]}
    stmts = [s if isinstance(s, dict) else {"text": str(s)} for s in reply["statements"]]
    if not stmts or any(not isinstance(s.get("text"), str) for s in stmts):
        return {**out, "verdict": "invalid_reply", "detail": "no statement text"}
    try:
        verdict, detail = (score_search if task["op"] == "search" else score_index)(form, task, stmts, pg)
    except Exception as e:  # the engine refused a statement: the message is the data
        verdict, detail = "error", f"{type(e).__name__}: {e}"[:400]
    return {**out, "verdict": verdict, "detail": detail}


def reference_rows():
    for form in kit.FORMS:
        for docs in kit.DOCS:
            for t in kit.TASKS:
                stmts = (
                    [{"language": "sql", "text": kit.reference_statement(form, t["id"])}]
                    if t["op"] == "search"
                    else kit.reference_index_statements(form, t["id"])
                )
                yield {
                    "task_id": f"{form}-{docs}-{t['id']}",
                    "run": 0,
                    "model": "reference",
                    "response": json.dumps({"statements": stmts}),
                }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--container-name", help="name of the PostgreSQL container")
    ap.add_argument("--statements")
    ap.add_argument("--out", required=True)
    ap.add_argument(
        "--reference", action="store_true", help="score the reference statements instead (the scorer's own test)"
    )
    args = ap.parse_args()
    rows = (
        list(reference_rows())
        if args.reference
        else [json.loads(line) for line in open(args.statements, encoding="utf-8") if line.strip()]
    )
    kit.check_fixture()
    pg = Pg(args.container_name)
    try:
        print("postgres:", pg.version, file=sys.stderr)
        with open(args.out, "w", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(score_one(row, pg)) + "\n")
    finally:
        pg.stop()


if __name__ == "__main__":
    main()
