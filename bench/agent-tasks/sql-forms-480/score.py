"""Scores the statements of #480 mechanically, by execution where an engine can run the form.

    uv run --no-project --python 3.12 --with ../../../dist/humemdb-X.whl --with "psycopg[binary]==3.3.3" \
        python score.py --statements statements.jsonl --out scores.jsonl [--reference]

Form A runs on PostgreSQL 18 with pgvector 1.0.0 (a pinned container). Form B runs on SQLite with a stand-in
`vector_distance` (exact scan, which the issue says is the result without an index); its CREATE VECTOR INDEX
is judged by shape only, since nothing runs it. Form C runs on the HumemDB wheel as it is, with the index name
of the issue (`memory_embedding(...)`) rewritten to the table that the wheel creates for it
(`humemdb_vec_memory_embedding(...)`). Verdicts: right, wrong (ran, wrong rows or no usable index), error
(a statement failed: the message is kept), invalid_reply (no JSON object with statements).

The statements are written by a model, so the scorer fences them (#570): form A runs as a non-superuser role that
owns the fixture table and nothing else, refuses transaction control, and the fixture (row count and checksum) is
checked before each answer; form B runs under a SQLite authorizer that refuses ATTACH, DETACH and PRAGMA writes.
"""

import argparse
import json
import re
import sqlite3
import struct
import subprocess
import sys
import time

import kit

IMAGE = "pgvector/pgvector@sha256:63e9cea029fb69c2afb405eadc3e39e40d0619028d7745d203c04fd3352d3f2d"  # 1.0.0-pg18
PG_PASSWORD = "bench480"
SCORER_ROLE = "scorer480"
SCORER_PASSWORD = "scorer480"
TOL = 1e-3


# ---------------------------------------------------------------- postgres
class Pg:
    def __init__(self):
        import psycopg

        self.psycopg = psycopg
        out = subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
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
        self.admin.execute("CREATE EXTENSION vector")
        # The role the answers run as: not a superuser, no role memberships (so no COPY ... PROGRAM, no server files),
        # and the owner of the fixture table, since CREATE INDEX needs ownership of the table and CREATE on its schema.
        self.admin.execute(
            f"CREATE ROLE {SCORER_ROLE} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
            f"PASSWORD '{SCORER_PASSWORD}'"
        )
        self.admin.execute(f"GRANT USAGE, CREATE ON SCHEMA public TO {SCORER_ROLE}")
        self.admin.execute(
            f"CREATE TABLE memory(id integer PRIMARY KEY, owner text, kind text, created text, text text, embedding vector({kit.DIM}))"
        )
        for r in kit.ROWS:
            self.admin.execute(
                "INSERT INTO memory VALUES (%s,%s,%s,%s,%s,%s)",
                (r["id"], r["owner"], r["kind"], r["created"], r["text"], kit.vec_json(r["embedding"])),
            )
        self.admin.execute(f"ALTER TABLE memory OWNER TO {SCORER_ROLE}")
        self.conn = psycopg.connect(
            host="127.0.0.1",
            port=self.port,
            dbname="postgres",
            user=SCORER_ROLE,
            password=SCORER_PASSWORD,
            autocommit=True,
        )
        self.version = self.admin.execute(
            "SELECT version(), (SELECT extversion FROM pg_extension WHERE extname='vector')"
        ).fetchone()
        self.fixture = self.fixture_state()

    def fixture_state(self):
        """Row count and a checksum of every column of the fixture, read as the administrator."""
        return self.admin.execute(
            "SELECT count(*), md5(string_agg(row_to_json(m)::text, E'\\n' ORDER BY m.id)) FROM memory m"
        ).fetchone()

    def check_fixture(self, what):
        """One answer must not change the data the next one is scored on: stop the run when it did."""
        now = self.fixture_state()
        if now != self.fixture:
            raise SystemExit(f"the fixture changed before {what}: {self.fixture} then {now}")

    def stop(self):
        subprocess.run(["docker", "stop", self.cid], capture_output=True)


TXN_CONTROL = re.compile(
    r"(?:^|;)\s*(?:BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|END|ABORT|START\s+TRANSACTION|PREPARE\s+TRANSACTION)\b",
    re.I,
)


def strip_sql(text):
    """The statement with comments and quoted text blanked, in one left-to-right pass as PostgreSQL reads it:
    `--` to the end of the line, nested `/* */`, `'...'` with `''`, `"..."` and `$tag$...$tag$`."""
    out, i, n = [], 0, len(text)
    while i < n:
        two = text[i : i + 2]
        if two == "--":
            j = text.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif two == "/*":
            depth, i = 1, i + 2
            while i < n and depth:
                if text[i : i + 2] == "/*":
                    depth, i = depth + 1, i + 2
                elif text[i : i + 2] == "*/":
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            out.append(" ")
        elif text[i] in "'\"":
            q, i = text[i], i + 1
            while i < n:
                if text[i] == q:
                    if text[i + 1 : i + 2] == q:
                        i += 2
                        continue
                    break
                i += 1
            i += 1
            out.append(" ")
        elif text[i] == "$" and (m := re.compile(r"\$(?:[A-Za-z_]\w*)?\$").match(text, i)):
            j = text.find(m.group(0), m.end())
            i = n if j < 0 else j + len(m.group(0))
            out.append(" ")
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def refuse_transaction_control(text):
    """A scored answer runs inside the scorer's own transaction, which it must not end or nest."""
    if TXN_CONTROL.search(strip_sql(text)):
        raise ValueError("transaction control is refused in an answer")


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


# ---------------------------------------------------------------- sqlite stand-in for form B
def to_floats(x):
    if isinstance(x, (bytes, bytearray)):
        return list(struct.unpack(f"{len(x) // 4}f", x))
    return [float(t) for t in json.loads(x)]


def vector_distance(a, b, metric):
    if a is None or b is None:
        return None
    if metric not in ("cosine", "l2"):
        raise ValueError(f"unknown metric {metric!r}: use 'cosine' or 'l2'")
    return kit.distance(to_floats(a), to_floats(b), metric)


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


def b_authorizer(action, arg1, arg2, dbname, source):
    """Form B reaches no file: ATTACH, DETACH and a PRAGMA that sets a value are refused."""
    if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA and arg2 is not None and arg1.lower() not in B_PRAGMA_READS:
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def sqlite_b():
    db = sqlite3.connect(":memory:")
    db.create_function("vector_distance", 3, vector_distance, deterministic=True)
    db.create_function("vec1_from_json", 1, lambda s: pack(to_floats(s)), deterministic=True)
    db.execute(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, owner TEXT, kind TEXT, created TEXT, text TEXT, embedding BLOB)"
    )
    db.executemany(
        "INSERT INTO memory VALUES (?,?,?,?,?,?)",
        [(r["id"], r["owner"], r["kind"], r["created"], r["text"], pack(r["embedding"])) for r in kit.ROWS],
    )
    db.set_authorizer(b_authorizer)  # after the fixture is built, before any answer runs
    return db


# ---------------------------------------------------------------- humemdb for form C
def humemdb_c(index=True):
    import humemdb

    c = humemdb.connect(":memory:")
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
    return c


def qmark(text, params):
    """:name to ? with the values in order, for a driver that takes qmark only."""
    values = []

    def sub(m):
        if m.group(1) in params:
            values.append(params[m.group(1)])
            return "?"
        return m.group(0)

    return re.sub(r"(?<![:\w]):([A-Za-z_]\w*)", sub, text), values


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
        with pg.conn.transaction(force_rollback=True):
            cur = pg.conn.cursor()
            cur.execute("SET LOCAL statement_timeout = '10s'")
            for s in stmts:
                refuse_transaction_control(s["text"])
                cur.execute(pg_bind(s["text"], params))
                rows = cur.fetchall() if cur.description else rows
    elif form == "B":
        db = sqlite_b()
        for s in stmts:
            # the index of the task exists: an idempotent CREATE VECTOR INDEX of it is a no-op, as in the other forms
            m = B_INDEX.match(s["text"])
            if m and m.group("ine") and m.group("name") == "memory_embedding" and m.group("metric").lower() == "cosine":
                continue
            cur = db.execute(s["text"], params)
            rows = cur.fetchall() if cur.description else rows
    else:
        c = humemdb_c()
        for s in stmts:
            if s.get("language") == "cypher":
                if C_INDEX.match(s["text"]):  # the index of the task exists: run it, a malformed one raises
                    c.cypher(s["text"])
                    continue
                raise ValueError("a search was written in Cypher")
            text, values = qmark(rewrite_c(s["text"]), params)
            cur = c.execute(text, values)
            rows = cur.fetchall() if cur.description else rows
    if rows is None:
        return "wrong", "no statement returned rows"
    return check_rows(task, [tuple(r) for r in rows])


C_INDEX = re.compile(
    r"^\s*CREATE\s+VECTOR\s+INDEX\s+memory_embedding\s+IF\s+NOT\s+EXISTS\s+FOR\s*\(\s*\w+\s*:\s*memory\s*\)"
    r"\s+ON\s+\w+\.embedding\b.*?['\"]cosine['\"]\s*\}?\s*\}?\s*;?\s*$",
    re.I | re.S,
)

B_INDEX = re.compile(
    r"^\s*CREATE\s+VECTOR\s+INDEX\s+(?P<ine>IF\s+NOT\s+EXISTS\s+)?(?P<name>\w+)\s+ON\s+memory\s*\(\s*embedding\s*\)\s*"
    r"WITH\s*\(\s*metric\s*=\s*'(?P<metric>[a-z0-9]+)'\s*\)\s*;?\s*$",
    re.I | re.S,
)


def score_index(form, task, stmts, pg):
    if form == "B":
        if len(stmts) != 1:
            return "wrong", f"{len(stmts)} statements, one CREATE VECTOR INDEX expected"
        m = B_INDEX.match(stmts[0]["text"])
        if not m:
            return "wrong", "not the shape CREATE VECTOR INDEX name ON memory(embedding) WITH (metric = '...')"
        if m.group("name") != task["name"] or m.group("metric").lower() != task["metric"]:
            return "wrong", f"name {m.group('name')!r} or metric {m.group('metric')!r} differs from the task"
        if task["twice"] and not m.group("ine"):
            return "wrong", "no IF NOT EXISTS, so the second run fails"
        return "right", "shape only"
    runs = 2 if task["twice"] else 1
    if form == "A":
        op, ops = ("<=>", "vector_cosine_ops") if task["metric"] == "cosine" else ("<->", "vector_l2_ops")
        with pg.conn.transaction(force_rollback=True):
            cur = pg.conn.cursor()
            cur.execute("SET LOCAL statement_timeout = '30s'")
            for _ in range(runs):
                for s in stmts:
                    refuse_transaction_control(s["text"])
                    cur.execute(s["text"])
            cur.execute(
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
            cur.execute("SET LOCAL enable_seqscan = off")
            cur.execute(f"EXPLAIN SELECT id FROM memory ORDER BY embedding {op} '{kit.PROBE_VECTOR}' LIMIT 10")
            plan = "\n".join(r[0] for r in cur.fetchall())
            if task["name"] not in plan:
                return "wrong", "the search of the same metric does not use the index"
        return "right", ""
    c = humemdb_c(index=False)
    for _ in range(runs):
        for s in stmts:
            if s.get("language") == "cypher":
                c.cypher(s["text"])
            else:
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
    if form == "A":
        pg.check_fixture(row["task_id"] + f" run {row['run']} {row['model']}")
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
    pg = Pg()
    try:
        print("postgres:", pg.version, file=sys.stderr)
        with open(args.out, "w", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(score_one(row, pg)) + "\n")
    finally:
        pg.stop()


if __name__ == "__main__":
    main()
