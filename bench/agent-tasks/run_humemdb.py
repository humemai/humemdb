"""Runs model-written statements through the installed HumemDB package and records the answers.

Each task and run gets a new database file in a process of its own: the tables of the schema as
prompt.py shows them, the data, the declared graph, and the search indexes. The statements of the
reply run in one transaction. This script reads schema.json, fixtures.json, tasks.jsonl, and the
statements file. It never opens the answers, and it judges nothing: score.py does.

    uv run --no-project --with <humemdb wheel> python run_humemdb.py \
        --statements statements.jsonl --out results.humemdb.jsonl

What the package refuses to set up is not an error of this script. It is listed in "setup_gaps" of
every result of that schema, and the statements run against what could be set up.
"""

import argparse
import datetime
import importlib.metadata
import json
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

import humemdb

import common
import score

# Longest time for one reply, set-up included. A reply that takes longer is an error of the reply.
TIMEOUT_SECONDS = 60
COLUMN_TYPES = {"text": "TEXT", "integer": "INTEGER", "datetime": "TEXT", "vector4": "BLOB"}
CAST_TYPES = {"datetime": "TIMESTAMP WITH TIME ZONE", "vector4": "JSON"}
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def load_inputs():
    tasks = {t["id"]: t for t in common.load_jsonl(common.SET / "tasks.jsonl")}
    return common.load_json("schema.json"), common.load_fixtures(), tasks


def declared_graph(spec):
    """The schema as the `CREATE PROPERTY GRAPH` statement that HumemDB takes: its node and
    relationship tables, with the column types that SQL does not say (datetimes and lists)."""

    def quote(name):
        return '"' + name.replace('"', '""') + '"'

    def properties(columns):
        if not columns:
            return "NO PROPERTIES"
        items = [
            f"CAST({quote(c)} AS {CAST_TYPES[t]}) AS {quote(c)}" if t in CAST_TYPES else quote(c)
            for c, t in columns.items()
        ]
        return "PROPERTIES (" + ", ".join(items) + ")"

    def end(label, column):
        return f"KEY ({quote(column)}) REFERENCES {quote(spec['nodes'][label]['table'])} (id)"

    nodes = [
        f"{quote(n['table'])} KEY (id) LABEL {quote(label)} {properties(n['columns'])}"
        for label, n in spec["nodes"].items()
    ]
    # a relationship table is keyed by its unique key, the same as its PRIMARY KEY
    edges = [
        f"{quote(r['table'])} KEY ({', '.join(quote(c) for c in common.relationship_key(r))}) "
        f"SOURCE {end(r['from'], 'src')} DESTINATION {end(r['to'], 'dst')} "
        f"LABEL {quote(kind)} {properties(r['columns'])}"
        for kind, r in spec["relationships"].items()
    ]
    return "CREATE PROPERTY GRAPH g VERTEX TABLES (" + ", ".join(nodes) + ") EDGE TABLES (" + ", ".join(edges) + ")"


def create_tables(conn, spec, fixture):
    for n in spec["nodes"].values():
        columns = ", ".join(
            f"`{c}` {COLUMN_TYPES[t]}" + (" PRIMARY KEY" if c == "id" else "") for c, t in n["columns"].items()
        )
        conn.execute(f"CREATE TABLE `{n['table']}` ({columns})")
    for r in spec["relationships"].values():
        columns = ", ".join(
            [
                "`src` TEXT",
                "`dst` TEXT",
                *(f"`{c}` {COLUMN_TYPES[t]}" for c, t in r["columns"].items()),
                "PRIMARY KEY (" + ", ".join(f"`{c}`" for c in common.relationship_key(r)) + ")",
            ]
        )
        conn.execute(f"CREATE TABLE `{r['table']}` ({columns})")
    vectors = vector_columns(spec)
    for table, columns in common.tables(spec).items():
        rows = [
            [
                struct.pack(f"={len(row[c])}f", *row[c]) if (table, c) in vectors and row[c] is not None else row[c]
                for c in columns
            ]
            for row in fixture[table]
        ]
        names = ", ".join(f"`{c}`" for c in columns)
        conn.executemany(f"INSERT INTO `{table}` ({names}) VALUES ({', '.join('?' * len(columns))})", rows)


def vector_columns(spec):
    return {(n["table"], c) for n in spec["nodes"].values() for c, t in n["columns"].items() if t == "vector4"}


def prepare_datetime(conn, pattern, column):
    """Runs the SQL that HumemDB asks for before it compares a datetime column (docs/dates.md).
    `pattern` binds `x` to the nodes or relationships that have the column."""
    query = f"MATCH {pattern} WHERE x.{column} >= $since RETURN count(*)"
    for _ in range(3):
        try:
            conn.cypher(query, {"since": EPOCH})
            return
        except humemdb.NotSupportedError as error:
            _, found, sql = str(error).partition("run: ")
            if not found:
                raise
            conn.executescript(sql)
    raise RuntimeError(f"{column} of {pattern} is still refused after the SQL that HumemDB named")


def create_indexes(conn, spec):
    """Creates the search indexes with HumemDB's schema commands. Returns what it refused."""
    gaps = []
    for i in spec["indexes"]:
        if i["kind"] == "fulltext":
            command = (
                f"CREATE FULLTEXT INDEX {i['name']} IF NOT EXISTS FOR (n:{i['label']}) ON EACH [n.{i['property']}]"
            )
        else:
            command = (
                f"CREATE VECTOR INDEX {i['name']} IF NOT EXISTS FOR (n:{i['label']}) ON n.{i['property']} "
                "OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}"
            )
        try:
            conn.cypher(command)
        except humemdb.NotSupportedError as error:
            gaps.append(f"{i['kind']} index {i['name']}: {error}")
    return gaps


def setup(path, spec, fixture):
    """A new database file for one task. Returns the connection and the refused indexes."""
    conn = humemdb.connect(path)
    create_tables(conn, spec, fixture)
    conn.execute(declared_graph(spec))
    gaps = create_indexes(conn, spec)
    for label, n in spec["nodes"].items():
        for column, kind in n["columns"].items():
            if kind == "datetime":
                prepare_datetime(conn, f"(x:{label})", column)
    for name, r in spec["relationships"].items():
        for column, kind in r["columns"].items():
            if kind == "datetime":
                prepare_datetime(conn, f"()-[x:{name}]->()", column)
    return conn, gaps


def plain(value):
    """A HumemDB value as JSON."""
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    if isinstance(value, bytes):
        return {"_bytes": value.hex()}
    return value


def is_refusal(error):
    """Whether the package raised this for the statements, as opposed to a fault of this script."""
    return (
        isinstance(error, (humemdb.Error, humemdb.Warning, TypeError, ValueError, OverflowError))
        or type(error).__name__ == "PanicException"
    )


def state(conn, spec):
    """The tables of the schema after a write. A vector is a list of floats."""
    out = {}
    vectors = vector_columns(spec)
    for table, columns in common.tables(spec).items():
        try:
            # backticks: SQLite never reads such a name as a string when the column is gone
            rows = conn.execute(f"SELECT {', '.join(f'`{c}`' for c in columns)} FROM `{table}`").fetchall()
        except humemdb.Error as error:  # the reply dropped or renamed it
            out[table] = [{"_unreadable": str(error)}]
            continue
        out[table] = [
            {c: vector(v) if (table, c) in vectors else plain(v) for c, v in zip(columns, row)} for row in rows
        ]
    return out


def vector(value):
    # a reply may recreate the table and write bytes that are no vector: record them as they are
    if isinstance(value, bytes) and len(value) % 4 == 0:
        return list(struct.unpack(f"={len(value) // 4}f", value))
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return plain(value)


def execute(conn, spec, task, reply):
    """Runs one reply in one transaction."""
    rows, notices = [], []
    try:
        with conn.transaction():
            for s in reply["statements"]:
                if reply["language"] == "sql":
                    rows = [list(r) for r in conn.execute(s["text"], s["params"]).fetchall()]
                else:
                    result = conn.cypher(s["text"], s["params"])
                    rows = [list(record.values()) for record in result]
                    notices.extend(result.notices)
    except BaseException as error:
        if not is_refusal(error):
            raise
        return {"status": "error", "error_type": type(error).__name__, "error": str(error)}
    out = {"status": "ok", **({"notices": notices} if notices else {})}
    if task["op"] == "read":
        return {**out, "rows": plain(rows)}
    return {**out, "state": state(conn, spec)}


def child():
    """One reply, read from standard input, in a new database; the result goes to standard output."""
    request = json.load(sys.stdin)
    schema, fixtures, tasks = load_inputs()
    task = tasks[request["task_id"]]
    spec = schema[task["schema"]]
    with tempfile.TemporaryDirectory() as directory:
        conn, _ = setup(Path(directory) / "memory.db", spec, fixtures[task["schema"]])
        result = execute(conn, spec, task, request["reply"])
        conn.close()
    json.dump(result, sys.stdout)


def run_apart(task_id, reply):
    """Runs the child, so that a reply that hangs or crashes the engine costs only itself."""
    try:
        done = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--child"],
            input=json.dumps({"task_id": task_id, "reply": reply}),
            capture_output=True,
            text=True,
            timeout=TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return {"status": "error", "error_type": "Timeout", "error": f"no result after {TIMEOUT_SECONDS} s"}
    if done.returncode < 0:
        return {"status": "error", "error_type": "Crash", "error": f"signal {-done.returncode}: {done.stderr[-2000:]}"}
    if done.returncode:
        sys.exit(f"the runner failed on {task_id}, which is not a result of the reply:\n{done.stderr}")
    return json.loads(done.stdout)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--statements")
    ap.add_argument("--out")
    ap.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.child:
        child()
        return
    if not args.statements or not args.out:
        ap.error("--statements and --out are needed")
    schema, fixtures, tasks = load_inputs()
    gaps = {}
    for name, spec in schema.items():
        with tempfile.TemporaryDirectory() as directory:
            conn, refused = setup(Path(directory) / "memory.db", spec, fixtures[name])
            conn.close()
        gaps[name] = refused
        for gap in gaps[name]:
            print(f"setup gap, {name}: {gap}")
    version = f"{importlib.metadata.version('humemdb')} (SQLite {humemdb.sqlite_version})"
    results = []
    for row in common.load_jsonl(args.statements):
        reply = score.parse_response(row["response"])
        if reply:
            got = run_apart(row["task_id"], reply)
            results.append(
                {
                    "task_id": row["task_id"],
                    "run": row["run"],
                    "humemdb_version": version,
                    "setup_gaps": gaps[tasks[row["task_id"]]["schema"]],
                    **got,
                }
            )
    Path(args.out).write_text("".join(json.dumps(r) + "\n" for r in results), encoding="utf-8")
    print(f"{len(results)} results from HumemDB {version} written to {args.out}")


if __name__ == "__main__":
    main()
