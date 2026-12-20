"""Record the conformance fixtures and Neo4j's answers, once.

Run through record.sh, which starts a throwaway Neo4j pinned by digest and removes it afterwards:
    tools/record.sh            write fixtures/ (the committed answers)
    tools/record.sh --check    record into a temporary folder and exit 1 if any answer differs

or by hand against a running Neo4j:
    uv run --no-project --with neo4j==6.4.1 --with apsw python -I tools/record_neo4j.py \
        bolt://127.0.0.1:57688 <password> <image digest> [--check]

The suites, each a folder under fixtures/ with cases.jsonl and one folder per fixture holding
schema.sql, data.sql and mapping.json:

agent-corpus  the 158 statements of docs/research/experiments/agent-cypher that version 0 runs
              (verdict v0), over that note's Neo4j fixtures. The SQLite tables hold the same graph:
              one table per label set, one per relationship type and pair of end tables, a hidden
              integer key `_key`, and one column per property.
graph-ab      the read cases of docs/research/experiments/graph-ab (groups awkward and own) over that
              experiment's own application tables (toy, chain, empty, memory0), and the hand-written
              cases of fixtures/graph-ab/hand-written.jsonl (id, fixture, statement, params, ordered,
              title; the group is the id up to its first dot) on the same tables.
schema        the schema commands of the corpus (CREATE, DROP, SHOW for indexes and constraints) on
              the agent-corpus fixtures, and the hand-written cases of SCHEMA_CASES. Each runs in
              auto-commit transactions after its setup and is undone by dropping every index and
              constraint; the notifications Neo4j sent are kept beside the answer.

writes        statements that write, with the whole graph after each (record_writes.py).

Each read case runs in its own transaction, which is rolled back, so every case sees its fixture.
Values are written in the tagged JSON of README.md ("Answers").
"""

import datetime as dt
import json
import re
import sys
import tempfile
import time
from pathlib import Path

import apsw
import neo4j
from neo4j import GraphDatabase
from neo4j.graph import Node, Path as GPath, Relationship
from neo4j.spatial import Point

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
ROOT = CRATE.parents[1]
EXP = ROOT / "docs" / "research" / "experiments"
AC = EXP / "agent-cypher"
AB = EXP / "graph-ab"
sys.path.insert(0, str(AC))
sys.path.insert(0, str(AB))
sys.path.insert(0, str(EXP / "graph-storage"))
sys.path.insert(0, str(HERE))

import run_neo4j as rn  # noqa: E402  (the corpus run: fixtures, parameters, loading)
import harness  # noqa: E402  (the A/B run: one CREATE for a graph)
import record_writes  # noqa: E402  (the write cases)

WRITE = re.compile(r"\b(CREATE|MERGE|SET|REMOVE|DELETE|DETACH)\b", re.I)
HAND_WRITTEN = CRATE / "fixtures" / "graph-ab" / "hand-written.jsonl"
ELEMENT_ID = re.compile(r"^\d+:[0-9a-f-]{36}:\d+$")


# -- values --------------------------------------------------------------------------------------


def temporal_tag(v):
    name = type(v).__name__
    if name == "DateTime":
        return "datetime" if v.tzinfo is not None else "localdatetime"
    if name == "Time":
        return "time" if v.tzinfo is not None else "localtime"
    return {"Date": "date", "Duration": "duration"}.get(name)


def enc(v, ids):
    """Tagged JSON for one Neo4j value. ids maps element ids to fixture references."""
    if isinstance(v, Node):
        return {"$node": {"labels": sorted(v.labels), "properties": {k: enc(x, ids) for k, x in sorted(v.items())}}}
    if isinstance(v, Relationship):
        return {"$relationship": {"type": v.type, "properties": {k: enc(x, ids) for k, x in sorted(v.items())}}}
    if isinstance(v, GPath):
        return {
            "$path": {"nodes": [enc(n, ids) for n in v.nodes], "relationships": [enc(r, ids) for r in v.relationships]}
        }
    if isinstance(v, Point):
        return {"$point": {"srid": v.srid, "coordinates": list(v)}}
    if isinstance(v, (list, tuple)):
        return [enc(x, ids) for x in v]
    if isinstance(v, dict):
        return {k: enc(x, ids) for k, x in sorted(v.items())}
    if isinstance(v, str) and ELEMENT_ID.match(v):
        return {"$id": ids.get(v, "unknown")}
    # a parameter holds Python's own date and datetime, a result Neo4j's
    if isinstance(v, dt.datetime):
        return {"$datetime" if v.tzinfo else "$localdatetime": v.isoformat()}
    if isinstance(v, dt.date):
        return {"$date": v.isoformat()}
    tag = temporal_tag(v)
    if tag:
        return {"$" + tag: v.iso_format()}
    if isinstance(v, (bool, int, float, str)) or v is None:
        return v
    return {"$other": str(v)}


def sql_literal(v):
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    if temporal_tag(v):
        return sql_literal(column_text(v))
    return sql_literal(json.dumps(plain_json(v), ensure_ascii=False))


def column_text(v):
    """A temporal value as a mapped column holds it: a date as YYYY-MM-DD, a datetime in UTC and a
    local datetime as isoformat() writes them, with six fraction digits or none."""
    tag = temporal_tag(v)
    if tag == "datetime":
        native = v.to_native()
        assert v.nanosecond % 1000 == 0, v
        return native.astimezone(dt.timezone.utc).isoformat()
    if tag == "localdatetime":
        assert v.nanosecond % 1000 == 0, v
        return v.to_native().isoformat()
    return v.iso_format()


def plain_json(v):
    if isinstance(v, Point):
        return {"srid": v.srid, "coordinates": list(v)}
    if isinstance(v, (list, tuple)):
        return [plain_json(x) for x in v]
    if isinstance(v, dict):
        return {k: plain_json(x) for k, x in v.items()}
    if temporal_tag(v):
        return v.iso_format()
    return v


def value_type(v):
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "integer"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "string"
    if isinstance(v, Point):
        return "point"
    if isinstance(v, (list, tuple)):
        return "list"
    if isinstance(v, dict):
        return "map"
    return temporal_tag(v) or type(v).__name__


SQL_TYPE = {"boolean": "INTEGER", "integer": "INTEGER", "float": "REAL", "string": "TEXT"}
# The list properties that a fixture of the agent corpus stores as vec1 blobs (#484), as (table, property):
# Neo4j has no type that tells a vector from another list of floats.
VECTORS = {"agent": {("memory", "embedding")}}


def q(name):
    return '"' + name.replace('"', '""') + '"'


def snake(text):
    return re.sub(r"[^0-9A-Za-z]+", "_", text).strip("_").lower() or "x"


# -- Neo4j ----------------------------------------------------------------------------------------

# Neo4j's internal node and relationship numbers in an error message change from run to run.
ENTITY_NUMBER = re.compile(r"\b(Node|Relationship)\(\d+\)")
# A value from a row in an error message (`predicate: Long(30)`) is the first row Neo4j happens to scan, and that
# row changes from run to run (run 48050672589 got Long(25) where the recording has Long(30)).
ROW_VALUE = re.compile(r"((?:predicate|but got): )Long\(-?\d+\)")


def error_message(e):
    """The error's message as a case keeps it: no internal numbers, then cut to 400 characters."""
    message = ROW_VALUE.sub(r"\1Long(_)", ENTITY_NUMBER.sub(r"\1(_)", e.message or ""))
    return message[:400]


def run_statement(driver, statement, params):
    """One statement in a transaction that is rolled back: the expected answer of a case."""
    try:
        with driver.session() as s:
            tx = s.begin_transaction(timeout=20)
            try:
                res = tx.run(statement, params)
                recs = list(res)
                keys = list(res.keys())
                res.consume()
            finally:
                tx.rollback()
        return {"ok": True, "keys": keys, "records": recs}
    except neo4j.exceptions.Neo4jError as e:
        return {"ok": False, "code": e.code or "", "message": error_message(e)}
    except (neo4j.exceptions.DriverError, ValueError, TypeError) as e:
        return {"ok": False, "code": "driver." + type(e).__name__, "message": str(e)[:400]}


ID_COLUMN = re.compile(r"\bid\s*\(\s*\w+\s*\)\s+AS\s+`?(\w+)`?", re.I)


def id_columns(statement, keys):
    """Result columns that hold id(x): Neo4j's internal numbers, which change from run to run."""
    named = {m.lower() for m in ID_COLUMN.findall(statement)}
    return {k for k in keys if k.lower() in named or re.fullmatch(r"id\(\w+\)", k, re.I)}


def sort_label_lists(v, label_sets):
    """labels() has no defined order: a list of strings that is a node's label set is sorted."""
    if isinstance(v, list):
        if v and all(isinstance(x, str) for x in v) and frozenset(v) in label_sets:
            return sorted(v)
        return [sort_label_lists(x, label_sets) for x in v]
    if isinstance(v, dict):
        return {k: sort_label_lists(x, label_sets) for k, x in v.items()}
    return v


def expected(answer, ids, ordered, statement="", int_ids=None, label_sets=frozenset()):
    if not answer["ok"]:
        code = answer["code"]
        return {"ok": False, "code": code, "class": code.rsplit(".", 1)[-1], "message": answer["message"]}
    numbered = id_columns(statement, answer["keys"])
    rows = [
        [
            {"$id": (int_ids or {}).get(r[k], "unknown")}
            if k in numbered and isinstance(r[k], int)
            else sort_label_lists(enc(r[k], ids), label_sets)
            for k in answer["keys"]
        ]
        for r in answer["records"]
    ]
    if not ordered:
        rows.sort(key=lambda r: json.dumps(r, sort_keys=True, ensure_ascii=False))
    return {"ok": True, "columns": answer["keys"], "rows": rows}


def export(driver):
    """Nodes and relationships in an order that depends on what they hold and not on Neo4j's internal
    ids: Neo4j gives the ids of deleted nodes to new ones, so the ids of a fixture that is loaded
    again can come in another order, and with them the `_key` of each row and every `$id`."""
    with driver.session() as s:
        nodes = s.run("MATCH (n) RETURN elementId(n) AS e, id(n) AS i, labels(n) AS l, properties(n) AS p").data()
        rels = s.run(
            "MATCH (a)-[r]->(b) RETURN elementId(r) AS e, type(r) AS t, elementId(a) AS a, "
            "elementId(b) AS b, properties(r) AS p"
        ).data()
    text = {n["e"]: content([sorted(n["l"]), n["p"]]) for n in nodes}
    links = {e: [] for e in text}
    for r in rels:
        links[r["a"]].append(content(["out", r["t"], r["p"], text[r["b"]]]))
        links[r["b"]].append(content(["in", r["t"], r["p"], text[r["a"]]]))
    # the internal id only decides between nodes that hold the same and are linked the same
    nodes.sort(key=lambda n: (text[n["e"]], sorted(links[n["e"]]), n["i"]))
    place = {n["e"]: i for i, n in enumerate(nodes)}
    rels.sort(key=lambda r: (r["t"], content(r["p"]), place[r["a"]], place[r["b"]]))
    return nodes, rels


def content(v):
    return json.dumps(enc(v, {}), sort_keys=True, ensure_ascii=False)


# -- tables from a graph (agent corpus) ------------------------------------------------------------


def columns_of(items):
    cols = {}
    for it in items:
        for k, v in it["p"].items():
            if v is not None:
                cols.setdefault(k, set()).add(value_type(v))
    out = []
    for k in sorted(cols):
        kinds = cols[k]
        kind = kinds.pop() if len(kinds) == 1 else "mixed"
        out.append({"name": k, "column": k, "type": kind})
    return out


def tables_from_graph(nodes, rels, vectors=frozenset()):
    """Schema, rows and mapping that hold exactly this graph, plus element id -> reference. `vectors`
    names the node properties, as (table, property), that are stored as vec1 blobs."""
    ddl, data, ids = [], [], {}
    mapping = {"nodes": [], "relationships": [], "needs": []}
    by_labels = {}
    for n in nodes:
        by_labels.setdefault(tuple(sorted(n["l"])), []).append(n)
    used, table_of = set(), {}
    for labels, items in sorted(by_labels.items()):
        name = "_".join(snake(lab) for lab in labels) or "node_without_label"
        while name in used:
            name += "_"
        used.add(name)
        props = columns_of(items)
        packed = {p["name"] for p in props if (name, p["name"]) in vectors}
        for p in props:
            if p["name"] in packed:
                p["type"] = "vector"
        cols = ["_key INTEGER PRIMARY KEY"] + [
            f"{q(p['column'])} {'BLOB' if p['name'] in packed else SQL_TYPE.get(p['type'], 'TEXT')}" for p in props
        ]
        ddl.append(f"CREATE TABLE {q(name)} ({', '.join(cols)});")
        for key, n in enumerate(items, start=1):
            table_of[n["e"]] = (name, key)
            ids[n["e"]] = f"{name}:{key}"
            ids[n["i"]] = f"{name}:{key}"
            names = ["_key"] + [p["column"] for p in props]
            values = [str(key)]
            for p in props:
                value = sql_literal(n["p"].get(p["name"]))
                values.append(f"vec1_from_json({value})" if p["name"] in packed and value != "NULL" else value)
            data.append(f"INSERT INTO {q(name)} ({', '.join(q(c) for c in names)}) VALUES ({', '.join(values)});")
        mapping["nodes"].append({"table": name, "labels": list(labels), "key": ["_key"], "properties": props})
    by_type = {}
    for r in rels:
        ends = (table_of[r["a"]][0], table_of[r["b"]][0])
        by_type.setdefault(r["t"], {}).setdefault(ends, []).append(r)
    for rtype in sorted(by_type):
        pairs = by_type[rtype]
        for (src, dst), items in sorted(pairs.items()):
            name = snake(rtype) if len(pairs) == 1 else f"{snake(rtype)}__{src}__{dst}"
            while name in used:
                name += "_"
            used.add(name)
            props = columns_of(items)
            cols = [
                "_key INTEGER PRIMARY KEY",
                f"_from INTEGER NOT NULL REFERENCES {q(src)}(_key)",
                f"_to INTEGER NOT NULL REFERENCES {q(dst)}(_key)",
            ]
            cols += [f"{q(p['column'])} {SQL_TYPE.get(p['type'], 'TEXT')}" for p in props]
            ddl.append(f"CREATE TABLE {q(name)} ({', '.join(cols)});")
            ddl.append(f"CREATE INDEX {q(name + '_from')} ON {q(name)}(_from);")
            ddl.append(f"CREATE INDEX {q(name + '_to')} ON {q(name)}(_to);")
            for key, r in enumerate(items, start=1):
                ids[r["e"]] = f"{name}:{key}"
                names = ["_key", "_from", "_to"] + [p["column"] for p in props]
                values = [str(key), str(table_of[r["a"]][1]), str(table_of[r["b"]][1])]
                values += [sql_literal(r["p"].get(p["name"])) for p in props]
                data.append(f"INSERT INTO {q(name)} ({', '.join(q(c) for c in names)}) VALUES ({', '.join(values)});")
            mapping["relationships"].append(
                {
                    "type": rtype,
                    "kind": "junction",
                    "table": name,
                    "key": ["_key"],
                    "from": {"table": src, "columns": ["_from"]},
                    "to": {"table": dst, "columns": ["_to"]},
                    "properties": props,
                }
            )
    mapping["needs"] = needs_of(mapping)
    return ddl, data, mapping, ids


def needs_of(mapping):
    """Mapping features this fixture uses beyond one label per table and one table per label."""
    needs = set()
    label_tables = {}
    for n in mapping["nodes"]:
        if len(n["labels"]) > 1:
            needs.add("several labels on one table")
        for lab in n["labels"]:
            label_tables.setdefault(lab, set()).add(n["table"])
    if any(len(t) > 1 for t in label_tables.values()):
        needs.add("a label on several tables")
    types = [r["type"] for r in mapping["relationships"]]
    if len(types) != len(set(types)):
        needs.add("a relationship type on several tables")
    for item in mapping["nodes"] + mapping["relationships"]:
        for p in item["properties"]:
            if p["type"] == "mixed":
                needs.add("a property with several types")
            elif p["type"] == "vector":
                needs.add("vec1")
            elif p["type"] not in SQL_TYPE:
                needs.add(f"a {p['type']} property")
    return sorted(needs)


# -- the application's tables of the A/B -----------------------------------------------------------


def mem_mapping(con):
    import design_a

    base = design_a.BASE_MAPPING
    info = {
        t: [(r[1], r[2].upper(), r[5]) for r in con.execute(f"PRAGMA table_info({q(t)})")]
        for (t,) in con.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
    }
    sqltype = {"INTEGER": "integer", "TEXT": "string", "REAL": "float"}

    def props(table, hide=(), bools=(), skip=()):
        return [
            {"name": c, "column": c, "type": "boolean" if c in bools else sqltype.get(t, "string")}
            for c, t, _ in info[table]
            if c not in hide and c not in skip
        ]

    def key(table):
        return [c for c, _, pk in sorted(info[table], key=lambda x: x[2]) if pk]

    table = {label: n["table"] for label, n in base["nodes"].items()}
    m = {
        "nodes": [
            {
                "table": n["table"],
                "labels": [label],
                "key": key(n["table"]),
                "properties": props(n["table"], n["hide"], n["bools"]),
            }
            for label, n in base["nodes"].items()
        ],
        "relationships": [],
        "needs": [],
    }
    for f in base["fk"]:
        t = table[f["source"]]
        m["relationships"].append(
            {
                "type": f["type"],
                "kind": "foreign_key",
                "table": t,
                "key": key(t),
                "from": {"table": t, "columns": key(t)},
                "to": {"table": table[f["destination"]], "columns": [f["column"]]},
                "properties": [],
            }
        )
    for j in base["junction"]:
        m["relationships"].append(
            {
                "type": j["type"],
                "kind": "junction",
                "table": j["table"],
                "key": key(j["table"]),
                "from": {"table": table[j["source"]], "columns": [j["source_column"]]},
                "to": {"table": table[j["destination"]], "columns": [j["destination_column"]]},
                "properties": props(j["table"], bools=j["bools"], skip=(j["source_column"], j["destination_column"])),
            }
        )
    return m


def int_props(table, *names):
    return [{"name": n, "column": n, "type": "integer"} for n in names]


AB_MAPPINGS = {
    "toy": {
        "nodes": [
            {
                "table": "city",
                "labels": ["City"],
                "key": ["id"],
                "properties": int_props("city", "id") + [{"name": "name", "column": "name", "type": "string"}],
            },
            {
                "table": "person",
                "labels": ["Person"],
                "key": ["id"],
                "properties": int_props("person", "id")
                + [{"name": "name", "column": "name", "type": "string"}]
                + int_props("person", "age"),
            },
        ],
        "relationships": [
            {
                "type": "KNOWS",
                "kind": "junction",
                "table": "knows",
                "key": ["id"],
                "from": {"table": "person", "columns": ["a"]},
                "to": {"table": "person", "columns": ["b"]},
                "properties": int_props("knows", "id", "since"),
            },
            {
                "type": "LIVES_IN",
                "kind": "foreign_key",
                "table": "person",
                "key": ["id"],
                "from": {"table": "person", "columns": ["id"]},
                "to": {"table": "city", "columns": ["city_id"]},
                "properties": [],
            },
        ],
        "needs": [],
    },
    "chain": {
        "nodes": [{"table": "step", "labels": ["Step"], "key": ["i"], "properties": int_props("step", "i")}],
        "relationships": [
            {
                "type": "NEXT",
                "kind": "junction",
                "table": "next",
                "key": [],
                "from": {"table": "step", "columns": ["a"]},
                "to": {"table": "step", "columns": ["b"]},
                "properties": [],
            }
        ],
        "needs": [],
    },
    "empty": {"nodes": [], "relationships": [], "needs": []},
}


def dump(con):
    ddl = [
        sql + ";"
        for (sql,) in con.execute(
            "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' "
            "ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, rowid"
        )
    ]
    data = []
    for (t,) in list(con.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY rowid")):
        cols = [r[1] for r in con.execute(f"PRAGMA table_info({q(t)})")]
        for row in con.execute(f"SELECT * FROM {q(t)} ORDER BY rowid"):
            data.append(
                f"INSERT INTO {q(t)} ({', '.join(q(c) for c in cols)}) VALUES "
                f"({', '.join(sql_literal(v) for v in row)});"
            )
    return ddl, data


def ab_tables(start, graph):
    import tables

    con = apsw.Connection(":memory:")
    tables.create(con, start, graph)
    ddl, data = dump(con)
    mapping = mem_mapping(con) if start == "memory0" else AB_MAPPINGS[start]
    return ddl, data, mapping


# -- suites ---------------------------------------------------------------------------------------


def write_fixture(folder, ddl, data, mapping):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "schema.sql").write_text("\n".join(ddl) + "\n" if ddl else "")
    (folder / "data.sql").write_text("\n".join(data) + "\n" if data else "")
    (folder / "mapping.json").write_text(json.dumps(mapping, indent=1, ensure_ascii=False) + "\n")


def statement_params(driver, statement, given, cfg_params):
    names = sorted(set(re.findall(r"\$(\w+)", re.sub(r"'(?:\\.|[^'\\])*'", "''", statement))))
    out = {}
    for n in names:
        v = given[n] if n in given else cfg_params[n] if n in cfg_params else rn.default_param(n)
        out[n] = rn.resolve(driver, rn.to_value(v))
    return out


def agent_corpus(driver, out):
    cls = [json.loads(x) for x in (AC / "results" / "classified.jsonl").read_text().splitlines()]
    rows = [json.loads(x) for x in (AC / "corpus" / "statements.jsonl").read_text().splitlines()]
    stored = {r["id"]: r for r in map(json.loads, (AC / "results" / "neo4j.jsonl").read_text().splitlines())}
    by_id = {r["id"]: r for r in rows}
    cfg = json.loads((AC / "concretize.json").read_text())
    fx = rn.fixtures()
    first_repo = {}
    for r in rows:  # the run of the corpus took the parameters of a fixture's first statement's source
        if r["status"] == "statement" and r.get("statement"):
            first_repo.setdefault(r["fixture"], r["repo"])
    v0 = {}
    for c in cls:
        if c["verdict"] == "v0":
            v0.setdefault(by_id[c["id"]]["fixture"], []).append(by_id[c["id"]])
    cases, same_as_stored = [], 0
    for name in sorted(v0):
        rn.load(driver, fx[name])
        nodes, rels = export(driver)
        ddl, data, mapping, ids = tables_from_graph(nodes, rels, VECTORS.get(name, frozenset()))
        write_fixture(out / "agent-corpus" / name, ddl, data, mapping)
        cfg_params = cfg.get(first_repo[name], {}).get("params", {})
        for row in v0[name]:
            params = statement_params(driver, row["statement"], row.get("params") or {}, cfg_params)
            ordered = rn.ordered(row["statement"])
            answer = run_statement(driver, row["statement"], params)
            label_sets = {frozenset(n["l"]) for n in nodes if n["l"]}
            int_ids = {k: v for k, v in ids.items() if isinstance(k, int)}
            if answer["ok"]:
                plain = [{k: rn.plain(r[k]) for k in answer["keys"]} for r in answer["records"]]
                if not ordered:
                    plain.sort(key=lambda r: json.dumps(r, sort_keys=True))
                same_as_stored += stored[row["id"]]["ok"] and plain[:50] == stored[row["id"]]["rows"]
            group = row["repo"] if row["kind"] == "framework" else row["kind"]
            cases.append(
                {
                    "id": row["id"],
                    "suite": "agent-corpus",
                    "group": group,
                    "fixture": name,
                    "statement": row["statement"],
                    "params": {k: enc(v, ids) for k, v in params.items()},
                    "ordered": ordered,
                    "expected": expected(answer, ids, ordered, row["statement"], int_ids, label_sets),
                    "source": {k: row.get(k) for k in ("repo", "tag", "commit", "file", "line") if row.get(k)},
                }
            )
        print(
            f"agent-corpus {name}: {len(v0[name])} cases, {len(nodes)} nodes, {len(rels)} relationships, "
            f"needs {mapping['needs']}",
            flush=True,
        )
    print(f"agent-corpus: {same_as_stored} of {len(cases)} answers equal results/neo4j.jsonl of the corpus run")
    return cases


def graph_ab(driver, out):
    data = json.loads((AB / "results" / "raw" / "cases.json").read_text())
    graphs = data["graphs"]
    reads = [
        c
        for c in data["cases"]
        if c["group"] in ("awkward", "own")
        and len(c["statements"]) == 1
        and not WRITE.search(re.sub(r"'(?:\\.|[^'\\])*'", "''", c["statements"][0]))
    ]
    hand = [json.loads(x) for x in HAND_WRITTEN.read_text().splitlines() if x.strip()] if HAND_WRITTEN.exists() else []
    reads += [
        {
            "id": h["id"],
            "group": h["id"].split(".", 1)[0],
            "start": h["fixture"],
            "statements": [h["statement"]],
            "params": h.get("params", {}),
            "ordered": h.get("ordered", False),
            "title": h["title"],
        }
        for h in hand
    ]
    cases = []
    for start in sorted({c["start"] for c in reads}):
        ddl, rows, mapping = ab_tables(start, graphs[start])
        write_fixture(out / "graph-ab" / start, ddl, rows, mapping)
    for c in reads:
        with driver.session() as s:
            s.run("MATCH (n) DETACH DELETE n").consume()
            create = harness.create_statement(graphs[c["start"]])
            if create:
                s.run(create).consume()
        nodes, rels = export(driver)
        ids = {}  # reads of the A/B return no node or relationship ids; references stay unknown
        answer = run_statement(driver, c["statements"][0], c["params"])
        label_sets = {frozenset(n["l"]) for n in nodes if n["l"]}
        group = "own" if c["group"] == "own" else c["id"].split(".", 1)[0]
        cases.append(
            {
                "id": c["id"],
                "suite": "graph-ab",
                "group": group,
                "fixture": c["start"],
                "statement": c["statements"][0],
                "params": c["params"],
                "ordered": c["ordered"],
                "expected": expected(answer, ids, c["ordered"], c["statements"][0], {}, label_sets),
                "source": {"title": c["title"], "graph_nodes": len(nodes), "graph_relationships": len(rels)},
            }
        )
    print(f"graph-ab: {len(cases)} read cases ({len(hand)} hand-written) over {sorted({c['start'] for c in reads})}")
    return cases


MEMORY_KIND = "CREATE INDEX memory_kind IF NOT EXISTS FOR (m:Memory) ON (m.kind)"
MEMORY_ID = "CREATE CONSTRAINT memory_id IF NOT EXISTS FOR (m:Memory) REQUIRE m.id IS UNIQUE"
MEMORY_TEXT = "CREATE FULLTEXT INDEX memory_text IF NOT EXISTS FOR (m:Memory) ON EACH [m.text, m.kind]"
MEMORY_EMBEDDING = (
    "CREATE VECTOR INDEX memory_embedding IF NOT EXISTS FOR (m:Memory) ON m.embedding "
    "OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}"
)

SCHEMA_CASES = [  # (id, fixture, setup, statement), on top of the corpus's own schema statements
    (
        "schema.index_twice",
        "agent",
        ["CREATE INDEX memory_kind IF NOT EXISTS FOR (m:Memory) ON (m.kind)"],
        "CREATE INDEX memory_kind IF NOT EXISTS FOR (m:Memory) ON (m.kind)",
    ),
    (
        "schema.index_composite_unnamed",
        "agent",
        [],
        "CREATE INDEX IF NOT EXISTS FOR (m:Memory) ON (m.kind, m.importance)",
    ),
    (
        "schema.index_relationship",
        "agent",
        [],
        "CREATE INDEX knows_since IF NOT EXISTS FOR ()-[k:KNOWS]-() ON (k.since)",
    ),
    ("schema.index_without_if_not_exists", "agent", [], "CREATE INDEX memory_text FOR (m:Memory) ON (m.text)"),
    (
        "schema.index_unmapped_property",
        "agent",
        [],
        "CREATE INDEX memory_nothing IF NOT EXISTS FOR (m:Memory) ON (m.nothing)",
    ),
    (
        "schema.constraint_duplicates",
        "agent",
        [],
        "CREATE CONSTRAINT memory_kind IF NOT EXISTS FOR (m:Memory) REQUIRE m.kind IS UNIQUE",
    ),
    (
        "schema.constraint_nulls",
        "agent",
        [],
        "CREATE CONSTRAINT person_role IF NOT EXISTS FOR (p:Person) REQUIRE p.role IS UNIQUE",
    ),
    (
        "schema.constraint_composite",
        "agent",
        [],
        "CREATE CONSTRAINT memory_kind_importance IF NOT EXISTS FOR (m:Memory) REQUIRE (m.kind, m.importance) IS UNIQUE",
    ),
    (
        "schema.constraint_twice",
        "agent",
        ["CREATE CONSTRAINT memory_id IF NOT EXISTS FOR (m:Memory) REQUIRE m.id IS UNIQUE"],
        "CREATE CONSTRAINT memory_id IF NOT EXISTS FOR (m:Memory) REQUIRE m.id IS UNIQUE",
    ),
    (
        "schema.constraint_then_index",
        "agent",
        ["CREATE CONSTRAINT memory_id IF NOT EXISTS FOR (m:Memory) REQUIRE m.id IS UNIQUE"],
        "CREATE INDEX memory_id_index IF NOT EXISTS FOR (m:Memory) ON (m.id)",
    ),
    (
        "schema.index_then_constraint",
        "agent",
        ["CREATE INDEX memory_id_index IF NOT EXISTS FOR (m:Memory) ON (m.id)"],
        "CREATE CONSTRAINT memory_id IF NOT EXISTS FOR (m:Memory) REQUIRE m.id IS UNIQUE",
    ),
    ("schema.drop_if_exists", "agent", [], "DROP INDEX memory_kind IF EXISTS"),
    # DROP on what the schema commands created (#112), and the full-text and vector forms (#119)
    ("schema.drop_index", "agent", [MEMORY_KIND], "DROP INDEX memory_kind"),
    ("schema.drop_index_if_exists_created", "agent", [MEMORY_KIND], "DROP INDEX memory_kind IF EXISTS"),
    ("schema.drop_index_missing", "agent", [], "DROP INDEX memory_kind"),
    ("schema.drop_constraint", "agent", [MEMORY_ID], "DROP CONSTRAINT memory_id"),
    ("schema.drop_constraint_missing", "agent", [], "DROP CONSTRAINT memory_id"),
    ("schema.drop_constraint_if_exists", "agent", [], "DROP CONSTRAINT memory_id IF EXISTS"),
    ("schema.drop_index_of_constraint", "agent", [MEMORY_ID], "DROP INDEX memory_id"),
    ("schema.drop_constraint_of_index", "agent", [MEMORY_KIND], "DROP CONSTRAINT memory_kind"),
    ("schema.drop_then_create", "agent", [MEMORY_KIND, "DROP INDEX memory_kind"], MEMORY_KIND),
    ("schema.fulltext", "agent", [], MEMORY_TEXT),
    ("schema.fulltext_twice", "agent", [MEMORY_TEXT], MEMORY_TEXT),
    (
        "schema.fulltext_cjk",
        "agent",
        [],
        "CREATE FULLTEXT INDEX memory_text IF NOT EXISTS FOR (m:Memory) ON EACH [m.text] "
        "OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}",
    ),
    ("schema.drop_fulltext", "agent", [MEMORY_TEXT], "DROP INDEX memory_text"),
    ("schema.drop_constraint_of_fulltext", "agent", [MEMORY_TEXT], "DROP CONSTRAINT memory_text"),
    ("schema.vector", "agent", [], MEMORY_EMBEDDING),
    ("schema.vector_twice", "agent", [MEMORY_EMBEDDING], MEMORY_EMBEDDING),
    ("schema.drop_vector", "agent", [MEMORY_EMBEDDING], "DROP INDEX memory_embedding"),
]


def clean_schema(driver):
    with driver.session() as s:
        for rec in s.run("SHOW CONSTRAINTS YIELD name RETURN name").data():
            s.run(f"DROP CONSTRAINT `{rec['name']}`").consume()
        for rec in s.run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name").data():
            s.run(f"DROP INDEX `{rec['name']}`").consume()


def run_schema(driver, setup, statement):
    """Setup and statement each in its own auto-commit transaction (a schema command checks the
    rows when it commits), the notifications of the statement, and the schema dropped again."""
    clean_schema(driver)
    try:
        with driver.session() as s:
            for st in setup:
                s.run(st).consume()
            res = s.run(statement)
            recs = list(res)
            keys = list(res.keys())
            summary = res.consume()
        notes = sorted({n.code for n in (summary.summary_notifications or [])})
        answer = {"ok": True, "keys": keys, "records": recs}
    except neo4j.exceptions.Neo4jError as e:
        answer, notes = {"ok": False, "code": e.code or "", "message": error_message(e)}, []
    clean_schema(driver)
    return answer, notes


def schema_suite(driver, out):
    """The schema commands of the corpus on the agent-corpus fixtures that hold their labels, and
    the cases of SCHEMA_CASES: created, already there (with Neo4j's notification), or refused."""
    cls = [json.loads(x) for x in (AC / "results" / "classified.jsonl").read_text().splitlines()]
    by_id = {r["id"]: r for r in map(json.loads, (AC / "corpus" / "statements.jsonl").read_text().splitlines())}
    fixtures = {by_id[c["id"]]["fixture"] for c in cls if c["verdict"] == "v0"}
    todo = {}
    for c in cls:
        row = by_id[c["id"]]
        if "ext.schema" in c["features"] and row["fixture"] in fixtures:
            group = row["repo"] if row["kind"] == "framework" else row["kind"]
            source = {k: row.get(k) for k in ("repo", "tag", "commit", "file", "line") if row.get(k)}
            todo.setdefault(row["fixture"], []).append((row["id"], group, [], row["statement"], source))
    for cid, fixture, setup, statement in SCHEMA_CASES:
        todo.setdefault(fixture, []).append((cid, "hand-written", setup, statement, {"repo": "humemai/humemdb"}))
    fx = rn.fixtures()
    cases = []
    for name in sorted(todo):
        rn.load(driver, fx[name])
        nodes, _ = export(driver)
        label_sets = {frozenset(n["l"]) for n in nodes if n["l"]}
        for cid, group, setup, statement, source in todo[name]:
            answer, notes = run_schema(driver, setup, statement)
            cases.append(
                {
                    "id": cid,
                    "suite": "schema",
                    "group": group,
                    "fixture": name,
                    "statement": statement,
                    "setup": setup,
                    "params": {},
                    "ordered": False,
                    "expected": expected(answer, {}, False, statement, {}, label_sets),
                    "notifications": notes,
                    "source": source,
                }
            )
    (out / "schema").mkdir(parents=True, exist_ok=True)
    print(f"schema: {len(cases)} cases over {sorted(todo)}")
    return cases


def main():
    uri, password, image = sys.argv[1], sys.argv[2], sys.argv[3]
    check = "--check" in sys.argv
    out = Path(tempfile.mkdtemp(prefix="hdbconf-")) if check else CRATE / "fixtures"
    driver = GraphDatabase.driver(uri, auth=("neo4j", password))
    deadline = time.monotonic() + 180
    while True:  # a fresh container needs some seconds before Bolt answers
        try:
            driver.verify_connectivity()
            break
        except neo4j.exceptions.ServiceUnavailable:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)
    with driver.session() as s:
        comps = s.run("CALL dbms.components() YIELD name, versions, edition RETURN name, versions, edition").data()
    suites = {
        "agent-corpus": agent_corpus(driver, out),
        "graph-ab": graph_ab(driver, out),
        "schema": schema_suite(driver, out),
        "writes": record_writes.writes_suite(sys.modules[__name__], driver, out),
    }
    driver.close()
    differ = 0
    for suite, cases in suites.items():
        text = "".join(json.dumps(c, ensure_ascii=False, sort_keys=True) + "\n" for c in cases)
        (out / suite / "cases.jsonl").write_text(text)
        if check:
            committed = {
                c["id"]: c
                # not splitlines(), which also cuts at a U+0085 inside a string
                for c in map(
                    json.loads, (CRATE / "fixtures" / suite / "cases.jsonl").read_text().rstrip("\n").split("\n")
                )
            }
            for c in cases:
                if committed.get(c["id"], {}).get("expected") != c["expected"]:
                    differ += 1
                    print(f"differs: {suite} {c['id']}")
                    print("recorded: " + json.dumps(c["expected"], ensure_ascii=False, sort_keys=True))
    if check:  # a fixture edited by hand, which the next recording would undo
        for f in sorted(x for x in out.rglob("*") if x.is_file() and x.name != "cases.jsonl"):
            committed_file = CRATE / "fixtures" / f.relative_to(out)
            if not committed_file.exists() or committed_file.read_bytes() != f.read_bytes():
                differ += 1
                print(f"differs: the fixture file {f.relative_to(out)}")
    else:
        meta = {
            "image": image,
            "server": comps,
            "python_driver": neo4j.__version__,
            "recorded": dt.date.today().isoformat(),
            "how": "tools/record.sh",
        }
        (out / "neo4j.json").write_text(json.dumps(meta, indent=1) + "\n")
    print(f"{'checked' if check else 'wrote'} {sum(map(len, suites.values()))} cases in {out}; {differ} differ")
    sys.exit(1 if differ else 0)


if __name__ == "__main__":
    main()
