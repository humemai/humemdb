"""Run every corpus statement on Neo4j over its fixture and store what Neo4j answers.

Run: run.sh (starts a throwaway Neo4j container, runs this, removes the container), or
     uv run --no-project --with neo4j python -I run_neo4j.py bolt://127.0.0.1:57687 <password>

For each fixture: drop every index and constraint, delete all data, load the fixture, wait for the
indexes. Then each statement runs in its own transaction, which is rolled back, so every statement
sees the same fixture. A statement with CALL { } IN TRANSACTIONS cannot run in an explicit
transaction: it runs on its own and the fixture is loaded again after it. Parameters come from the
statement (hand-written ones), then concretize.json, then `default_param`. A value 'elem:<key>' is
the elementId of the fixture node whose id, uuid or name is <key>.

Writes results/neo4j.jsonl: per statement, ok or the error code and message, the columns, up to 50
rows, the write counters, and Neo4j's notification codes (deprecations and the like).
"""

import datetime as dt
import json
import re
import sys
import time
from pathlib import Path

import neo4j
from neo4j import GraphDatabase
from neo4j.graph import Node, Path as GPath, Relationship

HERE = Path(__file__).resolve().parent
ELEMENT_ID = re.compile(r"^\d+:[0-9a-f-]{36}:\d+$")
MAX_ROWS = 50


def default_param(name):
    n = name.lower()
    if n.endswith(("ids", "uuids")):
        return ["n1", "n2"]
    if "embedding" in n or "vector" in n:
        return [0.1, 0.2, 0.3, 0.4]
    if n in (
        "limit",
        "k",
        "top_k",
        "batch_size",
        "message_limit",
        "max_results",
        "depth",
        "max_hops",
        "total",
        "head",
        "tail",
    ):
        return 5
    if n in ("offset", "skip"):
        return 0
    if n in ("threshold", "min_score", "confidence", "alpha", "score", "min_confidence", "weight"):
        return 0.5
    if n.endswith("_at") or n in ("since", "until", "timestamp", "reference_time", "now", "cutoff"):
        return dt.datetime(2026, 6, 1, tzinfo=dt.timezone.utc)
    if n.endswith(("_id", "_uuid")) or n in ("id", "uuid"):
        return "n1"
    if n.startswith(("is_", "include_", "success")):
        return False
    if n in ("name", "names"):
        return "Alice" if n == "name" else ["Alice"]
    if n in ("properties", "props", "metadata", "config", "data", "spec"):
        return {}
    if n.endswith("s") and n not in ("status", "alias", "success", "process"):
        return []
    return "alice"


def to_value(v):
    if isinstance(v, str) and v.startswith("dt:"):
        return dt.datetime.fromisoformat(v[3:])
    if isinstance(v, list):
        return [to_value(x) for x in v]
    if isinstance(v, dict):
        return {k: to_value(x) for k, x in v.items()}
    return v


def plain(v):
    """A JSON value for one result value; element ids become '<elementId>'."""
    if isinstance(v, Node):
        return {"_labels": sorted(v.labels), **{k: plain(x) for k, x in sorted(v.items())}}
    if isinstance(v, Relationship):
        return {"_type": v.type, **{k: plain(x) for k, x in sorted(v.items())}}
    if isinstance(v, GPath):
        return {"_path": [plain(n) for n in v.nodes], "_rels": [r.type for r in v.relationships]}
    if isinstance(v, list):
        return [plain(x) for x in v]
    if isinstance(v, dict):
        return {k: plain(x) for k, x in sorted(v.items())}
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, str) and ELEMENT_ID.match(v):
        return "<elementId>"
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    if hasattr(v, "iso_format"):
        return v.iso_format()
    if isinstance(v, (int, str, bool)) or v is None:
        return v
    return str(v)


def fixtures():
    out, name, body, stmts = {}, None, [], []
    for line in (HERE / "fixtures.cypher").read_text().splitlines():
        if line.startswith("// fixture:"):
            name = line.split(":", 1)[1].strip()
            out[name] = stmts = []
        elif line.strip() == ";":
            if body:
                stmts.append("\n".join(body))
            body = []
        elif name and not line.startswith("//") and line.strip():
            body.append(line)
    return out


def load(driver, stmts):
    with driver.session() as s:
        for rec in s.run("SHOW CONSTRAINTS YIELD name RETURN name").data():
            s.run(f"DROP CONSTRAINT `{rec['name']}`").consume()
        for rec in s.run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name").data():
            s.run(f"DROP INDEX `{rec['name']}`").consume()
        s.run("MATCH (n) DETACH DELETE n").consume()
        for st in stmts:
            s.run(st).consume()
        s.run("CALL db.awaitIndexes(120)").consume()


def resolve(driver, value):
    if isinstance(value, str) and value.startswith("elem:"):
        key = value[5:]
        with driver.session() as s:
            rec = s.run(
                "MATCH (n) WHERE n.id = $k OR n.uuid = $k OR n.name = $k RETURN elementId(n) AS e LIMIT 1", k=key
            ).single()
        return rec["e"] if rec else value
    if isinstance(value, list):
        return [resolve(driver, x) for x in value]
    return value


def ordered(stmt):
    tail = stmt[stmt.upper().rfind("RETURN") :] if "RETURN" in stmt.upper() else ""
    return bool(re.search(r"\bORDER\s+BY\b", tail, re.I))


def run_one(driver, row, cfg_params):
    names = sorted(set(re.findall(r"\$(\w+)", re.sub(r"'(?:\\.|[^'\\])*'", "''", row["statement"]))))
    given = row.get("params") or {}
    params = {}
    for n in names:
        v = given[n] if n in given else cfg_params[n] if n in cfg_params else default_param(n)
        params[n] = resolve(driver, to_value(v))
    out = {"id": row["id"], "params": {k: plain(v) for k, v in params.items()}}
    auto = re.search(r"\bIN\s+TRANSACTIONS\b", row["statement"], re.I) is not None
    t0 = time.perf_counter()
    try:
        if auto:
            with driver.session() as s:
                res = s.run(neo4j.Query(row["statement"], timeout=20), params)
                recs, summary = list(res), res.consume()
        else:
            with driver.session() as s:
                tx = s.begin_transaction(timeout=20)
                try:
                    res = tx.run(row["statement"], params)
                    recs, summary = list(res), res.consume()
                finally:
                    tx.rollback()
        rows = [{k: plain(r[k]) for k in r.keys()} for r in recs]
        if not ordered(row["statement"]):
            rows.sort(key=lambda r: json.dumps(r, sort_keys=True))
        counters = {k: v for k, v in vars(summary.counters).items() if v and not k.startswith("_")}
        codes = sorted({getattr(n, "code", None) or n.get("code", "") for n in (summary.notifications or [])})
        out.update(
            ok=True,
            columns=list(recs[0].keys()) if recs else list(res.keys()),
            row_count=len(rows),
            rows=rows[:MAX_ROWS],
            ordered=ordered(row["statement"]),
            counters=counters,
            notifications=codes,
        )
    except neo4j.exceptions.Neo4jError as e:
        out.update(ok=False, error_code=e.code, error=(e.message or "")[:400])
    except (neo4j.exceptions.DriverError, ValueError, TypeError) as e:
        out.update(ok=False, error_code=type(e).__name__, error=str(e)[:400])
    out["ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return out, auto


def main():
    uri, password = sys.argv[1], sys.argv[2]
    cfg = json.loads((HERE / "concretize.json").read_text())
    fx = fixtures()
    rows = [json.loads(line) for line in (HERE / "corpus" / "statements.jsonl").read_text().splitlines()]
    driver = GraphDatabase.driver(uri, auth=("neo4j", password))
    deadline = time.monotonic() + 180
    while True:  # the container needs some seconds before Bolt answers
        try:
            driver.verify_connectivity()
            break
        except neo4j.exceptions.ServiceUnavailable:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)
    with driver.session() as s:
        comps = s.run("CALL dbms.components() YIELD name, versions, edition RETURN name, versions, edition").data()
    results = []
    by_fixture = {}
    for row in rows:
        if row["status"] == "statement" and row.get("statement"):
            by_fixture.setdefault(row["fixture"], []).append(row)
    for name, items in by_fixture.items():
        load(driver, fx[name])
        cfg_params = cfg.get(items[0]["repo"], {}).get("params", {})
        for row in items:
            out, auto = run_one(driver, row, cfg_params)
            results.append(out)
            if auto:
                load(driver, fx[name])
        ok = sum(r["ok"] for r in results if r["id"] in {i["id"] for i in items})
        print(f"{name}: {ok}/{len(items)} ran without error", flush=True)
    driver.close()
    (HERE / "results").mkdir(exist_ok=True)
    with open(HERE / "results" / "neo4j.jsonl", "w") as f:
        for r in results:
            f.write(json.dumps(r, sort_keys=True) + "\n")
    (HERE / "results" / "neo4j-version.json").write_text(
        json.dumps({"server": comps, "python_driver": neo4j.__version__}, indent=2) + "\n"
    )
    print("components:", comps)


if __name__ == "__main__":
    main()
