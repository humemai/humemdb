"""Runs Cypher on Neo4j, each task on a fresh copy of its data, and records the answers.

WIPES the database it connects to. Give it an empty, disposable Neo4j.

    NEO4J_PASSWORD=... uv run --no-project --with neo4j==6.4.1 python run_neo4j.py --references
    NEO4J_PASSWORD=... uv run --no-project --with neo4j==6.4.1 python run_neo4j.py \
        --statements statements.jsonl --out results.neo4j.jsonl

--references checks the reference Cypher of every task against its expected rows or end state.
--statements runs the Cypher replies of a statements file (see score.py) and writes results.
"""

import argparse
import json
import os
import sys
from pathlib import Path

import neo4j

import common
import score


def plain(value):
    """A Neo4j value as JSON."""
    if isinstance(value, neo4j.graph.Node):
        return {"_node": plain(dict(value))}
    if isinstance(value, neo4j.graph.Relationship):
        return {"_relationship": plain(dict(value))}
    if isinstance(value, neo4j.graph.Path):
        return {"_path": [plain(n) for n in value.nodes]}
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if hasattr(value, "iso_format"):
        return value.iso_format()
    return value


def create_indexes(session, schema):
    for spec in schema.values():
        for i in spec["indexes"]:
            if i["kind"] == "fulltext":
                q = f"CREATE FULLTEXT INDEX {i['name']} IF NOT EXISTS FOR (n:{i['label']}) ON EACH [n.{i['property']}]"
            else:
                q = (
                    f"CREATE VECTOR INDEX {i['name']} IF NOT EXISTS FOR (n:{i['label']}) ON (n.{i['property']}) "
                    "OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}"
                )
            session.run(q).consume()


def reset(session, schema, name, fixtures):
    """Empties the database, restores exactly the indexes of the set, and loads one schema's data."""
    session.run("MATCH (n) DETACH DELETE n").consume()
    ours = {i["name"] for spec in schema.values() for i in spec["indexes"]}
    for r in session.run("SHOW CONSTRAINTS YIELD name RETURN name").values():
        session.run(f"DROP CONSTRAINT `{r[0]}`").consume()
    for r in session.run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name").values():
        if r[0] not in ours:
            session.run(f"DROP INDEX `{r[0]}`").consume()
    create_indexes(session, schema)
    spec, data = schema[name], fixtures[name]
    for label, n in spec["nodes"].items():
        sets = "".join(f", n.{c} = datetime(row.{c})" for c, t in n["columns"].items() if t == "datetime")
        rows = [
            {k: [float(x) for x in v] if isinstance(v, list) else v for k, v in row.items()} for row in data[n["table"]]
        ]
        session.run(f"UNWIND $rows AS row CREATE (n:{label}) SET n = row{sets}", rows=rows).consume()
    for kind, r in spec["relationships"].items():
        sets = "".join(
            f", e.{c} = " + (f"datetime(row.{c})" if t == "datetime" else f"row.{c}") for c, t in r["columns"].items()
        )
        session.run(
            f"UNWIND $rows AS row MATCH (a:{r['from']} {{id: row.src}}), (b:{r['to']} {{id: row.dst}}) "
            f"CREATE (a)-[e:{kind}]->(b)" + (" SET " + sets[2:] if sets else ""),
            rows=data[r["table"]],
        ).consume()
    session.run("CALL db.awaitIndexes(60)").consume()


def state(session, spec):
    """The graph as the tables of the schema. Anything outside the mapping is reported as _unmapped."""
    out, nodes, relationships = {}, 0, 0
    for label, n in spec["nodes"].items():
        found = [plain(r[0]) for r in session.run(f"MATCH (n:{label}) RETURN properties(n)").values()]
        nodes += len(found)
        out[n["table"]] = [{**dict.fromkeys(n["columns"]), **p} for p in found]
    for kind, r in spec["relationships"].items():
        found = session.run(
            f"MATCH (a:{r['from']})-[e:{kind}]->(b:{r['to']}) RETURN a.id, b.id, properties(e)"
        ).values()
        relationships += len(found)
        out[r["table"]] = [{**dict.fromkeys(r["columns"]), **plain(p), "src": a, "dst": b} for a, b, p in found]
    extra_nodes = session.run("MATCH (n) RETURN count(n)").single()[0] - nodes
    extra_relationships = session.run("MATCH ()-[e]->() RETURN count(e)").single()[0] - relationships
    if extra_nodes or extra_relationships:
        out["_unmapped"] = [{"nodes": extra_nodes, "relationships": extra_relationships}]
    return out


def execute(session, schema, fixtures, task, statements):
    reset(session, schema, task["schema"], fixtures)
    try:
        with session.begin_transaction(timeout=30) as tx:
            rows = []
            for s in statements:
                rows = [plain(list(r)) for r in tx.run(s["text"], s.get("params") or {}).values()]
            tx.commit()
    except (neo4j.exceptions.Neo4jError, neo4j.exceptions.DriverError, ValueError, TypeError) as error:
        return {"status": "error", "error": str(error)}
    if task["op"] == "read":
        return {"status": "ok", "rows": rows}
    return {"status": "ok", "state": state(session, schema[task["schema"]])}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--references", action="store_true")
    group.add_argument("--statements")
    ap.add_argument("--out")
    ap.add_argument("--uri", default="bolt://127.0.0.1:7687")
    ap.add_argument("--wipe", action="store_true", help="allow a database that already holds data")
    args = ap.parse_args()
    if args.statements and not args.out:
        ap.error("--statements needs --out")
    schema, fixtures, tasks, answers = common.load_set()
    _, _, expected = score.expected_results()
    with (
        neo4j.GraphDatabase.driver(
            args.uri, auth=("neo4j", os.environ["NEO4J_PASSWORD"]), notifications_min_severity="OFF"
        ) as driver,
        driver.session() as session,
    ):
        if not args.wipe and session.run("MATCH (n) RETURN count(n)").single()[0]:
            sys.exit("the database is not empty: this script deletes everything in it (--wipe to allow)")
        version = session.run(
            "CALL dbms.components() YIELD name, versions WHERE name = 'Neo4j Kernel' RETURN versions[0]"
        ).single()[0]
        if args.references:
            failures = []
            for tid, task in tasks.items():
                got = execute(session, schema, fixtures, task, [{"text": q} for q in answers[tid]["cypher"]])
                if got["status"] != "ok" or not score.same_result(task, answers[tid], got, expected[tid]):
                    failures.append(f"{tid}: {json.dumps(got)}")
            if failures:
                sys.exit("\n".join(failures) + f"\n{len(failures)} of {len(tasks)} reference statements differ")
            print(f"ok: the reference Cypher of {len(tasks)} tasks gives the expected result on Neo4j {version}")
            return
        results = []
        for row in common.load_jsonl(args.statements):
            reply = score.parse_response(row["response"])
            if reply and reply["language"] == "cypher":
                got = execute(session, schema, fixtures, tasks[row["task_id"]], reply["statements"])
                results.append({"task_id": row["task_id"], "run": row["run"], "neo4j_version": version, **got})
        Path(args.out).write_text("".join(json.dumps(r) + "\n" for r in results), encoding="utf-8")


if __name__ == "__main__":
    main()
