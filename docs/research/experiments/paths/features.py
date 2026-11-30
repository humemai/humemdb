"""What each database offers for path queries, and what stops a recursion that would not end.

Graph: a ring of 3 nodes (0 -> 1 -> 2 -> 0). Every probe runs under a 3 second limit. The result
records the rows, or why the statement stopped.

Run (PostgreSQL 19 on the port in engines.py):
  uv run --with "apsw==3.54.1.0" --with "duckdb==2.0.1" --with "psycopg[binary]==3.3.9" python features.py results/features.json
"""

import json
import sys
from pathlib import Path

from engines import Stopped, open_engines
from graphs import ring

LIMIT_S = 3.0
# A walk from node 0 over the ring: it never ends without a bound.
W = "WITH RECURSIVE p(node, d) AS (SELECT CAST(0 AS BIGINT), 0 UNION ALL SELECT e.dst, p.d + 1 FROM p JOIN edge e ON e.src = p.node{inner}) "

PROBES = [
    ("walk, no bound", W.format(inner="") + "SELECT count(*) FROM p"),
    ("walk, outer LIMIT", W.format(inner="") + "SELECT node, d FROM p LIMIT 5"),
    ("walk, LIMIT in a sub-query under an aggregate", W.format(inner="") + "SELECT count(*), max(d) FROM (SELECT * FROM p LIMIT 1000) q"),
    ("walk, outer ORDER BY and LIMIT", W.format(inner="") + "SELECT node, d FROM p ORDER BY d LIMIT 5"),
    ("walk, LIMIT inside the recursive term", W.format(inner=" LIMIT 100") + "SELECT count(*), max(d) FROM p"),
    ("walk, ORDER BY inside the recursive term", W.format(inner=" WHERE p.d < 4 ORDER BY 2") + "SELECT count(*) FROM p"),
    ("UNION on the node only, no bound",
     "WITH RECURSIVE p(node) AS (SELECT CAST(0 AS BIGINT) UNION SELECT e.dst FROM p JOIN edge e ON e.src = p.node) SELECT count(*) FROM p"),
    ("UNION on node and depth, no bound",
     "WITH RECURSIVE p(node, d) AS (SELECT CAST(0 AS BIGINT), 0 UNION SELECT e.dst, p.d + 1 FROM p JOIN edge e ON e.src = p.node) SELECT count(*) FROM p"),
    ("CYCLE clause on the relationship id",
     "WITH RECURSIVE p(node, eid) AS (SELECT CAST(0 AS BIGINT), CAST(NULL AS BIGINT) UNION ALL SELECT e.dst, e.id FROM p JOIN edge e ON e.src = p.node) "
     "CYCLE eid SET is_cycle USING seen SELECT count(*) FILTER (WHERE NOT is_cycle), count(*) FILTER (WHERE is_cycle) FROM p"),
    ("SEARCH BREADTH FIRST clause",
     "WITH RECURSIVE p(node, d) AS (SELECT CAST(0 AS BIGINT), 0 UNION ALL SELECT e.dst, p.d + 1 FROM p JOIN edge e ON e.src = p.node WHERE p.d < 4) "
     "SEARCH BREADTH FIRST BY node SET ord SELECT count(*) FROM p"),
    ("two recursive terms (out and in)",
     "WITH RECURSIVE p(node) AS (SELECT CAST(0 AS BIGINT) UNION SELECT e.dst FROM p JOIN edge e ON e.src = p.node "
     "UNION SELECT e.src FROM p JOIN edge e ON e.dst = p.node) SELECT count(*) FROM p"),
    ("USING KEY",
     "WITH RECURSIVE p(node, d) USING KEY (node) AS (SELECT CAST(0 AS BIGINT), 0 UNION SELECT e.dst, p.d + 1 FROM p JOIN edge e ON e.src = p.node "
     "WHERE e.dst NOT IN (SELECT node FROM recurring.p)) SELECT count(*), max(d) FROM p"),
]

GRAPH_PROBES = [
    ("create property graph", "CREATE PROPERTY GRAPH g VERTEX TABLES (node) EDGE TABLES (edge SOURCE KEY (src) REFERENCES node (id) DESTINATION KEY (dst) REFERENCES node (id))"),
    ("GRAPH_TABLE, one hop", "SELECT * FROM GRAPH_TABLE (g MATCH (a IS node WHERE a.id = 0)-[IS edge]->(b IS node) COLUMNS (b.id AS id))"),
    ("GRAPH_TABLE, quantifier {1,3}", "SELECT * FROM GRAPH_TABLE (g MATCH (a IS node WHERE a.id = 0)-[IS edge]->{1,3}(b IS node) COLUMNS (b.id AS id))"),
    ("GRAPH_TABLE, ANY SHORTEST", "SELECT * FROM GRAPH_TABLE (g MATCH ANY SHORTEST (a IS node WHERE a.id = 0)-[IS edge]->+(b IS node WHERE b.id = 2) COLUMNS (b.id AS id))"),
]


def probe(engine, sql):
    try:
        rows = engine.run(sql, limit_s=LIMIT_S)
        return {"ok": True, "rows": [list(r) for r in rows][:5], "n_rows": len(rows)}
    except Stopped as stop:
        return {"ok": False, "stopped": stop.reason, "detail": stop.detail}


def main():
    out = Path(sys.argv[1])
    result = {"versions": {}, "probes": [], "other": {}}
    for engine in open_engines():
        result["versions"][engine.name] = engine.version
        engine.load(ring(3))
        for name, sql in PROBES:
            row = {"engine": engine.name, "probe": name, **probe(engine, sql)}
            result["probes"].append(row)
            print(json.dumps(row), flush=True)
        if engine.name == "postgres":
            # PostgreSQL only: the SQL standard's graph syntax. Nothing is created when it is refused.
            for name, sql in GRAPH_PROBES:
                row = {"engine": engine.name, "probe": name, **probe(engine, sql)}
                result["probes"].append(row)
                print(json.dumps(row), flush=True)
        if engine.name == "duckdb":
            result["other"]["duckdb settings about recursion or time"] = [
                list(r) for r in engine.run("SELECT name, value FROM duckdb_settings() WHERE name ILIKE '%recurs%' OR name ILIKE '%timeout%'")]
        if engine.name == "postgres":
            result["other"]["postgres limits"] = [
                list(r) for r in engine.run("SELECT name, setting, unit FROM pg_settings WHERE name IN ('temp_file_limit', 'work_mem', 'statement_timeout', 'shared_buffers') ORDER BY name")]
    print(json.dumps(result["other"], indent=1))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=1) + "\n")


if __name__ == "__main__":
    main()
