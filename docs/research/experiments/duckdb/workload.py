"""The statements of the routing oracle: SQL OLAP (TPC-H), agent-memory reads, and Cypher-shaped graph reads.

Every statement is written once, in SQL that SQLite 3.54 and DuckDB 2.0 both accept and answer the same way on the
tables built by build.py (decimals as DOUBLE, dates as 'YYYY-MM-DD' text, as a copy fed from SQLite would hold them).
Graph statements carry the Cypher they stand for; the SQL is written by hand in the shape a Cypher-to-SQL renderer
produces (node tables joined at both ends of each relationship), not taken from crates/.

family: 'olap' (TPC-H), 'memory' (agent memory), 'graph' (Cypher-shaped).
caller_hint: what a caller who marks reports would pass ('analytics' or None); used by route_eval.py, approach f.
"""

N_PERSON = 1_000_000  # build.py default; statements below use ids that exist at the smoke scale too

S = []


def stmt(sid, family, sql, cypher=None, hint=None, note=""):
    S.append({"id": sid, "family": family, "sql": " ".join(sql.split()), "cypher": cypher, "caller_hint": hint,
              "note": note})


# --- TPC-H, ten of the 22 queries, in a dialect both engines share (Q10: select list trimmed) -------------------
stmt("tpch-q1", "olap", """SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice),
    sum(l_extendedprice*(1-l_discount)), sum(l_extendedprice*(1-l_discount)*(1+l_tax)), avg(l_quantity),
    avg(l_extendedprice), avg(l_discount), count(*) FROM lineitem WHERE l_shipdate <= '1998-09-02'
    GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus""", hint="analytics")
stmt("tpch-q3", "olap", """SELECT l_orderkey, sum(l_extendedprice*(1-l_discount)) AS revenue, o_orderdate, o_shippriority
    FROM customer, orders, lineitem WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey
    AND o_orderdate < '1995-03-15' AND l_shipdate > '1995-03-15' GROUP BY l_orderkey, o_orderdate, o_shippriority
    ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10""", hint="analytics")
stmt("tpch-q4", "olap", """SELECT o_orderpriority, count(*) FROM orders WHERE o_orderdate >= '1993-07-01'
    AND o_orderdate < '1993-10-01' AND EXISTS (SELECT 1 FROM lineitem WHERE l_orderkey = o_orderkey
    AND l_commitdate < l_receiptdate) GROUP BY o_orderpriority ORDER BY o_orderpriority""", hint="analytics")
stmt("tpch-q5", "olap", """SELECT n_name, sum(l_extendedprice*(1-l_discount)) AS revenue
    FROM customer, orders, lineitem, supplier, nation, region WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
    AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
    AND r_name = 'ASIA' AND o_orderdate >= '1994-01-01' AND o_orderdate < '1995-01-01' GROUP BY n_name
    ORDER BY revenue DESC""", hint="analytics")
stmt("tpch-q6", "olap", """SELECT sum(l_extendedprice*l_discount) FROM lineitem WHERE l_shipdate >= '1994-01-01'
    AND l_shipdate < '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24""", hint="analytics")
stmt("tpch-q10", "olap", """SELECT c_custkey, c_name, sum(l_extendedprice*(1-l_discount)) AS revenue, c_acctbal, n_name
    FROM customer, orders, lineitem, nation WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
    AND o_orderdate >= '1993-10-01' AND o_orderdate < '1994-01-01' AND l_returnflag = 'R' AND c_nationkey = n_nationkey
    GROUP BY c_custkey, c_name, c_acctbal, n_name ORDER BY revenue DESC, c_custkey LIMIT 20""", hint="analytics")
stmt("tpch-q12", "olap", """SELECT l_shipmode,
    sum(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END),
    sum(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END)
    FROM orders, lineitem WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP')
    AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= '1994-01-01'
    AND l_receiptdate < '1995-01-01' GROUP BY l_shipmode ORDER BY l_shipmode""", hint="analytics")
stmt("tpch-q13", "olap", """SELECT c_count, count(*) AS custdist FROM (SELECT c_custkey, count(o_orderkey) AS c_count
    FROM customer LEFT OUTER JOIN orders ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%'
    GROUP BY c_custkey) AS c_orders GROUP BY c_count ORDER BY custdist DESC, c_count DESC""", hint="analytics")
stmt("tpch-q14", "olap", """SELECT 100.0 * sum(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice*(1-l_discount)
    ELSE 0 END) / sum(l_extendedprice*(1-l_discount)) FROM lineitem, part WHERE l_partkey = p_partkey
    AND l_shipdate >= '1995-09-01' AND l_shipdate < '1995-10-01'""", hint="analytics")
stmt("tpch-q18", "olap", """SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
    FROM customer, orders, lineitem WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey
    HAVING sum(l_quantity) > 300) AND c_custkey = o_custkey AND o_orderkey = l_orderkey
    GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice ORDER BY o_totalprice DESC, o_orderdate, o_orderkey
    LIMIT 100""", hint="analytics")

# --- agent memory: one million rows, the shape of docs/research/experiments/m0/scan_speed.py ----------------------
stmt("mem-agent-kind", "memory", """SELECT agent_id, kind, count(*), avg(importance) FROM memories
    GROUP BY agent_id, kind ORDER BY agent_id, kind""", hint="analytics")
stmt("mem-daily", "memory", """SELECT agent_id, ts - ts % 86400 AS day, count(*), avg(importance) FROM memories
    GROUP BY agent_id, day ORDER BY agent_id, day LIMIT 100""", hint="analytics")
stmt("mem-top-sessions", "memory", """SELECT session_id, n, rank() OVER (ORDER BY n DESC) FROM
    (SELECT session_id, count(*) AS n FROM memories GROUP BY session_id) ORDER BY n DESC, session_id LIMIT 10""",
     hint="analytics")
stmt("mem-count", "memory", "SELECT count(*) FROM memories", hint="analytics")
stmt("mem-session-newest", "memory", """SELECT id, ts, kind FROM memories WHERE session_id = 4242
    ORDER BY ts DESC LIMIT 20""")
stmt("mem-by-id", "memory", "SELECT body FROM memories WHERE id = 7777")
stmt("mem-session-range", "memory", "SELECT count(*) FROM memories WHERE session_id BETWEEN 100 AND 199")
stmt("mem-agent-newest", "memory", "SELECT id, ts FROM memories WHERE agent_id = 3 ORDER BY ts DESC LIMIT 20",
     note="looks like a lookup, but no index covers agent_id")

# --- Cypher-shaped graph reads: person(id, name, region, age), knows(src, dst, since) ---------------------------
J1 = "person a JOIN knows k ON k.src = a.id JOIN person b ON b.id = k.dst"
stmt("g-top-followed", "graph", f"""SELECT b.id, count(*) AS followers FROM {J1}
    GROUP BY b.id ORDER BY followers DESC, b.id LIMIT 10""",
     "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id, count(*) AS followers ORDER BY followers DESC, b.id LIMIT 10",
     "analytics")
stmt("g-region-pairs", "graph", f"SELECT a.region, b.region, count(*) FROM {J1} GROUP BY a.region, b.region "
     "ORDER BY a.region, b.region",
     "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.region, b.region, count(*) ORDER BY a.region, b.region",
     "analytics")
stmt("g-friend-age", "graph", f"SELECT a.region, avg(b.age), count(*) FROM {J1} GROUP BY a.region ORDER BY a.region",
     "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.region, avg(b.age), count(*) ORDER BY a.region", "analytics")
stmt("g-two-hop-region", "graph", """SELECT count(DISTINCT c.id) FROM person a JOIN knows k1 ON k1.src = a.id
    JOIN person b ON b.id = k1.dst JOIN knows k2 ON k2.src = b.id JOIN person c ON c.id = k2.dst WHERE a.region = 3""",
     "MATCH (a:Person {region: 3})-[:KNOWS]->(:Person)-[:KNOWS]->(c:Person) RETURN count(DISTINCT c)", "analytics")
stmt("g-two-hop-all", "graph", """SELECT a.region, count(*) FROM person a JOIN knows k1 ON k1.src = a.id
    JOIN person b ON b.id = k1.dst JOIN knows k2 ON k2.src = b.id JOIN person c ON c.id = k2.dst
    GROUP BY a.region ORDER BY a.region""",
     "MATCH (a:Person)-[:KNOWS]->(:Person)-[:KNOWS]->(c:Person) RETURN a.region, count(*) ORDER BY a.region",
     "analytics", note="the heaviest: every two-hop path")
stmt("g-triangles-region", "graph", """SELECT count(*) FROM person a JOIN knows k1 ON k1.src = a.id
    JOIN person b ON b.id = k1.dst JOIN knows k2 ON k2.src = b.id JOIN person c ON c.id = k2.dst
    JOIN knows k3 ON k3.src = c.id AND k3.dst = a.id WHERE a.region = 1""",
     "MATCH (a:Person {region: 1})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a) RETURN count(*)",
     "analytics")
stmt("g-reach-all", "graph", """WITH RECURSIVE r(n) AS (SELECT 4242 UNION SELECT k.dst FROM r JOIN knows k
    ON k.src = r.n) SELECT count(*) FROM r""",
     "MATCH (a:Person {id: 4242})-[:KNOWS*0..]->(b:Person) RETURN count(DISTINCT b)", "analytics",
     note="unbounded variable length: everything reachable from one person")
stmt("g-recommend", "graph", """SELECT c.id, count(*) AS mutual FROM knows k1 JOIN knows k2 ON k2.src = k1.dst
    JOIN person c ON c.id = k2.dst WHERE k1.src = 4242 AND c.id <> 4242
    AND NOT EXISTS (SELECT 1 FROM knows k3 WHERE k3.src = 4242 AND k3.dst = c.id)
    GROUP BY c.id ORDER BY mutual DESC, c.id LIMIT 10""",
     "MATCH (a:Person {id: 4242})-[:KNOWS]->()-[:KNOWS]->(c:Person) WHERE c <> a AND NOT (a)-[:KNOWS]->(c) "
     "RETURN c.id, count(*) AS mutual ORDER BY mutual DESC, c.id LIMIT 10")
stmt("g-neighbours", "graph", """SELECT b.id, b.name FROM person a JOIN knows k ON k.src = a.id
    JOIN person b ON b.id = k.dst WHERE a.id = 4242 ORDER BY b.id""",
     "MATCH (a:Person {id: 4242})-[:KNOWS]->(b:Person) RETURN b.id, b.name ORDER BY b.id")
stmt("g-node", "graph", "SELECT name, region, age FROM person WHERE id = 4242",
     "MATCH (p:Person {id: 4242}) RETURN p.name, p.region, p.age")
stmt("g-var-1-3", "graph", """WITH RECURSIVE r(n, d) AS (SELECT dst, 1 FROM knows WHERE src = 4242 UNION
    SELECT k.dst, r.d + 1 FROM r JOIN knows k ON k.src = r.n WHERE r.d < 3) SELECT count(DISTINCT n) FROM r""",
     "MATCH (a:Person {id: 4242})-[:KNOWS*1..3]->(b:Person) RETURN count(DISTINCT b)")
stmt("g-shortest", "graph", """WITH RECURSIVE r(n, d) AS (SELECT 4242, 0 UNION SELECT k.dst, r.d + 1 FROM r
    JOIN knows k ON k.src = r.n WHERE r.d < 4) SELECT min(d) FROM r WHERE n = 77""",
     "MATCH p = shortestPath((a:Person {id: 4242})-[:KNOWS*..4]->(b:Person {id: 77})) RETURN length(p)")

STATEMENTS = S
