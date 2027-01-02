"""One small Cypher read for each suspected cause of a refusal."""

import json
import os
import subprocess
from pathlib import Path

S = Path(".")
BIN = os.environ["RUNNER"]
ops = [
    {"op": "cy", "text": t}
    for t in [
        "CREATE NODE TABLE P(id INT64, n INT64, born INT64, PRIMARY KEY (id))",
        "CREATE NODE TABLE Post(id INT64, PRIMARY KEY (id))",
        "CREATE NODE TABLE Comment(id INT64, PRIMARY KEY (id))",
        "CREATE NODE TABLE D(id INT64, at TIMESTAMPTZ, PRIMARY KEY (id))",
        "CREATE REL TABLE K(FROM P TO P)",
        "CREATE REL TABLE MADE(FROM P TO Post)",
        "CREATE REL TABLE TWO(FROM P TO Post, FROM P TO Comment)",
    ]
]
ops += [
    {
        "op": "cy",
        "text": f'CREATE (:P {{id:{i}, n:{i % 3}, born:{i}}}), (:Post {{id:{i}}}), (:Comment {{id:{i}}}), (:D {{id:{i}, at: datetime("2020-01-0{1 + i % 9}T00:00:00Z")}})',
    }
    for i in range(20)
]
ops += [
    {
        "op": "cy",
        "text": f"MATCH (a:P {{id:{i}}}), (b:P {{id:{(i + 1) % 20}}}), (p:Post {{id:{i}}}), (c:Comment {{id:{i}}}) CREATE (a)-[:K]->(b), (a)-[:MADE]->(p), (a)-[:TWO]->(p), (a)-[:TWO]->(c)",
    }
    for i in range(20)
]
qs = [
    ("one pair, count", "MATCH (a:P)-[:MADE]->(m:Post) RETURN a.n AS n, count(m) AS c", {}),
    ("same, type with two label pairs", "MATCH (a:P)-[:TWO]->(m:Post) RETURN a.n AS n, count(m) AS c", {}),
    ("two pairs, both ends open", "MATCH (a:P)-[:TWO]->(m) RETURN a.n AS n, count(m) AS c", {}),
    ("label alternation", "MATCH (m:Post|Comment) RETURN count(m) AS c", {}),
    ("undirected, one label", "MATCH (a:P)-[:K]-(b:P) RETURN a.n AS n, count(b) AS c", {}),
    ("directed, one label", "MATCH (a:P)-[:K]->(b:P) RETURN a.n AS n, count(b) AS c", {}),
    ("two hops, distinct relationships", "MATCH (a:P)-[:K]->(:P)-[:K]->(c:P) RETURN count(*) AS c", {}),
    ("start from one node", "MATCH (a:P {id:$id})-[:K]->(:P)-[:K]->(c:P) RETURN c.n AS n, count(*) AS c", {"id": 1}),
    (
        "filter on a datetime property",
        "MATCH (d:D) WHERE d.at < $d RETURN count(d) AS c",
        {"d": {"$dt": "2020-01-05T00:00:00+00:00"}},
    ),
    ("datetime grouped, no filter", "MATCH (d:D) RETURN d.at AS at, count(d) AS c", {}),
]


def run(extra):
    (S / "m.in").write_text(
        "".join(
            json.dumps(o) + "\n"
            for o in ops + extra + [{"op": "cq", "id": q, "text": t, "params": p} for q, t, p in qs]
        )
    )
    for f in S.glob("m.db*"):
        f.unlink()
    subprocess.run([BIN, "m.db", "m.in", "m.out"], check=True)
    return [json.loads(l) for l in open("m.out")]


import re

res = run([])
idx = [
    {"op": "exec", "text": m[1]}
    for o in res
    if (m := re.search(r"run: (CREATE INDEX .*)$", o.get("sqlite_error") or "", re.S))
]
if idx:
    res = run(idx[:1])
for o in res:
    if "error" in o:
        print("ERR", o["error"][:150])
    elif o.get("id"):
        print(
            f"{o['id']} | {o.get('engine')} | same={o.get('sqlite') == o.get('forced')} | {(o.get('reason') or o.get('sqlite_error') or '')[:150]}"
        )
