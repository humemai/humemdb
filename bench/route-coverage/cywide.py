"""Generated Cypher on hard data: writes cywide.jsonl."""

import json
import os
import subprocess
import random
import collections
import itertools
import re
from pathlib import Path

BIN = os.environ["RUNNER"]
R = random.Random(939)
ops = [
    {"op": "cy", "text": t}
    for t in [
        "CREATE NODE TABLE P(id INT64, g STRING, i INT64, r DOUBLE, b BOOL, born DATE, at TIMESTAMPTZ, tags STRING[], PRIMARY KEY (id))",
        "CREATE NODE TABLE Post(id INT64, n INT64, PRIMARY KEY (id))",
        "CREATE NODE TABLE Comment(id INT64, n INT64, PRIMARY KEY (id))",
        "CREATE REL TABLE K(FROM P TO P, w INT64)",
        "CREATE REL TABLE MADE(FROM P TO Post)",
        "CREATE REL TABLE LIKES(FROM P TO Post, FROM P TO Comment)",
    ]
]
for n in range(150):
    p = {
        "id": n,
        "g": R.choice(["a", "b", "A", "é", ""]),
        "i": R.choice([0, 1, -7, 5, 2**53 + 1]),
        "r": {"$r": R.choice(["0.0", "-0.0", "0.1", "0.2", "2.5", "1e15"])},
        "b": R.choice([True, False]),
        "born": {"$d": R.choice(["2000-01-01", "1999-12-31", "2024-02-29"])},
        "at": {"$dt": R.choice(["2026-01-01T00:00:00+00:00", "2026-03-15T12:30:00+00:00"])},
        "tags": R.choice([[], ["x"], ["x", "y"]]),
    }
    if R.random() < 0.15:
        for k in R.sample(["g", "i", "r", "b", "born", "at", "tags"], 2):
            p.pop(k, None)
    ops.append({"op": "cy", "text": "CREATE (:P {" + ", ".join(f"{k}: ${k}" for k in p) + "})", "params": p})
for n in range(150):
    ops.append(
        {
            "op": "cy",
            "text": "CREATE (:Post {id:$i, n:$n}), (:Comment {id:$i, n:$n})",
            "params": {"i": n, "n": R.randrange(9)},
        }
    )
for _ in range(500):
    ops.append(
        {
            "op": "cy",
            "text": "MATCH (a:P {id:$a}), (b:P {id:$b}) CREATE (a)-[:K {w:$w}]->(b)",
            "params": {"a": R.randrange(150), "b": R.randrange(150), "w": R.randrange(5)},
        }
    )
for t, l in (("MADE", "Post"), ("LIKES", "Post"), ("LIKES", "Comment")):
    for _ in range(200):
        ops.append(
            {
                "op": "cy",
                "text": f"MATCH (a:P {{id:$a}}), (m:{l} {{id:$b}}) CREATE (a)-[:{t}]->(m)",
                "params": {"a": R.randrange(150), "b": R.randrange(150)},
            }
        )
ops.append({"op": "exec", "text": "ANALYZE"})
PATTERNS = {
    "one label": ("(a:P)", None),
    "directed hop": ("(a:P)-[e:K]->(c:P)", "c"),
    "two hops": ("(a:P)-[e:K]->(:P)-[:K]->(c:P)", "c"),
    "undirected, one label": ("(a:P)-[e:K]-(c:P)", "c"),
    "type with two label pairs, target named": ("(a:P)-[e:LIKES]->(c:Post)", "c"),
    "type with two label pairs, target open": ("(a:P)-[e:LIKES]->(c)", "c"),
    "label alternation": ("(a:P)-[e:LIKES]->(c:Post|Comment)", "c"),
    "OPTIONAL MATCH": ("(a:P) OPTIONAL MATCH (a)-[e:MADE]->(c:Post)", "c"),
    "variable length": ("(a:P)-[:K*1..2]->(c:P)", "c"),
    "EXISTS pattern": ("(a:P) WHERE EXISTS { (a)-[:MADE]->(:Post) }", None),
    "start from one node": ("(a:P {id:$x})-[e:K]->(:P)-[:K]->(c:P)", "c"),
}
WHERE = {
    "none": "",
    "integer filter": "a.i > 0",
    "string equality": "a.g = 'a'",
    "STARTS WITH": "a.g STARTS WITH 'a'",
    "float filter": "a.r < 1.0",
    "boolean filter": "a.b",
    "IS NULL": "a.i IS NULL",
    "date property": "a.born >= date('2000-01-01')",
    "datetime property": "a.at < datetime('2026-02-01T00:00:00Z')",
    "list membership": "'x' IN a.tags",
    "IN list": "a.i IN [0, 1]",
}
RET = {
    "group by string, count": "a.g AS k, count(*) AS n",
    "sum and avg of integer": "a.g AS k, sum(a.i % 100) AS s, avg(a.i) AS v",
    "min and max of float": "a.g AS k, min(a.r) AS lo, max(a.r) AS hi",
    "count distinct": "a.g AS k, count(DISTINCT a.i) AS n",
    "collect": "a.g AS k, collect(a.i) AS c",
    "whole node": "a AS a, count(*) AS n",
    "group by date": "a.born AS k, count(*) AS n",
    "group by datetime": "a.at AS k, count(*) AS n",
    "toLower": "toLower(a.g) AS k, count(*) AS n",
    "integer division": "a.i / 2 AS k, count(*) AS n",
    "modulo": "a.i % 3 AS k, count(*) AS n",
    "CASE": "CASE WHEN a.i > 0 THEN 1 ELSE 0 END AS k, count(*) AS n",
    "size of list": "size(a.tags) AS k, count(*) AS n",
    "string concatenation": "a.g + '-' AS k, count(*) AS n",
}
AGG = ["", ""]
Q = []
for (pn, (pat, tgt)), (wn, w), (rn, ret) in itertools.product(PATTERNS.items(), WHERE.items(), RET.items()):
    # two of the three axes stay at their plainest, so that a refusal has one cause; plus a random sample of full mixes
    plain = sum([pn == "one label", wn == "none", rn == "group by string, count"])
    if plain < 2 and R.random() > 0.5:
        continue
    m = pat
    if w:
        m = (
            m + " AND " + w
            if pn == "EXISTS pattern"
            else (
                m.replace("(a:P) OPTIONAL", f"(a:P) WHERE {w} OPTIONAL")
                if pn == "OPTIONAL MATCH"
                else m + " WHERE " + w
            )
        )
    Q.append(
        (
            pn,
            wn,
            rn,
            plain,
            f"MATCH {m} RETURN {ret} ORDER BY "
            + ", ".join(
                x.rsplit(" AS ", 1)[1]
                for x in ret.split(", ")
                if " AS " in x and not any(f in x for f in ("count", "sum", "avg", "min", "max", "collect"))
            ),
        )
    )
for n, (pn, wn, rn, plain, q) in enumerate(Q):
    ops.append({"op": "cq", "id": n, "text": q, "params": {"x": 1} if "$x" in q else {}})


def go(extra):
    full = ops[: -len(Q)] + extra + ops[-len(Q) :]
    Path("cw.in").write_text("".join(json.dumps(o) + "\n" for o in full))
    for f in Path(".").glob("cw.db*"):
        f.unlink()
    subprocess.run([BIN, "cw.db", "cw.in", "cw.out"], check=True)
    return [json.loads(l) for l in open("cw.out")]


res = go([])
idx = []
for o in res:
    m = re.search(r"run: (CREATE INDEX .*)$", o.get("sqlite_error") or "", re.S)
    if m and m[1] not in idx:
        idx.append(m[1])
if idx:
    res = go([{"op": "exec", "text": i} for i in idx])
assert not [o for o in res if "error" in o], [o for o in res if "error" in o][:3]
by = {o["id"]: o for o in res if o.get("id") is not None}
out = []
for n, (pn, wn, rn, plain, q) in enumerate(Q):
    o = by[n]
    r = {"pattern": pn, "where": wn, "ret": rn, "single": plain >= 2, "q": q}
    if "sqlite_error" in o:
        r["err"] = o["sqlite_error"][:150]
    else:
        r["engine"] = o.get("engine")
        r["reason"] = o.get("reason") or o.get("forced_error")
        if r["engine"] == "duckdb":
            r["vs"] = (
                "same"
                if o["sqlite"] == o["forced"]
                else (
                    "order"
                    if sorted(map(json.dumps, o["sqlite"])) == sorted(map(json.dumps, o["forced"]))
                    else "DIFFERS"
                )
            )
    out.append(r)
Path("cywide.jsonl").write_text("".join(json.dumps(r) + "\n" for r in out))
ran = [r for r in out if "err" not in r]
al = [r for r in ran if r["engine"] == "duckdb"]
print(
    "generated",
    len(out),
    "ran",
    len(ran),
    "allowed",
    len(al),
    collections.Counter(r["vs"] for r in al),
    "idx",
    len(idx),
)
print(collections.Counter(r["err"][:90] for r in out if "err" in r).most_common(5))
for r in al:
    if r["vs"] != "same":
        print(r["vs"], r["q"])
for ax in ("pattern", "where", "ret"):
    print("==", ax)
    for name in dict.fromkeys(r[ax] for r in ran):
        s = [
            r
            for r in ran
            if r[ax] == name
            and r["single"]
            and r["engine"] != "duckdb"
            and all(
                r[o] == b
                for o, b in (("pattern", "one label"), ("where", "none"), ("ret", "group by string, count"))
                if o != ax
            )
        ]
        a = [r for r in ran if r[ax] == name]
        print(
            f"{name}: {sum(r['engine'] != 'duckdb' for r in a)}/{len(a)} refused; alone: {s[0]['reason'][:120] if s else 'allowed'}"
        )
