"""Reference engines for the graph-scale study (humemdb#429), outside HumemDB: LadybugDB and DuckDB with DuckPGQ.

Usage: uv run --no-project --python 3.12 --with ladybug==0.23.1 --with duckdb==1.4.4 python -I -B references.py <a-fixture.db> <nodes> <ladybug|duckpgq> <rep> <out.jsonl> [--k-scale F]

Loads the tables of design A (the fixture `a-<nodes>.db`, read only) into the engine, untimed, then asks the questions of
`graph-scale` (the same samples, the same answers by checksum) and writes one JSON line per query in the format of
`graph-scale run`, with `arm` set to the engine. The engines keep their own indexes: LadybugDB has a hash index on the
primary key only, so `filter_idx` and `filter_noidx` scan; DuckPGQ builds its CSR on its own. The versions are pinned: duckpgq (community extension) loads on DuckDB 1.4.4 and not on 2.0.1 or 1.5.2 (checked 2026-12-08). Queries that the engine cannot
express are written as `unsupported`. Per-query text: DuckPGQ cannot bind a parameter inside GRAPH_TABLE, so its statement
text differs per sample and its parse is in the time.
"""

import csv
import json
import os
import resource
import sqlite3
import sys
import tempfile
import time

M = (1 << 64) - 1
LABELS = ["person", "session", "message", "fact", "tool"]
Q = {
    "point": 0,
    "label_count": 1,
    "filter_idx": 2,
    "filter_noidx": 3,
    "hop1": 5,
    "hop2": 6,
    "anyhop": 7,
    "path13": 8,
    "shortest": 11,
}
K = {
    "point": 300,
    "label_count": 20,
    "filter_idx": 300,
    "filter_noidx": 10,
    "hop1": 300,
    "hop2": 300,
    "anyhop": 300,
    "path13": 30,
    "shortest": 30,
}
EDGES = [
    ("sent", "person", "message"),
    ("in_session", "message", "session"),
    ("mentions", "message", "fact"),
    ("uses", "session", "tool"),
    ("knows", "person", "person"),
    ("supersedes", "fact", "fact"),
]


def mix(x, salt):
    z = (x * 0x9E3779B97F4A7C15 + salt * 0xD1B54A32D192ED03) & M
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M
    return z ^ (z >> 31)


def fnv(h, b):
    for x in b:
        h = ((h ^ x) * 0x100000001B3) & M
    return h


def row_hash(row):
    h = 0xCBF29CE484222325
    for v in row:
        if v is None:
            h = fnv(h, b"N")
        elif isinstance(v, int):
            h = fnv(fnv(h, b"I"), (v & M).to_bytes(8, "little"))
        else:
            h = fnv(fnv(h, b"T"), str(v).encode())
    return h


def knows_of(s, p):
    seen, k = [], 0
    while len(seen) < 8:
        q = (p + 1 + mix(p, 20 + k) % (s - 1)) % s
        k += 1
        if q not in seen:
            seen.append(q)
    return seen


def main(argv):
    src, n, engine, rep, out = argv[1], int(argv[2]), argv[3], argv[4], argv[5]
    ks = float(argv[argv.index("--k-scale") + 1]) if "--k-scale" in argv else 1.0
    cnt = [n // 20, n // 20, n // 2, n * 3 // 10, n // 10]
    base = [0] * 5
    for i in range(1, 5):
        base[i] = base[i - 1] + cnt[i - 1]
    sq = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    tmp = tempfile.mkdtemp(prefix="gs-ref-")
    t_load = time.perf_counter()
    if engine == "ladybug":
        import ladybug as lb

        version = lb.__version__
        db = lb.Database(os.path.join(tmp, "db"))
        con = lb.Connection(db)
        for t in LABELS:
            con.execute(
                f"CREATE NODE TABLE {t}(id INT64, name STRING, alias STRING, kind STRING, ts INT64, conf DOUBLE, tags STRING, PRIMARY KEY(id))"
            )
            path = os.path.join(tmp, f"{t}.csv")
            with open(path, "w", newline="") as f:
                w = csv.writer(f)
                for r in sq.execute(f"SELECT id, name, alias, kind, ts, conf, tags FROM {t}"):
                    w.writerow(r)
            con.execute(f'COPY {t} FROM "{path}"')
        for e, a, b in EDGES:
            con.execute(f"CREATE REL TABLE {e}(FROM {a} TO {b}, weight DOUBLE, ts INT64)")
            path = os.path.join(tmp, f"{e}.csv")
            with open(path, "w", newline="") as f:
                w = csv.writer(f)
                for r in sq.execute(f"SELECT src, dst, weight, ts FROM {e}"):
                    w.writerow(r)
            con.execute(f'COPY {e} FROM "{path}"')

        def run(q, p):
            r = con.execute(CYPHER[q], p)
            rows = []
            while r.has_next():
                rows.append(r.get_next())
            return rows
    else:
        import duckdb

        version = duckdb.__version__
        con = duckdb.connect()
        con.execute("INSTALL sqlite; LOAD sqlite; INSTALL duckpgq FROM community; LOAD duckpgq")
        con.execute(f"ATTACH '{src}' AS s (TYPE sqlite, READ_ONLY)")
        for t in LABELS + [e for e, _, _ in EDGES]:
            con.execute(f"CREATE TABLE {t} AS SELECT * FROM s.{t}")
        ev = ", ".join(
            f"{e} SOURCE KEY (src) REFERENCES {a} (id) DESTINATION KEY (dst) REFERENCES {b} (id) LABEL {e}"
            for e, a, b in EDGES
        )
        con.execute(f"CREATE PROPERTY GRAPH g VERTEX TABLES ({', '.join(LABELS)}) EDGE TABLES ({ev})")

        def run(q, p):
            return con.execute(DUCK[q].format(**p)).fetchall()

    load_ms = (time.perf_counter() - t_load) * 1e3
    head = f'"design":"a","nodes":{n},"arm":"{engine}","rep":{json.dumps(rep)}'
    with open(out, "a") as f:
        f.write("{" + head + f',"query":"_meta","engine_version":"{version}","load_ms":{load_ms:.0f}' + "}\n")
        for q, qi in Q.items():
            k = max(2, round(K[q] * ks))
            li = 2 if q in ("point", "filter_idx", "filter_noidx") else 0
            samples = []
            for i in range(k + 1):
                j = mix(i, 31 + qi) % cnt[li]
                g = base[li] + 1 + j
                s = {"id": g, "name": f"{LABELS[li]}-{g}"}
                if q == "filter_noidx":
                    s["name"] = "a%012x" % (mix(g, 9) & 0xFFFFFFFFFFFF)
                if q == "shortest":
                    p = j
                    for _ in range(3):
                        p = knows_of(cnt[0], p)[0]
                    s["id2"] = base[0] + 1 + p
                samples.append(s)
            try:
                run(q, samples[0])
            except Exception as e:  # noqa: BLE001 - an engine that cannot express the question
                f.write("{" + head + f',"query":"{q}","unsupported":{json.dumps(str(e)[:300])}' + "}\n")
                continue
            times, total = [], 0
            for s in samples[1:]:
                t = time.perf_counter_ns()
                rows = run(q, s)
                times.append(time.perf_counter_ns() - t)
                for r in rows:
                    total = (total + row_hash(r)) & M
            ts = sorted(times)
            p50, p99 = ts[len(ts) // 2], ts[min(len(ts) - 1, max(0, -(-len(ts) * 99 // 100) - 1))]
            f.write(
                "{"
                + head
                + f',"query":"{q}","k":{len(times)},"checksum":{total},"vm_steps":-1,"fullscan_steps":-1,"p50_ns":{p50},"p99_ns":{p99},"ns":{json.dumps(times)}'
                + "}\n"
            )
        f.write(
            "{" + head + f',"query":"_end","peak_rss_kib":{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}' + "}\n"
        )


CYPHER = {
    "point": "MATCH (m:message {id: $id}) RETURN m.name, m.ts, m.kind",
    "label_count": "MATCH (n:fact) RETURN count(n)",
    "filter_idx": "MATCH (m:message {name: $name}) RETURN m.ts",
    "filter_noidx": "MATCH (m:message {alias: $name}) RETURN m.ts",
    "hop1": "MATCH (p:person {id: $id})-[:sent]->(m:message) RETURN m.name",
    "hop2": "MATCH (p:person {id: $id})-[:sent]->(:message)-[:in_session]->(s:session) RETURN DISTINCT s.name",
    "anyhop": "MATCH (p:person {id: $id})-[r]->(x) RETURN label(r), x.id",
    "path13": "MATCH (p:person {id: $id})-[:knows*1..3]->(q:person) RETURN count(DISTINCT q.id)",
    "shortest": "MATCH (a:person {id: $id})-[e:knows* SHORTEST 1..3]->(b:person {id: $id2}) RETURN length(e)",
}
DUCK = {
    "point": "SELECT name, ts, kind FROM message WHERE id = {id}",
    "label_count": "SELECT count(*) FROM fact",
    "filter_idx": "SELECT ts FROM message WHERE name = '{name}'",
    "filter_noidx": "SELECT ts FROM message WHERE alias = '{name}'",
    "hop1": "SELECT name FROM GRAPH_TABLE (g MATCH (p:person WHERE p.id = {id})-[e:sent]->(m:message) COLUMNS (m.name))",
    "hop2": "SELECT DISTINCT name FROM GRAPH_TABLE (g MATCH (p:person WHERE p.id = {id})-[e1:sent]->(m:message)-[e2:in_session]->(s:session) COLUMNS (s.name))",
    "anyhop": "SELECT 'sent', dst FROM sent WHERE src = {id} UNION ALL SELECT 'knows', dst FROM knows WHERE src = {id}",
    "path13": "SELECT count(DISTINCT qid) FROM GRAPH_TABLE (g MATCH (p:person WHERE p.id = {id})-[k:knows]->{{1,3}}(q:person) COLUMNS (q.id AS qid))",
    "shortest": "SELECT min(len) FROM GRAPH_TABLE (g MATCH pp = ANY SHORTEST (a:person WHERE a.id = {id})-[k:knows]->{{1,3}}(b:person WHERE b.id = {id2}) COLUMNS (path_length(pp) AS len))",
}

if __name__ == "__main__":
    main(sys.argv)
