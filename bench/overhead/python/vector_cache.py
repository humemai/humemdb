"""Vector search over a table larger than the page cache (humemdb#96 audit): `python -I vector_cache.py FILE` (FILE and its -wal and -shm must not exist); needs numpy."""

import humemdb
import numpy as np
import time
import statistics
import sys
import os

p = sys.argv[1]
for e in ("", "-wal", "-shm"):
    if os.path.exists(p + e):
        sys.exit("refusing to overwrite %s: give a path that does not exist (nothing is deleted)" % (p + e))
n, dim = 100000, 384
rng = np.random.default_rng(5)
v = rng.standard_normal((n, dim), dtype=np.float32)
c = humemdb.connect(p)
c.execute("create table v(id integer primary key, embedding blob)")
with c.transaction():
    c.executemany("insert into v values (?,?)", ((i, v[i].tobytes()) for i in range(n)))
c.cypher(
    "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:v) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: %d, `vector.similarity_function`: 'cosine'}}"
    % dim
)
q = rng.standard_normal(dim, dtype=np.float32)
Q = "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id, score"


def t(f, k=12):
    xs = []
    for _ in range(k):
        s = time.perf_counter()
        f()
        xs.append(time.perf_counter() - s)
    return statistics.median(xs) * 1e3


print("reader pool, default cache: %.1f ms" % t(lambda: c.cypher(Q, v=q).data()))


def inblock():
    with c.transaction():
        c.cypher(Q, v=q).data()


print("writer in a block, cache 32 MiB: %.1f ms" % t(inblock))
c.execute("PRAGMA cache_size = -400000")
print("writer in a block, cache 400 MB: %.1f ms" % t(inblock))
print(
    "pages", c.execute("select count(*) from dbstat").fetchone() if False else "", os.path.getsize(p) / 1e6, "MB file"
)
