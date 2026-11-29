"""Does a vec1 search see an insert or delete of its own open transaction? humemdb#14.

usage: ryw.py ./vec1.so     Deterministic data, 2000 vectors of 32 dimensions.
"""
import json
import random
import struct
import sys

import apsw

rng = random.Random(1)
vec = lambda: struct.pack("<32f", *[rng.gauss(0, 1) for _ in range(32)])
rows = [(i, vec()) for i in range(1, 2001)]
probe = vec()
MODES = {
    "no index (default)": None,
    "flat": "'{index:\"flat\", distance:\"l2\"}'",
    "IVF + PQ": "(SELECT vec1_train(vector, '{codesize:8, nbucket:16}') FROM t)",
}
for name, model in MODES.items():
    c = apsw.Connection(":memory:")
    c.enable_load_extension(True)
    c.load_extension(sys.argv[1])
    c.execute("CREATE VIRTUAL TABLE t USING vec1(vector)")
    with c:
        c.executemany("INSERT INTO t(rowid, vector) VALUES(?,?)", rows)
    if model:
        c.execute(f"INSERT INTO t(cmd, arg) VALUES('rebuild', {model})")
    # every bucket and every row is a candidate, so approximation cannot hide a row
    knn = lambda q: [r[0] for r in c.execute("SELECT rowid FROM t(?, '{K:5000, nprobe:16}')", (q,))]
    res = {"vec1": c.execute("SELECT vec1_info()").fetchall()[0][0], "mode": name}
    c.execute("BEGIN")
    c.execute("INSERT INTO t(rowid, vector) VALUES(9001, ?)", (probe,))
    res["inserted row in search"] = 9001 in knn(probe)
    res["inserted row by rowid"] = bool(c.execute("SELECT 1 FROM t WHERE rowid = 9001").fetchall())
    c.execute("SAVEPOINT s")
    c.execute("RELEASE s")
    res["inserted row in search after SAVEPOINT+RELEASE"] = 9001 in knn(probe)
    c.execute("DELETE FROM t WHERE rowid = 7")
    res["deleted row still in search"] = 7 in knn(rows[6][1])
    c.execute("COMMIT")
    res["inserted row in search after COMMIT"] = 9001 in knn(probe)
    res["deleted row in search after COMMIT"] = 7 in knn(rows[6][1])
    res["integrity"] = c.execute("PRAGMA integrity_check").fetchall()[0][0]
    print(json.dumps(res))
