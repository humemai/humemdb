"""Check the SQL emitted by the compile_point example against the point-read fixture."""

import json
import sqlite3
import sys
from contextlib import closing


def check(result):
    statements = result["statements"]
    samples = result["compile_ns"]
    if len(statements) != 3000 or len(samples) not in (0, 30_000):
        raise ValueError("incomplete point audit")
    if any(type(ns) is not int or ns <= 0 for ns in samples):
        raise ValueError("invalid compile time")
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT)")
        db.executemany("INSERT INTO m VALUES (?,?,?,?)", ((j, j % 97, j * 0.5, f"t{j}") for j in range(100_000)))
        db.execute("PRAGMA query_only=ON")
        for i, (key, sql) in enumerate(statements):
            j = (i * 7919 + 1) % 100_000
            if key != j or db.execute(sql).fetchall() != [(j % 97, j * 0.5, f"t{j}")]:
                raise ValueError(f"wrong point lookup at position {i}, expected key {j}")
    print(f"Checked {len(statements)} point lookups and {len(samples)} timing samples.")


if __name__ == "__main__":
    check(json.load(sys.stdin))
