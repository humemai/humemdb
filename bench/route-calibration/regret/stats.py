"""What is known of a fixture without running a statement: rows, column types, widths, distinct counts, and SQLite's
own statistics (humemdb#616). Read with the stdlib sqlite3, untimed.

    uv run --no-project python -I -B stats.py <db> <out.json>
"""

import json
import sqlite3
import sys

db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
out = {"tables": {}, "sqlite_stat1": [], "sqlite_stat4_rows": 0}
names = [
    r[0]
    for r in db.execute("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
    if "humemdb" not in r[0]
]
for t in names:
    cols = [(r[1], r[2]) for r in db.execute(f'PRAGMA table_info("{t}")')]
    rows = db.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0]
    columns = {}
    for c, typ in cols:
        # the width and the distinct count of a sample: a count over every row of every column takes too long at 10M
        width, distinct, sampled = db.execute(
            f'SELECT avg(length(CAST("{c}" AS BLOB))), count(DISTINCT "{c}"), count(*) '
            f'FROM (SELECT "{c}" FROM "{t}" LIMIT 200000)'
        ).fetchone()
        columns[c] = {"type": typ, "avg_bytes": width or 0, "distinct_in_sample": distinct, "sampled": sampled}
    indexes = {
        r[1]: [x[2] for x in db.execute(f'PRAGMA index_info("{r[1]}")')]
        for r in db.execute(f'PRAGMA index_list("{t}")')
    }
    out["tables"][t.lower()] = {"rows": rows, "columns": columns, "indexes": indexes}
if db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_stat1'").fetchone():
    out["sqlite_stat1"] = db.execute("SELECT tbl, idx, stat FROM sqlite_stat1").fetchall()
if db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_stat4'").fetchone():
    out["sqlite_stat4_rows"] = db.execute("SELECT count(*) FROM sqlite_stat4").fetchone()[0]
with open(sys.argv[2], "w", encoding="utf-8") as f:
    json.dump(out, f)
