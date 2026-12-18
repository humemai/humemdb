"""Run statements on one engine over the fixed data and write rows or the error.

Usage (the engine is whatever `humemdb` or `duckdb` the interpreter sees):
  run_sql.py humemdb|duckdb  IN.jsonl  OUT.jsonl
IN lines: {"key": ..., "sql": ...}. OUT lines: {"key", "ok", "rows" | "error"}.
Rows are normalised for comparison: floats rounded to 6 places, None kept, bytes dropped.
"""

import json
import sys
import decimal
import datetime

sys.path.insert(0, __import__("os").path.dirname(__file__))
import tasks


def norm(v):
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (float, decimal.Decimal)):
        return round(float(v), 6)
    if isinstance(v, (datetime.date, datetime.datetime)):
        return str(v)
    if isinstance(v, (bytes, bytearray)):
        return "0x" + bytes(v).hex()
    return v


def main():
    eng, src, dst = sys.argv[1:4]
    if eng == "humemdb":
        import humemdb

        conn = humemdb.connect(":memory:")
        tasks.build(conn)
        print("humemdb", getattr(humemdb, "__version__", "?"), humemdb.sqlite_version, file=sys.stderr)
    else:
        import duckdb

        conn = duckdb.connect(":memory:")
        # DuckDB has no executescript with these comments in one go: run statement by statement
        class W:
            def executescript(self, s):
                # SQLite REAL is 8 bytes and DuckDB REAL is 4 bytes, so the DuckDB tables use DOUBLE
                body = "\n".join(ln for ln in s.splitlines() if not ln.strip().startswith("--")).replace(" REAL", " DOUBLE")
                for part in [p for p in body.split(";") if p.strip()]:
                    conn.execute(part)

            def executemany(self, q, rows):
                conn.executemany(q, rows)

        tasks.build(W())
    with open(src) as f, open(dst, "w") as out:
        for line in f:
            r = json.loads(line)
            try:
                cur = conn.execute(r["sql"])
                rows = [[norm(v) for v in row] for row in cur.fetchall()]
                o = {"key": r["key"], "ok": True, "rows": json.loads(json.dumps(rows))}
            except Exception as e:  # noqa: BLE001
                o = {"key": r["key"], "ok": False, "error": f"{type(e).__name__}: {e}"[:400]}
            out.write(json.dumps(o) + "\n")


main()
