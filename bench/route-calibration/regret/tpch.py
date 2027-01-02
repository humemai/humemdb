"""The TPC-H part of the regret study (humemdb#616), held out of training as a whole.

    uv run --no-project --with duckdb==2.0.1 python -I -B tpch.py <db-made-by-make_fixture.py> <statements.tsv>

Adds the indexes a user of these joins would have (without them SQLite's correlated subqueries are quadratic),
and writes the 22 queries, from DuckDB's tpch extension, in the forms SQLite takes.
"""

import datetime
import re
import sqlite3
import sys

import duckdb

INDEXES = [
    "orders (o_custkey)",
    "orders (o_orderdate)",
    "lineitem (l_partkey, l_suppkey)",
    "lineitem (l_suppkey)",
    "lineitem (l_shipdate)",
    "partsupp (ps_partkey, ps_suppkey)",
    "partsupp (ps_suppkey)",
    "customer (c_nationkey)",
    "supplier (s_nationkey)",
]


def add(day, count, unit):
    if unit == "day":
        return day + datetime.timedelta(days=count)
    months = count * (12 if unit == "year" else 1)
    year, month = divmod(day.year * 12 + day.month - 1 + months, 12)
    return datetime.date(year, month + 1, day.day)


def sqlite_form(sql):
    def folded(m):
        day = datetime.date.fromisoformat(m.group(1))
        count = int(m.group(3)) * (-1 if m.group(2) == "-" else 1)
        return f"'{add(day, count, m.group(4).lower())}'"

    sql = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    arithmetic = r"(?:CAST\()?(?:date\s+)?'(\d{4}-\d\d-\d\d)'(?:\s+AS\s+date\))?\s*([+-])\s*INTERVAL\s+'?(\d+)'?\s+(day|month|year)s?"
    sql = re.sub(arithmetic, folded, sql, flags=re.I)
    sql = re.sub(r"CAST\(\s*'(\d{4}-\d\d-\d\d)'\s+AS\s+date\s*\)", r"'\1'", sql, flags=re.I)
    sql = re.sub(r"\bdate\s+'(\d{4}-\d\d-\d\d)'", r"'\1'", sql, flags=re.I)
    sql = re.sub(r"extract\s*\(\s*year\s+FROM\s+([\w.]+)\s*\)", r"CAST(strftime('%Y', \1) AS integer)", sql, flags=re.I)
    sql = re.sub(r"substring\s*\(\s*([\w.]+)\s+FROM\s+(\d+)\s+FOR\s+(\d+)\s*\)", r"substr(\1, \2, \3)", sql, flags=re.I)
    sql = " ".join(sql.split()).rstrip("; ")
    # q13 names the columns of a subquery after its alias, which SQLite does not take: the name goes inside
    if "AS c_orders (c_custkey, c_count)" in sql:
        sql = sql.replace("AS c_orders (c_custkey, c_count)", "AS c_orders")
        sql, named = re.subn(r"count\(o_orderkey\)", "count(o_orderkey) AS c_count", sql, flags=re.I)
        assert named == 1, "q13 has another form"
    return sql


def main(path, out):
    db = sqlite3.connect(path)
    for i, spec in enumerate(INDEXES):
        db.execute(f"CREATE INDEX IF NOT EXISTS regret_{i} ON {spec}")
    db.commit()
    duck = duckdb.connect()
    duck.execute("INSTALL tpch; LOAD tpch")
    with open(out, "w", encoding="utf-8") as f:
        for number, sql in duck.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall():
            text = sqlite_form(sql)
            # a form that SQLite does not take is left out, and said
            try:
                db.execute("EXPLAIN QUERY PLAN " + text)
            except sqlite3.Error as e:
                print(f"q{number}: SQLite does not take the form: {e}", file=sys.stderr)
                continue
            f.write(f"tpch\tq{number:02}\t{text}\n")
    db.close()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
