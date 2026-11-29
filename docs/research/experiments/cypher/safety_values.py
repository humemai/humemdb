"""Checks for the safety and result-value notes, on SQLite, DuckDB and PostgreSQL.

Run: uv run --with "apsw==3.54.1.0" --with "duckdb==2.0.1" --with "psycopg[binary]" python safety_values.py out.json
"""

import json
import sys

import apsw
import apsw.ext
import duckdb
import psycopg

PG = "host=127.0.0.1 port=55319 user=postgres password=hdb2 dbname=postgres"
out = {}


def rec(key, fn):
    try:
        out[key] = {"result": repr(fn())[:300]}
    except Exception as e:  # noqa: BLE001
        out[key] = {"error": f"{type(e).__name__}: {str(e).splitlines()[0][:200]}"}
    print(key, out[key])


def lite():
    c = apsw.Connection(":memory:")
    c.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, name TEXT, n INTEGER)")
    return c


def duck():
    c = duckdb.connect(":memory:")
    c.execute("CREATE TABLE t(k BIGINT PRIMARY KEY, name TEXT, n BIGINT)")
    return c


def pg():
    c = psycopg.connect(PG, autocommit=True)
    c.execute("DROP SCHEMA IF EXISTS public CASCADE")
    c.execute("CREATE SCHEMA public")
    c.execute("CREATE TABLE t(k BIGINT PRIMARY KEY, name TEXT, n BIGINT)")
    return c


# 1. one upsert statement that meets the same key twice (a MERGE over several rows with ON MATCH)
TWICE = "INSERT INTO t(k, name, n) VALUES (1,'a',1),(1,'a',1) ON CONFLICT (k) DO UPDATE SET n = t.n + 1"
for name, mk in (("sqlite", lite), ("duckdb", duck), ("postgres", pg)):
    def f(mk=mk):
        c = mk()
        c.execute(TWICE)
        return c.execute("SELECT k, n FROM t").fetchall()

    rec(f"upsert_same_key_twice.{name}", f)


# 2. does the driver call run a second statement hidden in the text?
def second(c, run):
    c.execute("CREATE TABLE victim(x INTEGER)")
    run(c)
    try:
        c.execute("SELECT * FROM victim")
        return "victim still there"
    except Exception:  # noqa: BLE001
        return "second statement ran: victim dropped"


EVIL = "SELECT 1; DROP TABLE victim"
rec("multi_statement.sqlite.apsw_execute", lambda: second(lite(), lambda c: list(c.execute(EVIL))))
rec("multi_statement.duckdb.execute", lambda: second(duck(), lambda c: c.execute(EVIL).fetchall()))
rec("multi_statement.postgres.no_params", lambda: second(pg(), lambda c: c.execute(EVIL)))
rec("multi_statement.postgres.with_params", lambda: second(pg(), lambda c: c.execute("SELECT %s; DROP TABLE victim", (1,))))


# 3. SQLite: switch the double-quoted-string fallback off, ask whether a statement writes
def dqs_off():
    c = lite()
    c.config(apsw.SQLITE_DBCONFIG_DQS_DML, 0)
    c.execute("INSERT INTO t VALUES (1,'a',1)")
    return list(c.execute('SELECT "nosuch" FROM t'))


rec("sqlite.dqs_dml_off_unknown_name", dqs_off)
for q in ("SELECT * FROM t", "DELETE FROM t", "INSERT INTO t(k) VALUES (9) RETURNING k", "PRAGMA journal_mode=DELETE"):
    rec(f"sqlite.is_readonly[{q}]", lambda q=q: apsw.ext.query_info(lite(), q).is_readonly)


def authorizer():
    c = lite()
    allowed = {apsw.SQLITE_SELECT, apsw.SQLITE_READ, apsw.SQLITE_FUNCTION, apsw.SQLITE_RECURSIVE}
    c.set_authorizer(lambda action, *a: apsw.SQLITE_OK if action in allowed else apsw.SQLITE_DENY)
    ok = list(c.execute("WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x<3) SELECT count(*) FROM r"))
    try:
        c.execute("DELETE FROM t")
        return (ok, "delete allowed")
    except apsw.AuthError as e:
        return (ok, f"delete denied: {e}")


rec("sqlite.authorizer_read_only", authorizer)


# 4. result values: a list of node-shaped values with an int64 above 2^53, a float that is whole, a boolean, a null
BIG = 9007199254740993
rec("values.sqlite.json_nodes", lambda: list(lite().execute(
    f"SELECT json_group_array(json_object('k', {BIG}, 'score', 1.0, 'flag', TRUE, 'name', NULL, 'text', 'é\"'))")))
rec("values.sqlite.column_types", lambda: list(lite().execute(f"SELECT typeof({BIG}), typeof(1.0), typeof(TRUE), typeof(x'00'), typeof(NULL), typeof(1=1)")))
rec("values.sqlite.declared_type_of_expression", lambda: apsw.ext.query_info(
    apsw.Connection(":memory:"), "SELECT CAST(1 AS BOOLEAN) AS a, 1=1 AS b, count(*) AS c FROM (SELECT 1)").description_full)
rec("values.duckdb.list_of_struct", lambda: duck().execute(
    f"SELECT list({{'k': CAST({BIG} AS BIGINT), 'score': CAST(1 AS DOUBLE), 'flag': TRUE, 'name': CAST(NULL AS VARCHAR)}})").fetchall())
rec("values.duckdb.description", lambda: [str(d[1]) for d in duck().execute("SELECT {'k': 1, 'v': [1.5::DOUBLE]} AS n, count(*), sum(1::BIGINT), avg(1), 7/2, 2.5 FROM t GROUP BY ALL").description])
rec("values.postgres.jsonb_nodes", lambda: pg().execute(
    f"SELECT jsonb_agg(jsonb_build_object('k', {BIG}::bigint, 'score', 1.0::float8, 'flag', TRUE, 'name', NULL::text))::text").fetchall())
rec("values.postgres.sum_type", lambda: pg().execute("SELECT pg_typeof(sum(x))::text, pg_typeof(avg(x))::text, pg_typeof(count(*))::text, pg_typeof(2.5)::text FROM (SELECT 1::bigint AS x) t").fetchall())
rec("values.duckdb.sum_type", lambda: duck().execute("SELECT typeof(sum(x)), typeof(avg(x)), typeof(count(*)), typeof(2.5) FROM (SELECT 1::BIGINT AS x) t").fetchall())
rec("values.sqlite.sum_types", lambda: list(lite().execute("SELECT typeof(sum(x)), typeof(avg(x)), typeof(count(*)), typeof(total(x)) FROM (SELECT 1 AS x)")))
rec("params.sqlite.max_variables", lambda: apsw.Connection(":memory:").limit(apsw.SQLITE_LIMIT_VARIABLE_NUMBER))

json.dump({"versions": {"sqlite": apsw.sqlitelibversion(), "duckdb": duckdb.__version__}, "checks": out}, open(sys.argv[1], "w"), indent=1)
