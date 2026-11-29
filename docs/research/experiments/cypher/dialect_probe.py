"""Run small SQL probes on SQLite, DuckDB and PostgreSQL and record what each one returns.

Usage (one engine per run, so that any version can be selected with uv):
  uv run --with "apsw==3.54.1.0" python dialect_probe.py sqlite out.json
  uv run --with "duckdb==2.0.1" python dialect_probe.py duckdb out.json
  uv run --with "psycopg[binary]" python dialect_probe.py postgres out.json "host=127.0.0.1 port=55319 user=postgres password=hdb2"

Each probe is a list of statements run in a fresh database. The recorded result is the rows of the
last statement, or the first line of the first error. Nothing is asserted: the report reads results.
"""

import json
import math
import sys
import threading

S, D, P = "sqlite", "duckdb", "postgres"


def same(*stmts):
    return {S: list(stmts), D: list(stmts), P: list(stmts)}


def per(s=None, d=None, p=None):
    out = {}
    for k, v in ((S, s), (D, d), (P, p)):
        if v is not None:
            out[k] = [v] if isinstance(v, str) else list(v)
    return out


NE = ["CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)",
      "CREATE TABLE knows(a INTEGER REFERENCES person(id), b INTEGER REFERENCES person(id), since INTEGER)"]

PROBES = [
    # ---- recursion and paths
    ("rec.basic", "recursive CTE", same("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<5) SELECT count(*) FROM t")),
    ("rec.cycle_clause", "SQL CYCLE clause", same("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT (n % 3)+1 FROM t) CYCLE n SET is_cycle USING seen SELECT count(*) FROM t")),
    ("rec.path_guard", "cycle guard by carried path", per(
        s="WITH RECURSIVE t(n,seen) AS (SELECT 1, ',1,' UNION ALL SELECT (n%3)+1, seen||((n%3)+1)||',' FROM t WHERE instr(seen, ','||((n%3)+1)||',')=0) SELECT count(*) FROM t",
        d="WITH RECURSIVE t(n,seen) AS (SELECT 1, [1] UNION ALL SELECT (n%3)+1, list_append(seen,(n%3)+1) FROM t WHERE NOT list_contains(seen,(n%3)+1)) SELECT count(*) FROM t",
        p="WITH RECURSIVE t(n,seen) AS (SELECT 1, ARRAY[1] UNION ALL SELECT (n%3)+1, seen||((n%3)+1) FROM t WHERE ((n%3)+1) <> ALL(seen)) SELECT count(*) FROM t")),
    ("rec.using_key", "WITH RECURSIVE ... USING KEY", per(d="WITH RECURSIVE t(n,d) USING KEY (n) AS (SELECT 1, 0 UNION SELECT (t.n%3)+1, t.d+1 FROM t WHERE (t.n%3)+1 NOT IN (SELECT n FROM recurring.t)) SELECT count(*) FROM t")),
    ("rec.queue_order", "ORDER BY in the recursive term (BFS order)", same("WITH RECURSIVE t(n,d) AS (SELECT 1,0 UNION ALL SELECT n+1,d+1 FROM t WHERE d<3 ORDER BY 2) SELECT count(*) FROM t")),
    ("rec.union_distinct", "UNION (distinct) recursion stops on a cycle", same("WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT (n%3)+1 FROM t) SELECT count(*) FROM t")),
    ("rec.agg_in_step", "aggregate in the recursive term", same("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT max(n)+1 FROM t WHERE n<3) SELECT count(*) FROM t")),
    ("rec.two_refs", "recursive table referenced twice in the step", same("WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT a.n+b.n FROM t a, t b WHERE a.n+b.n<5) SELECT count(*) FROM t")),
    # ---- writes
    ("w.returning_insert", "INSERT ... RETURNING", same("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO t VALUES (1,'a'),(2,'b') RETURNING id, v")),
    ("w.returning_update", "UPDATE ... RETURNING", same("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO t VALUES (1,'a')", "UPDATE t SET v='z' WHERE id=1 RETURNING id, v")),
    ("w.returning_delete", "DELETE ... RETURNING", same("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO t VALUES (1,'a')", "DELETE FROM t WHERE id=1 RETURNING id")),
    ("w.writable_cte", "INSERT inside a CTE", same("CREATE TABLE t(id INTEGER PRIMARY KEY)", "CREATE TABLE u(id INTEGER)", "WITH x AS (INSERT INTO t VALUES (7) RETURNING id) INSERT INTO u SELECT id FROM x RETURNING id")),
    ("w.auto_id_plain", "INTEGER PRIMARY KEY assigns ids by itself", same("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO t(v) VALUES ('a') RETURNING id")),
    ("w.auto_id_identity", "GENERATED ALWAYS AS IDENTITY", same("CREATE TABLE t(id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v TEXT)", "INSERT INTO t(v) VALUES ('a') RETURNING id")),
    ("w.id_reuse", "id of a deleted last row is given out again", same("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO t(v) VALUES ('a')", "INSERT INTO t(v) VALUES ('b')", "DELETE FROM t WHERE v='b'", "INSERT INTO t(v) VALUES ('c') RETURNING id")),
    ("w.upsert_nothing", "ON CONFLICT DO NOTHING RETURNING on an existing row", same("CREATE TABLE t(k INTEGER UNIQUE, v TEXT)", "INSERT INTO t VALUES (1,'a')", "INSERT INTO t VALUES (1,'b') ON CONFLICT (k) DO NOTHING RETURNING k, v")),
    ("w.upsert_update", "ON CONFLICT DO UPDATE RETURNING", same("CREATE TABLE t(k INTEGER UNIQUE, v TEXT)", "INSERT INTO t VALUES (1,'a')", "INSERT INTO t VALUES (1,'b') ON CONFLICT (k) DO UPDATE SET v=excluded.v RETURNING k, v")),
    ("w.upsert_no_unique", "ON CONFLICT without a unique constraint", same("CREATE TABLE t(k INTEGER, v TEXT)", "INSERT INTO t VALUES (1,'b') ON CONFLICT (k) DO NOTHING")),
    ("w.upsert_partial_unique", "ON CONFLICT on a partial unique index", same("CREATE TABLE t(k INTEGER, d INTEGER, v TEXT)", "CREATE UNIQUE INDEX ux ON t(k) WHERE d=0", "INSERT INTO t VALUES (1,0,'a')", "INSERT INTO t VALUES (1,0,'b') ON CONFLICT (k) WHERE d=0 DO NOTHING", "SELECT count(*) FROM t")),
    ("w.null_in_unique", "two NULLs pass a unique constraint", same("CREATE TABLE t(k INTEGER UNIQUE)", "INSERT INTO t VALUES (NULL)", "INSERT INTO t VALUES (NULL) ON CONFLICT (k) DO NOTHING", "SELECT count(*) FROM t")),
    ("w.insert_select_upsert", "INSERT ... SELECT ... ON CONFLICT without WHERE", same("CREATE TABLE t(k INTEGER UNIQUE)", "CREATE TABLE s(k INTEGER)", "INSERT INTO s VALUES (1)", "INSERT INTO t SELECT k FROM s ON CONFLICT (k) DO NOTHING RETURNING k")),
    ("w.merge_stmt", "SQL MERGE INTO", same("CREATE TABLE t(k INTEGER, v TEXT)", "MERGE INTO t USING (SELECT 1 AS k) AS s ON t.k = s.k WHEN NOT MATCHED THEN INSERT (k,v) VALUES (s.k,'a')", "SELECT count(*) FROM t")),
    ("w.savepoint", "SAVEPOINT / ROLLBACK TO", same("CREATE TABLE t(k INTEGER)", "BEGIN", "INSERT INTO t VALUES (1)", "SAVEPOINT s1", "INSERT INTO t VALUES (2)", "ROLLBACK TO SAVEPOINT s1", "SELECT count(*) FROM t")),
    ("w.fk_default_enforced", "foreign key enforced with default settings", same(*NE, "INSERT INTO knows VALUES (99,98,1)", "SELECT count(*) FROM knows")),
    ("w.fk_cascade", "ON DELETE CASCADE accepted", same("CREATE TABLE person(id INTEGER PRIMARY KEY)", "CREATE TABLE knows(a INTEGER REFERENCES person(id) ON DELETE CASCADE)")),
    ("w.fk_delete_same_txn", "delete edge rows, then the node, in one transaction (FK on)", {
        S: ["PRAGMA foreign_keys=ON", *NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "BEGIN", "DELETE FROM knows WHERE a=1 OR b=1", "DELETE FROM person WHERE id=1", "COMMIT", "SELECT count(*) FROM person"],
        D: [*NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "BEGIN", "DELETE FROM knows WHERE a=1 OR b=1", "DELETE FROM person WHERE id=1", "COMMIT", "SELECT count(*) FROM person"],
        P: [*NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "BEGIN", "DELETE FROM knows WHERE a=1 OR b=1", "DELETE FROM person WHERE id=1", "COMMIT", "SELECT count(*) FROM person"]}),
    ("w.fk_update_referenced", "UPDATE a non-key column of a referenced row (FK on)", {
        S: ["PRAGMA foreign_keys=ON", *NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "UPDATE person SET name='z' WHERE id=1 RETURNING name"],
        D: [*NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "UPDATE person SET name='z' WHERE id=1 RETURNING name"],
        P: [*NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "UPDATE person SET name='z' WHERE id=1 RETURNING name"]}),
    # ---- values and operators that differ from Cypher
    ("v.int_div", "7 / 2", same("SELECT 7/2")),
    ("v.int_div_neg", "-7 / 2", same("SELECT -7/2")),
    ("v.int_div_duck", "-7 // 2", per(d="SELECT -7 // 2")),
    ("v.div_zero_int", "1 / 0", same("SELECT 1/0")),
    ("v.div_zero_float", "1.0 / 0.0", per(s="SELECT 1.0/0.0", d="SELECT CAST(1 AS DOUBLE)/CAST(0 AS DOUBLE)", p="SELECT 1.0::float8/0.0::float8")),
    ("v.mod_neg", "-7 % 3", same("SELECT -7 % 3")),
    ("v.round_neg_half", "round(-2.5)", per(s="SELECT round(-2.5)", d="SELECT round(CAST(-2.5 AS DOUBLE))", p="SELECT round(-2.5::float8)")),
    ("v.round_pos_half", "round(2.5)", per(s="SELECT round(2.5)", d="SELECT round(CAST(2.5 AS DOUBLE))", p="SELECT round(2.5::float8)")),
    ("v.int_overflow_add", "int64 overflow on +", same("SELECT 9223372036854775807 + 1")),
    ("v.concat_null", "'a' || NULL", same("SELECT 'a' || NULL")),
    ("v.upper_nonascii", "upper of a non-ASCII letter", same("SELECT upper('é')")),
    ("v.length_chars", "length of 2 non-ASCII characters", same("SELECT length('é€')")),
    ("v.like_case", "LIKE ignores case", same("SELECT 'Alice' LIKE 'a%'")),
    ("v.substr_zero", "substr('abc',0,2)", same("SELECT substr('abc',0,2)")),
    ("v.cast_bad_int", "CAST('abc' AS INTEGER)", same("SELECT CAST('abc' AS INTEGER)")),
    ("v.try_cast", "TRY_CAST", same("SELECT TRY_CAST('abc' AS INTEGER)")),
    ("v.eq_int_text", "1 = '1'", same("SELECT 1 = '1'")),
    ("v.col_int_vs_text", "INTEGER column = 'abc'", same("CREATE TABLE t(a INTEGER)", "INSERT INTO t VALUES (1)", "SELECT count(*) FROM t WHERE a = 'abc'")),
    ("v.col_int_vs_numtext", "INTEGER column = '1'", same("CREATE TABLE t(a INTEGER)", "INSERT INTO t VALUES (1)", "SELECT count(*) FROM t WHERE a = '1'")),
    ("v.in_null_hit", "1 IN (1, NULL)", same("SELECT 1 IN (1, NULL)")),
    ("v.in_null_miss", "2 IN (1, NULL)", same("SELECT 2 IN (1, NULL)")),
    ("v.true_literal", "SELECT TRUE", same("SELECT TRUE")),
    ("v.float_to_text", "CAST(1.0 float AS text)", per(s="SELECT CAST(1.0 AS TEXT)", d="SELECT CAST(CAST(1 AS DOUBLE) AS VARCHAR)", p="SELECT CAST(1.0::float8 AS TEXT)")),
    ("v.bool_to_text", "CAST(TRUE AS text)", same("SELECT CAST(TRUE AS TEXT)")),
    ("v.nan_eq", "NaN = NaN", per(s="SELECT (0.0/0.0) IS NULL", d="SELECT CAST('nan' AS DOUBLE) = CAST('nan' AS DOUBLE)", p="SELECT 'NaN'::float8 = 'NaN'::float8")),
    ("v.union_mixed_types", "UNION ALL of integer and text", same("SELECT 1 AS x UNION ALL SELECT 'a'")),
    ("v.regex", "regular expression match", per(s="SELECT 'abc' REGEXP 'a.c'", d="SELECT regexp_full_match('abc','a.c')", p="SELECT 'abc' ~ '^(?:a.c)$'")),
    ("v.power", "power operator ^", same("SELECT 2^3")),
    # ---- ordering, aggregation, grouping
    ("o.null_order_asc", "ORDER BY ascending with a NULL", same("SELECT x FROM (SELECT 1 AS x UNION ALL SELECT NULL UNION ALL SELECT 2) t ORDER BY x")),
    ("o.null_order_desc", "ORDER BY descending with a NULL", same("SELECT x FROM (SELECT 1 AS x UNION ALL SELECT NULL UNION ALL SELECT 2) t ORDER BY x DESC")),
    ("o.nulls_last", "NULLS LAST syntax", same("SELECT x FROM (SELECT 1 AS x UNION ALL SELECT NULL) t ORDER BY x NULLS LAST")),
    ("a.sum_empty", "sum over no rows", same("SELECT sum(x) FROM (SELECT 1 AS x) t WHERE x > 5")),
    ("a.filter", "aggregate FILTER (WHERE)", same("SELECT count(*) FILTER (WHERE x > 1) FROM (SELECT 1 AS x UNION ALL SELECT 2) t")),
    ("a.agg_list_nulls", "list aggregate keeps NULLs", per(s="SELECT json_group_array(x) FROM (SELECT 1 AS x UNION ALL SELECT NULL) t", d="SELECT list(x) FROM (SELECT 1 AS x UNION ALL SELECT NULL) t", p="SELECT array_agg(x) FROM (SELECT 1 AS x UNION ALL SELECT NULL::int) t")),
    ("a.agg_list_order", "ORDER BY inside a list aggregate", per(s="SELECT json_group_array(x ORDER BY x DESC) FROM (SELECT 1 AS x UNION ALL SELECT 2) t", d="SELECT list(x ORDER BY x DESC) FROM (SELECT 1 AS x UNION ALL SELECT 2) t", p="SELECT array_agg(x ORDER BY x DESC) FROM (SELECT 1 AS x UNION ALL SELECT 2) t")),
    ("a.agg_list_empty", "list aggregate over no rows", per(s="SELECT json_group_array(x) FROM (SELECT 1 AS x) t WHERE x>5", d="SELECT list(x) FROM (SELECT 1 AS x) t WHERE x>5", p="SELECT array_agg(x) FROM (SELECT 1 AS x) t WHERE x>5")),
    ("a.bare_column", "non-grouped column beside an aggregate", same("SELECT x, count(*) FROM (SELECT 1 AS x UNION ALL SELECT 2) t")),
    ("a.is_distinct", "IS NOT DISTINCT FROM", same("SELECT NULL IS NOT DISTINCT FROM NULL")),
    ("j.lateral", "LATERAL subquery", same("SELECT * FROM (SELECT 1 AS a) t, LATERAL (SELECT t.a + 1 AS b) u")),
    ("j.values_alias", "VALUES with column aliases", same("SELECT v.b FROM (VALUES (1,2)) AS v(a,b)")),
    ("j.right_join", "RIGHT JOIN", same("SELECT count(*) FROM (SELECT 1 AS a) t RIGHT JOIN (SELECT 1 AS a) u ON t.a=u.a")),
    ("j.nested_optional", "LEFT JOIN of a parenthesised inner join", same("CREATE TABLE p(id INTEGER)", "CREATE TABLE e(a INTEGER,b INTEGER)", "INSERT INTO p VALUES (1),(2)", "INSERT INTO e VALUES (1,2)", "SELECT p.id, q.id FROM p LEFT JOIN (e JOIN p AS q ON q.id = e.b) ON e.a = p.id ORDER BY p.id")),
    # ---- lists, JSON, UNWIND
    ("l.unwind", "rows from a list value", per(s="SELECT value FROM json_each('[1,2,3]')", d="SELECT unnest([1,2,3])", p="SELECT unnest(ARRAY[1,2,3])")),
    ("l.unwind_null", "rows from a NULL list", per(s="SELECT count(*) FROM json_each(NULL)", d="SELECT count(*) FROM (SELECT unnest(CAST(NULL AS INTEGER[]))) t", p="SELECT count(*) FROM unnest(NULL::int[])")),
    ("l.json_obj_types", "JSON object keeps boolean, float and big integer", per(s="SELECT json_object('b', TRUE, 'f', 1.0, 'i', 9223372036854775807)", d="SELECT json_object('b', TRUE, 'f', CAST(1 AS DOUBLE), 'i', 9223372036854775807)", p="SELECT json_build_object('b', TRUE, 'f', 1.0::float8, 'i', 9223372036854775807)::text")),
    ("l.json_nan", "NaN or infinity inside JSON", per(s="SELECT json_object('f', 9e999)", d="SELECT json_object('f', CAST('inf' AS DOUBLE))", p="SELECT json_build_object('f', 'Infinity'::float8)::text")),
    ("l.json_blob", "BLOB inside JSON", per(s="SELECT json_object('f', x'00ff')", d="SELECT json_object('f', '\\x00\\xFF'::BLOB)", p="SELECT json_build_object('f', '\\x00ff'::bytea)::text")),
    ("l.json_get", "->> on a JSON document", per(s="SELECT '{\"a\":1}' ->> '$.a'", d="SELECT '{\"a\":1}'::JSON ->> '$.a'", p="SELECT '{\"a\":1}'::jsonb ->> 'a'")),
    ("l.jsonb", "binary JSON type or function", per(s="SELECT typeof(jsonb('{}'))", d="SELECT typeof('{}'::JSON)", p="SELECT pg_typeof('{}'::jsonb)::text")),
    ("l.mixed_list", "list with mixed element types", per(s="SELECT json_array(1,'a',TRUE)", d="SELECT [1,'a',TRUE]", p="SELECT ARRAY[1,'a',TRUE]")),
    ("l.struct", "typed row value", per(d="SELECT {'id': 1, 'name': 'a'}", p="SELECT ROW(1,'a')::text")),
    ("l.list_index", "first element at index 1", per(s="SELECT json_extract('[10,20]', '$[1]')", d="SELECT ([10,20])[1]", p="SELECT (ARRAY[10,20])[1]")),
    # ---- parameters
    ("p.named_dollar", "named parameter $name", per(s=["SELECT $x"], d=["SELECT $x"], p=["PREPARE q AS SELECT $x::int"])),
    ("p.numbered", "numbered parameter", per(s=["SELECT ?1"], d=["SELECT $1"], p=["PREPARE q AS SELECT $1::int"])),
    ("p.list_in", "one list parameter used for IN", per(s=["SELECT 2 IN (SELECT value FROM json_each($x))"], d=["SELECT list_contains($x, 2)"], p=["SELECT 2 = ANY($x)"])),
    ("p.reuse_type", "same parameter in two type contexts", per(s=["SELECT $x + 1, $x || 'a'"], d=["SELECT $x + 1, $x || 'a'"], p=["PREPARE q AS SELECT $1 + 1, $1 || 'a'"])),
    # ---- identifiers and safety
    ("i.quote_escape", "doubled quote inside a quoted identifier", same('CREATE TABLE "a""b"("c""d" INTEGER)', 'SELECT count("c""d") FROM "a""b"')),
    ("i.unknown_dq", "unknown double-quoted name", same("CREATE TABLE t(a INTEGER)", "INSERT INTO t VALUES (1)", 'SELECT "nosuch" FROM t')),
    ("i.unknown_backtick", "unknown backtick-quoted name", same("CREATE TABLE t(a INTEGER)", "INSERT INTO t VALUES (1)", "SELECT `nosuch` FROM t")),
    ("i.case_two_columns", "columns \"a\" and \"A\" in one table", same('CREATE TABLE t("a" INTEGER, "A" INTEGER)')),
    ("i.case_fold_quoted", "\"NAME\" finds the column \"name\"", same('CREATE TABLE t("name" TEXT)', "INSERT INTO t VALUES ('x')", 'SELECT t."NAME" FROM t')),
    ("i.long_identifier", "two names equal in the first 63 bytes", same(f'CREATE TABLE "{"n" * 63}a"(x INTEGER)', f'CREATE TABLE "{"n" * 63}b"(x INTEGER)', "SELECT 'both created'")),
    ("i.dot_in_name", "dot inside a quoted identifier", same('CREATE TABLE "a.b"(x INTEGER)', 'SELECT count(*) FROM "a.b"')),
    # ---- read only and graph syntax
    ("r.query_only", "write refused after switching to read only", {
        S: ["CREATE TABLE t(x INTEGER)", "PRAGMA query_only=ON", "INSERT INTO t VALUES (1)"],
        D: ["CREATE TABLE t(x INTEGER)", "BEGIN TRANSACTION READ ONLY", "INSERT INTO t VALUES (1)"],
        P: ["CREATE TABLE t(x INTEGER)", "BEGIN TRANSACTION READ ONLY", "INSERT INTO t VALUES (1)"]}),
    ("g.create_property_graph", "SQL/PGQ CREATE PROPERTY GRAPH", same(*NE, "CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows SOURCE KEY (a) REFERENCES person (id) DESTINATION KEY (b) REFERENCES person (id))", "SELECT 'created'")),
    ("g.graph_table", "SQL/PGQ GRAPH_TABLE query", {
        k: [*NE, "INSERT INTO person VALUES (1,'a'),(2,'b')", "INSERT INTO knows VALUES (1,2,2020)", "CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows SOURCE KEY (a) REFERENCES person (id) DESTINATION KEY (b) REFERENCES person (id))", "SELECT * FROM GRAPH_TABLE (g MATCH (x IS person)-[IS knows]->(y IS person) COLUMNS (x.name AS x, y.name AS y))"] for k in (S, D, P)}),
]


def norm(v):
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return str(v)
    if isinstance(v, (int, float, str, bool)) or v is None:
        return v
    if isinstance(v, (list, tuple)):
        return [norm(x) for x in v]
    if isinstance(v, dict):
        return {str(k): norm(x) for k, x in v.items()}
    return f"{type(v).__name__}:{v!r}"


def params_for(pid, engine):
    if pid == "p.named_dollar" and engine != P:
        return {"x": 5}
    if pid == "p.numbered" and engine == S:
        return (5,)
    if pid == "p.numbered" and engine == D:
        return [5]
    if pid == "p.list_in":
        return {"x": "[1,2]"} if engine == S else ({"x": [1, 2]} if engine == D else None)
    if pid == "p.reuse_type" and engine != P:
        return {"x": 1}
    return None


def main():
    engine, out = sys.argv[1], sys.argv[2]
    if engine == S:
        import apsw

        version = apsw.sqlitelibversion()

        def fresh():
            c = apsw.Connection(":memory:")

            def run(stmt, params):
                cur = c.cursor()
                cur.execute(stmt, params) if params is not None else cur.execute(stmt)
                return [list(r) for r in cur]

            return run, c.close, c.interrupt
    elif engine == D:
        import duckdb

        version = duckdb.__version__

        def fresh():
            c = duckdb.connect(":memory:")

            def run(stmt, params):
                r = c.execute(stmt, params) if params is not None else c.execute(stmt)
                return [list(x) for x in r.fetchall()]

            return run, c.close, c.interrupt
    else:
        import psycopg

        dsn = sys.argv[3]
        with psycopg.connect(dsn, autocommit=True) as c:
            version = c.execute("SHOW server_version").fetchone()[0].split()[0]

        def fresh():
            c = psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=5000")
            c.execute("DROP SCHEMA IF EXISTS public CASCADE")
            c.execute("CREATE SCHEMA public")

            def run(stmt, params):
                if params is None and stmt == "SELECT 2 = ANY($x)":
                    cur = c.execute("SELECT 2 = ANY(%(x)s)", {"x": [1, 2]})
                else:
                    cur = c.execute(stmt, params)
                return [list(r) for r in cur.fetchall()] if cur.description else []

            return run, c.close, None

    results = {}
    for pid, topic, sqls in PROBES:
        if engine not in sqls:
            results[pid] = {"topic": topic, "na": True}
            continue
        run, close, interrupt = fresh()
        fired = []
        timer = threading.Timer(5.0, lambda: (fired.append(1), interrupt and interrupt()))
        timer.start()
        entry = {"topic": topic, "sql": sqls[engine][-1]}
        try:
            rows = None
            for i, stmt in enumerate(sqls[engine]):
                last = i == len(sqls[engine]) - 1
                rows = run(stmt, params_for(pid, engine) if last else None)
            entry["rows"] = norm(rows)
        except Exception as e:  # noqa: BLE001 - the error text is the result
            entry["error"] = f"{type(e).__name__}: {str(e).splitlines()[0][:220]}"
            entry["failed_at"] = i
        finally:
            timer.cancel()
            if fired and interrupt:
                entry["timeout"] = "still running after 5 s, interrupted"
            close()
        results[pid] = entry
    json.dump({"engine": engine, "version": version, "probes": results}, open(out, "w"), indent=1, ensure_ascii=False)
    print(engine, version, "probes:", len(results), "errors:", sum("error" in r for r in results.values()))


if __name__ == "__main__":
    main()
