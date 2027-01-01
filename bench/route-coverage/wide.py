"""Generated SQL on hard data, refused statements also on plain DuckDB: writes wide.jsonl."""

import json
import os
import subprocess
import random
import collections
import itertools
import math
from pathlib import Path
import duckdb

BIN = os.environ["RUNNER"]
S = Path(".")
R = random.Random(857)
G = ["a", "b", "A", "é", "ß", "", None, "b "]
I = [0, 1, 2, 3, 5, -1, -7, 10, 100, None]
BIG = [2**53, 2**53 + 1, -(2**53) - 1, 10**15, 0, 1, None, 4 * 10**18]
REAL = [0.0, -0.0, 0.1, 0.2, 0.3, 0.5, 1.5, 2.5, -2.5, 3.0, 100.0, 1e15, 1e-9, None]
TEXT = ["abc", "ABC", "aBc", "é", "É", "10", "9", " 1", "1.0", "a%b", "a_b", "", None, "😀x", "zz", "Abcdef", "a,b"]
DATE = ["2024-02-28", "2024-02-29", "2024-03-01", "2025-12-31", "2026-01-01", "2026-03-15", None]
TIME = ["00:00:00", "09:30:15", "23:59:59", "12:00:00"]


def doc():
    d = {}
    for k, vs in (
        ("n", [1, 2, -3, 0, 2**53 + 1, 2.5, "7", None, True]),
        ("s", ["a", "é", "", None, "10", 5]),
        ("tags", [[], ["x"], ["x", "y"], ["y", "y"], None]),
    ):
        v = R.choice(vs + ["<absent>"])
        if v != "<absent>":
            d[k] = v
    return json.dumps(d, ensure_ascii=R.random() < 0.5) if R.random() > 0.05 else None


def ts():
    d = R.choice(DATE)
    return None if d is None else d + R.choice([" ", "T"]) + R.choice(TIME)


T = [
    (
        n,
        R.choice(G),
        R.randint(0, 6),
        R.choice(I),
        R.choice(BIG),
        R.choice(REAL),
        R.choice(TEXT),
        R.choice(DATE),
        ts(),
        None if R.random() < 0.05 else R.choice([-86401, -1, 0, 59, 3600, 86399, 86400]) + R.choice([0, 1700000000]),
        doc(),
    )
    for n in range(1, 401)
]
U = [(n, R.choice(G), R.choice(I), R.choice(REAL), R.randint(1, 450)) for n in range(1, 61)]
DDL = {
    "t": (
        "id INTEGER PRIMARY KEY, g TEXT, k INTEGER, i INTEGER, big INTEGER, r REAL, s TEXT, d TEXT, ts TEXT, ep INTEGER, doc TEXT",
        T,
    ),
    "u": ("id INTEGER PRIMARY KEY, g TEXT, w INTEGER, x REAL, tid INTEGER", U),
}
items = []


def add(fam, sql, cand=None):
    items.append((fam, " ".join(sql.split()), " ".join(cand.split()) if cand else None))


def pick(n, *axes):
    combos = list(itertools.product(*axes))
    R.shuffle(combos)
    return combos[:n]


KEYS = ["g", "k", "d", "s", "i"]
WH = [
    "",
    "WHERE i > 0",
    "WHERE g IS NOT NULL",
    "WHERE r < 2.5",
    "WHERE s <> ''",
    "WHERE d >= '2025-01-01'",
    "WHERE k IN (1, 2, 3)",
    "WHERE i IS NULL OR i < 3",
    "WHERE s IS NOT NULL",
    "WHERE k <> 2",
    "WHERE id > 100",
    "WHERE ep > 0",
]
# 1-2 group_concat
for key, col, sep, w in pick(150, KEYS, ["s", "id", "g", "i", "r"], ["','", "', '", "'|'"], WH):
    sub = f"(SELECT {key}, {col} AS v FROM t {w} ORDER BY {key}, {col})"
    add(
        "group_concat fed by an ordered subquery",
        f"SELECT {key}, group_concat(v, {sep}) FROM {sub} GROUP BY {key} ORDER BY {key}",
        f"SELECT {key}, string_agg(CAST(v AS VARCHAR), {sep} ORDER BY v NULLS FIRST) FROM {sub} GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
for key, col, sep, w in pick(220, KEYS, ["s", "id", "g", "i"], ["','", "', '"], WH):
    o = f"{col}, id"
    add(
        "group_concat with ORDER BY inside",
        f"SELECT {key}, group_concat({col}, {sep} ORDER BY {o}) FROM t {w} GROUP BY {key} ORDER BY {key}",
        f"SELECT {key}, string_agg(CAST({col} AS VARCHAR), {sep} ORDER BY {col} NULLS FIRST, id) FROM t {w} GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
    add(
        "group_concat with no order at all",
        f"SELECT {key}, group_concat({col}, {sep}) FROM t {w} GROUP BY {key} ORDER BY {key}",
        f"SELECT {key}, string_agg(CAST({col} AS VARCHAR), {sep}) FROM t {w} GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
# 3-5 dates
for col, w in pick(60, ["d", "ts"], WH):
    add(
        "date(x)",
        f"SELECT date({col}) AS day, count(*) FROM t {w} GROUP BY day ORDER BY day",
        f"SELECT substr({col}, 1, 10) AS day, count(*) FROM t {w} GROUP BY day ORDER BY day NULLS FIRST",
    )
for a, b, agg, key, w in pick(100, ["d", "ts"], ["d", "'2024-01-01'"], ["min", "max"], ["g", "k"], WH[:4]):
    add(
        "julianday difference",
        f"SELECT {key}, CAST(julianday(date({agg}({a}))) - julianday(date(min({b}))) AS INTEGER) FROM t {w} GROUP BY {key} ORDER BY {key}",
        f"SELECT {key}, date_diff('day', CAST(substr(min({b}),1,10) AS DATE), CAST(substr({agg}({a}),1,10) AS DATE)) FROM t {w} GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
for fmt, col, w in pick(60, ["%H", "%Y-%m", "%Y-%m-%d", "%d", "%j", "%W", "%s"], ["ep"], WH[:4]):
    add(
        "strftime of an epoch integer ('unixepoch')",
        f"SELECT strftime('{fmt}', {col}, 'unixepoch') AS b, count(*) FROM t {w} GROUP BY b ORDER BY b",
        None
        if fmt == "%s"
        else f"SELECT strftime(make_timestamp({col} * 1000000), '{fmt}') AS b, count(*) FROM t {w} GROUP BY b ORDER BY b NULLS FIRST",
    )
for mod, col, w in pick(
    60, ["start of month", "start of year", "+1 day", "-7 days", "+1 month", "start of day"], ["d", "ts"], WH[:5]
):
    u = {
        "start of month": f"strftime(date_trunc('month', CAST(substr({col},1,10) AS DATE)), '%Y-%m-%d')",
        "start of year": f"strftime(date_trunc('year', CAST(substr({col},1,10) AS DATE)), '%Y-%m-%d')",
        "start of day": f"substr({col},1,10)",
        "+1 day": f"strftime(CAST(substr({col},1,10) AS DATE) + 1, '%Y-%m-%d')",
        "-7 days": f"strftime(CAST(substr({col},1,10) AS DATE) - 7, '%Y-%m-%d')",
        "+1 month": f"strftime(CAST(substr({col},1,10) AS DATE) + INTERVAL 1 MONTH, '%Y-%m-%d')",
    }[mod]
    add(
        "date modifiers (start of, +N days, +N months)",
        f"SELECT date({col}, '{mod}') AS b, count(*) FROM t {w} GROUP BY b ORDER BY b",
        f"SELECT {u} AS b, count(*) FROM t {w} GROUP BY b ORDER BY b NULLS FIRST",
    )


# 6 frames
def win(expr, order, frame, part):
    return f"SELECT id, {expr} OVER (PARTITION BY {part} ORDER BY {order} {frame}) FROM t ORDER BY id"


for f, col, n, part, order in pick(
    200,
    ["sum", "avg", "count", "min", "max", "total"],
    ["i", "r", "id"],
    [1, 2, 6],
    ["g", "k"],
    ["id", "d, id", "ep, id"],
):
    frame = R.choice(
        [
            f"ROWS BETWEEN {n} PRECEDING AND CURRENT ROW",
            f"ROWS BETWEEN {n} PRECEDING AND {n} FOLLOWING",
            f"ROWS {n} PRECEDING",
        ]
    )
    o2 = ", ".join(x + " NULLS FIRST" for x in order.split(", "))
    fam = "moving frame: " + (
        "count, min, max"
        if f in ("count", "min", "max")
        else "sum, avg, total of integers"
        if col != "r"
        else "sum, avg, total of REAL"
    )
    add(
        fam,
        win(f"{f}({col})", order, frame, part),
        win(f"{'sum' if f == 'total' else f}({col})", o2, frame, part) if f != "total" else None,
    )
# 7 int vs real
for a, op, agg, key in pick(
    100, ["i", "big", "k"], [">", ">=", "=", "<", "<>"], ["avg(i)", "avg(r)", "max(r)", "avg(big)"], ["g", "k"]
):
    q = f"SELECT id FROM t p WHERE p.{a} {op} (SELECT {agg} FROM t q WHERE q.{key} = p.{key}) ORDER BY id"
    add("INTEGER compared with REAL", q, q)
for a, op, c in pick(80, ["i", "big", "k"], [">", "=", "<=", "<>"], ["2.5", "9007199254740992.0", "0.0", "1e15", "r"]):
    q = f"SELECT count(*), min(id), max(id) FROM t WHERE {a} {op} {c}"
    add("INTEGER compared with REAL", q, q)
# 8 modulo
for a, m, key, w in pick(
    150, ["i", "ep", "big", "id", "r"], ["3", "-3", "0", "86400", "24", "i", "2.5"], ["k", "g"], WH[:4]
):
    q = f"SELECT {key}, {a} % {m} AS h, count(*) FROM t {w} GROUP BY {key}, h ORDER BY {key}, h"
    fam = (
        "% with a written non-zero integer"
        if m in ("3", "-3", "86400", "24") and a != "r"
        else "% by zero, a column, or a REAL"
    )
    add(
        fam,
        q,
        f"SELECT {key}, {a} % {m} AS h, count(*) FROM t {w} GROUP BY {key}, h ORDER BY {key} NULLS FIRST, h NULLS FIRST",
    )
# 9 sum of conditions
CONDS = [
    "g = 'a'",
    "i > 0",
    "r < 1.5",
    "s = 'abc'",
    "d >= '2025-01-01'",
    "i IS NULL",
    "k = 2 AND i > 0",
    "k = 1 OR i < 0",
]
for c, key, w in pick(140, CONDS, KEYS, WH[:4]):
    for form in ("SUM(CASE WHEN {c} THEN 1 ELSE 0 END)", "SUM(CASE WHEN {c} THEN 1 END)", "SUM({c})"):
        e = form.format(c=c)
        q = f"SELECT {key}, COALESCE({e}, 0) FROM t {w} GROUP BY {key} ORDER BY {key}"
        fam = "SUM of a condition, SUM(x = y)" if form == "SUM({c})" else "COALESCE(SUM(CASE ... THEN 1 ...), 0)"
        add(
            fam,
            q,
            f"SELECT {key}, count(*) FILTER (WHERE {c}) FROM t {w} GROUP BY {key} ORDER BY {key} NULLS FIRST"
            if "THEN 1 END" not in form
            else f"SELECT {key}, count(*) FILTER (WHERE {c}) FROM t {w} GROUP BY {key} ORDER BY {key} NULLS FIRST",
        )
# 10 mixed case
for a, b, key in pick(90, ["r", "i", "s", "g", "k"], ["0", "0.0", "'none'", "i", "r", "-1"], ["g", "k", "d"]):
    q = f"SELECT id, COALESCE({a}, {b}) FROM t ORDER BY id"
    add("coalesce/CASE with branches of different types", q, q)
    q = f"SELECT {key}, ROUND(COALESCE(SUM(CASE WHEN k = 1 THEN r END), 0), 2) FROM t GROUP BY {key} ORDER BY {key}"
    add("COALESCE(SUM(REAL), 0)", q, q.replace(", 0), 2)", ", 0.0), 2)") + " NULLS FIRST")
# 11 recursive
for lo, hi, step in pick(60, [0, 1, -3], [5, 23, 100], [1, 2, 5]):
    q = f"WITH RECURSIVE h(x) AS (SELECT {lo} UNION ALL SELECT x + {step} FROM h WHERE x < {hi}) SELECT h.x, count(t.id) FROM h LEFT JOIN t ON t.k = h.x GROUP BY h.x ORDER BY h.x"
    add("WITH RECURSIVE (number series)", q, q)
# 12 text
for col, pat in pick(60, ["s", "g"], ["a%", "%B%", "_b%", "é%", "a\\_b", "100"]):
    q = f"SELECT count(*) FROM t WHERE {col} LIKE '{pat}' ESCAPE '\\'"
    add("LIKE ... ESCAPE", q, f"SELECT count(*) FROM t WHERE lower({col}) LIKE lower('{pat}') ESCAPE '\\'")
    q = f"SELECT count(*) FROM t WHERE {col} GLOB '{pat.replace('%', '*').replace('_', '?')}'"
    add("GLOB", q, q)
for e in [
    "upper(s)",
    "lower(s)",
    "length(s)",
    "trim(s)",
    "replace(s, 'a', 'x')",
    "instr(s, 'b')",
    "substr(upper(s), 1, 2)",
    "substr(s, -2)",
    "s || '-' || g",
    "ltrim(s)",
    "hex(s)",
    "unicode(s)",
]:
    for key, w in pick(20, ["g", "k", "d"], WH[:5]):
        q = f"SELECT {e} AS e, count(*) FROM t {w} GROUP BY e ORDER BY e"
        add(
            "text function: " + e.split("(")[0] if "||" not in e else "text ||",
            q,
            q.replace("ORDER BY e", "ORDER BY e NULLS FIRST")
            .replace("instr(s", "strpos(s")
            .replace("unicode(s", "ord(s"),
        )
    q = f"SELECT count(*) FROM t WHERE {e} LIKE 'a%'"
    add("LIKE/substr on an expression, not a column", q, f"SELECT count(*) FROM t WHERE lower({e}) LIKE 'a%'")
# 13 casts
for col, ty, key in pick(90, ["s", "r", "i", "g", "big", "d"], ["INTEGER", "TEXT", "REAL", "BLOB"], ["k", "g", "d"]):
    q = f"SELECT CAST({col} AS {ty}) AS c, count(*) FROM t GROUP BY c ORDER BY c"
    u = {"INTEGER": "BIGINT", "REAL": "DOUBLE", "TEXT": "VARCHAR", "BLOB": "BLOB"}[ty]
    cand = f"SELECT TRY_CAST({'trunc(%s)' % col if (col == 'r' and ty == 'INTEGER') else col} AS {u}) AS c, count(*) FROM t GROUP BY c ORDER BY c NULLS FIRST"
    add(
        f"CAST to {ty} from "
        + {"s": "TEXT", "g": "TEXT", "d": "TEXT", "r": "REAL", "i": "INTEGER", "big": "INTEGER"}[col],
        q,
        cand,
    )
# 14-16 scalar and aggregates
for e, key in pick(
    80,
    [
        "min(i, k)",
        "max(i, 2)",
        "nullif(i, 0)",
        "iif(i > 0, 1, 0)",
        "abs(i)",
        "abs(r)",
        "sign(r)",
        "ceil(r)",
        "floor(r)",
        "i / k",
        "r / i",
        "i + r",
        "printf('%d', i)",
        "format('%.2f', r)",
        "i & 3",
        "i << 1",
        "-i",
        "i * big",
    ],
    ["g", "k", "d", "s", "i"],
):
    q = (
        f"SELECT {key}, sum({e}) FROM t GROUP BY {key} ORDER BY {key}"
        if not e.startswith(("printf", "format"))
        else f"SELECT {e} AS e, count(*) FROM t GROUP BY e ORDER BY e"
    )
    fam = {
        "min": "min()/max() of several values",
        "max": "min()/max() of several values",
        "nul": "nullif",
        "iif": "iif",
        "pri": "printf/format",
        "for": "printf/format",
        "i &": "bit operators",
        "i <": "bit operators",
    }.get(e[:3], "arithmetic: " + e.split("(")[0])
    c = (
        q.replace("min(i, k)", "CASE WHEN i IS NULL OR k IS NULL THEN NULL ELSE least(i, k) END")
        .replace("max(i, 2)", "CASE WHEN i IS NULL THEN NULL ELSE greatest(i, 2) END")
        .replace("iif(", "if(")
    )
    add(
        fam,
        q,
        (
            c.replace("ORDER BY " + key, "ORDER BY " + key + " NULLS FIRST")
            if "ORDER BY e" not in c
            else c + " NULLS FIRST"
        ),
    )
for f, col, key in pick(
    160,
    ["sum(DISTINCT {})", "avg(DISTINCT {})", "total({})", "count(DISTINCT {})", "total(DISTINCT {})"],
    ["i", "r", "k"],
    ["g", "k", "d", "s"],
):
    e = f.format(col)
    q = f"SELECT {key}, {e} FROM t GROUP BY {key} ORDER BY {key}"
    add(
        "aggregate: " + f.replace("({})", "()").replace("DISTINCT {}", "DISTINCT"),
        q,
        None if f.startswith("total") else q + " NULLS FIRST",
    )
# 17 JSON
J = [("$.n", "BIGINT"), ("$.s", "VARCHAR"), ("$.tags", "VARCHAR"), ("$.missing", "VARCHAR")]
for (p, ty), key, w in pick(160, J, ["g", "k", "d"], WH):
    q = f"SELECT json_extract(doc, '{p}') AS v, count(*) FROM t {w} GROUP BY v ORDER BY v"
    add(
        f"json_extract: {p} grouped",
        q,
        f"SELECT json_extract_string(doc, '{p}') AS v, count(*) FROM t {w} GROUP BY v ORDER BY v NULLS FIRST",
    )
    q = f"SELECT {key}, sum(json_extract(doc, '$.n')), count(json_extract(doc, '{p}')) FROM t {w} GROUP BY {key} ORDER BY {key}"
    add(
        "json_extract: sum and count",
        q,
        f"SELECT {key}, sum(TRY_CAST(json_extract_string(doc, '$.n') AS DOUBLE)), count(json_extract_string(doc, '{p}')) FROM t {w} GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
    q = f"SELECT {key}, count(*) FROM t WHERE json_extract(doc, '$.s') = 'a' GROUP BY {key} ORDER BY {key}"
    add(
        "json_extract = a text, in WHERE",
        q,
        f"SELECT {key}, count(*) FROM t WHERE json_type(doc, '$.s') = 'VARCHAR' AND json_extract_string(doc, '$.s') = 'a' GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
    q = f"SELECT {key}, count(*) FROM t WHERE doc ->> '$.s' = 'a' GROUP BY {key} ORDER BY {key}"
    add(
        "->> = a text, in WHERE",
        q,
        f"SELECT {key}, count(*) FROM t WHERE json_extract_string(doc, '$.s') = 'a' GROUP BY {key} ORDER BY {key} NULLS FIRST",
    )
for key, w in pick(60, ["g", "k", "d", "s"], WH):
    q = f"SELECT j.value AS v, count(*) FROM t, json_each(t.doc, '$.tags') j {w} GROUP BY v ORDER BY v"
    add(
        "json_each over an array of texts",
        q,
        f"SELECT j.v AS v, count(*) FROM t, unnest(CAST(json_extract(doc, '$.tags') AS VARCHAR[])) j(v) {w} GROUP BY v ORDER BY v NULLS FIRST",
    )
    q = f"SELECT {key}, sum(json_array_length(doc, '$.tags')) FROM t {w} GROUP BY {key} ORDER BY {key}"
    add("json_array_length", q, q + " NULLS FIRST")
    q = f"SELECT json_type(doc, '$.n') AS v, count(*) FROM t {w} GROUP BY v ORDER BY v"
    add("json_type", q, q + " NULLS FIRST")
# 18-21
for fn, order, part in pick(
    150,
    [
        "ntile(4)",
        "percent_rank()",
        "cume_dist()",
        "first_value(i)",
        "last_value(i)",
        "nth_value(i, 2)",
        "dense_rank()",
        "rank()",
        "row_number()",
        "lag(i, 2, 0)",
        "lead(r)",
    ],
    ["id", "i", "d", "r, id", "k DESC, id"],
    ["g", "k", "d", "s"],
):
    q = f"SELECT id, {fn} OVER (PARTITION BY {part} ORDER BY {order}) FROM t ORDER BY id"
    o2 = ", ".join(x + (" NULLS LAST" if "DESC" in x else " NULLS FIRST") for x in order.split(", "))
    add(
        "window: " + fn.split("(")[0] + (" (ties possible)" if "id" not in order else " (unique order)"),
        q,
        q.replace(f"ORDER BY {order})", f"ORDER BY {o2})"),
    )
for col, dirn, n in pick(80, ["i", "r", "g", "s", "d", "big"], ["ASC", "DESC"], [1, 5, 50]):
    q = f"SELECT {col}, id FROM t ORDER BY {col} {dirn}, id LIMIT {n}"
    add(
        "ORDER BY ... LIMIT with NULLs",
        q,
        q.replace(f"{dirn}, id", f"{dirn} NULLS {'FIRST' if dirn == 'ASC' else 'LAST'}, id"),
    )
for key, agg, w, h in pick(
    220,
    KEYS,
    ["count(*)", "sum(i)", "avg(r)", "max(s)", "min(d)"],
    WH,
    ["", "HAVING count(*) > 3", "HAVING max(i) > 2"],
):
    q = f"SELECT {key}, {agg} FROM t {w} GROUP BY {key} {h} ORDER BY 2 DESC, 1 LIMIT 10"
    add("plain GROUP BY (control)", q, q.replace("ORDER BY 2 DESC, 1", "ORDER BY 2 DESC NULLS LAST, 1 NULLS FIRST"))
for key, agg, w in pick(180, ["g", "k"], ["count(*)", "sum(u.w)", "avg(u.x)", "max(t.s)", "count(DISTINCT t.g)"], WH):
    q = f"SELECT t.{key}, {agg} FROM t LEFT JOIN u ON u.tid = t.id {w.replace('WHERE ', 'WHERE t.')} GROUP BY t.{key} ORDER BY t.{key}"
    add("join and group (control)", q, q + " NULLS FIRST")
for a, b, op in pick(
    60, ["i", "r", "s", "big"], ["'10'", "1", "1.0", "''", "NULL"], ["=", "<", ">", "IS", "IS NOT", "IN"]
):
    q = f"SELECT count(*) FROM t WHERE {a} {op} {'(%s, 2)' % b if op == 'IN' else b}"
    add(
        "comparison across declared types" if op not in ("IS", "IS NOT") else "IS / IS NOT a value",
        q,
        q.replace(" IS NOT ", " IS DISTINCT FROM ").replace(" IS ", " IS NOT DISTINCT FROM ") if b != "NULL" else q,
    )
# time series
for w_, key, agg, col in pick(
    120, [60, 900, 3600, 86400], ["k", "g"], ["avg", "min", "max", "sum", "count"], ["r", "i"]
):
    q = f"SELECT {key}, (ep / {w_}) * {w_} AS b, {agg}({col}) FROM t GROUP BY {key}, b ORDER BY {key}, b"
    add(
        "time series: epoch buckets by integer division",
        q,
        q.replace(f"(ep / {w_})", f"(ep // {w_})").replace(
            f"ORDER BY {key}, b", f"ORDER BY {key} NULLS FIRST, b NULLS FIRST"
        ),
    )
for key, col in pick(30, ["k", "g"], ["r", "i", "ep", "d", "s"]):
    q = f"SELECT {key}, id, {col} FROM (SELECT {key}, id, {col}, row_number() OVER (PARTITION BY {key} ORDER BY ep DESC, id) AS n FROM t) WHERE n = 1 ORDER BY {key}"
    add("time series: latest row per series", q, q.replace("ep DESC, id", "ep DESC NULLS LAST, id") + " NULLS FIRST")
    q = f"SELECT {key}, id, ep - lag(ep) OVER (PARTITION BY {key} ORDER BY ep, id) AS gap FROM t ORDER BY id"
    add("time series: gap to the row before", q, q.replace("ORDER BY ep, id)", "ORDER BY ep NULLS FIRST, id)"))
items = list({(f, s): (f, s, c) for f, s, c in items}.values())
# run
ops = []
for t, (ddl, rows) in DDL.items():
    ops.append({"op": "exec", "text": f"CREATE TABLE {t} ({ddl})"})
    ops.append(
        {
            "op": "insert",
            "text": f"INSERT INTO {t} VALUES ({','.join('?' * len(rows[0]))})",
            "rows": [[{"$r": repr(v)} if isinstance(v, float) else v for v in r] for r in rows],
        }
    )
ops.append({"op": "exec", "text": "ANALYZE"})
ops += [{"op": "q", "id": n, "text": s, "params": []} for n, (f, s, c) in enumerate(items)]
(S / "w.in").write_text("".join(json.dumps(o) + "\n" for o in ops))
for f in S.glob("w.db*"):
    f.unlink()
subprocess.run([BIN, "w.db", "w.in", "w.out"], check=True)
res = {o["id"]: o for o in map(json.loads, open("w.out")) if o.get("id") is not None}
assert not [o for o in map(json.loads, open("w.out")) if "error" in o]
con = duckdb.connect(":memory:")
con.execute("SET threads=4")
for t, (ddl, rows) in DDL.items():
    con.execute(
        f"CREATE TABLE {t} ({ddl.replace(' INTEGER', ' BIGINT').replace(' REAL', ' DOUBLE').replace(' TEXT', ' VARCHAR')})"
    )
    con.executemany(f"INSERT INTO {t} VALUES ({','.join('?' * len(rows[0]))})", rows)


def cell(v):
    if v is None:
        return None
    if isinstance(v, int):
        return ("i", int(v))
    if type(v).__name__ in ("float", "Decimal"):
        return ("r", repr(float(v)))
    if isinstance(v, bytes):
        return ("o", v.hex())
    return ("t", str(v))


def scell(c):
    if c is None:
        return None
    ((k, v),) = c.items()
    if k == "o" and v.startswith("Blob("):
        return ("o", bytes(json.loads(v[5:-1])).hex())
    return (k, v)


def loose(c):
    if c is None:
        return None
    k, v = c
    if k in ("i", "r"):
        x = float(v)
        return ("n", "nan" if math.isnan(x) else float(f"{x:.12g}") + 0.0)
    return c


def compare(want, sql):
    try:
        got = [[cell(v) for v in row] for row in con.execute(sql).fetchall()]
    except Exception as e:
        return "raises", str(e).split("\n")[0][:160]
    if want == got:
        return "same", None
    if sorted(map(repr, want)) == sorted(map(repr, got)):
        return "order", None
    a = [[loose(c) for c in r] for r in want]
    b = [[loose(c) for c in r] for r in got]
    if sorted(map(repr, a)) == sorted(map(repr, b)):
        return "digits or type", None
    if len(a) != len(b):
        return "differs", f"{len(a)} rows, DuckDB {len(b)}"
    d = next(((x, y) for x, y in zip(sorted(a, key=repr), sorted(b, key=repr)) if x != y))
    return "differs", f"SQLite row {d[0]}, DuckDB {d[1]}"[:220]


out = []
for n, (f, s, c) in enumerate(items):
    o = res[n]
    r = {"fam": f, "sql": s, "cand": c}
    if "sqlite_error" in o:
        r["sqlite_error"] = o["sqlite_error"][:150]
        out.append(r)
        continue
    want = [[scell(x) for x in row] for row in o["sqlite"]]
    r["engine"] = o.get("engine")
    r["reason"] = o.get("reason") or o.get("forced_error")
    if o.get("engine") == "duckdb":
        got = [[scell(x) for x in row] for row in o["forced"]]
        r["allowed_vs"] = (
            "same" if want == got else "order" if sorted(map(repr, want)) == sorted(map(repr, got)) else "DIFFERS"
        )
    else:
        r["plain"], r["plain_eg"] = compare(want, s)
        if c:
            r["cand_vs"], r["cand_eg"] = compare(want, c)
    out.append(r)
Path("wide.jsonl").write_text("".join(json.dumps(r) + "\n" for r in out))
ran = [r for r in out if "sqlite_error" not in r]
al = [r for r in ran if r["engine"] == "duckdb"]
print(
    "generated",
    len(out),
    "ran",
    len(ran),
    "allowed",
    len(al),
    collections.Counter(r["allowed_vs"] for r in al),
    "refused",
    len(ran) - len(al),
)
print("sqlite errors", collections.Counter(r["fam"] for r in out if "sqlite_error" in r).most_common(12))
for r in al:
    if r["allowed_vs"] != "same":
        print("ALLOWED", r["allowed_vs"], r["fam"], r["sql"])
fam = collections.defaultdict(list)
for r in ran:
    fam[r["fam"]].append(r)
for f, rs in sorted(fam.items(), key=lambda x: -sum(r["engine"] != "duckdb" for r in x[1])):
    ref = [r for r in rs if r["engine"] != "duckdb"]
    if not ref:
        continue
    p = collections.Counter(r["plain"] for r in ref)
    c = collections.Counter(r.get("cand_vs", "none") for r in ref)
    eg = next((r for r in ref if r.get("cand_vs") in ("differs", "raises")), None)
    print(
        f"## {f}: {len(ref)}/{len(rs)} plain={dict(p)} cand={dict(c)}\n   reason: {collections.Counter(r['reason'][:100] for r in ref).most_common(2)}"
    )
    if eg:
        print("   eg:", eg["cand_eg"], "|", eg["sql"][:170])
