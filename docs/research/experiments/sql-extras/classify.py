"""Find the DuckDB and PostgreSQL pieces of syntax in one SQL statement (issue #697).

A tokenizer drops comments, string literals, and quoted identifiers (a literal becomes the token
STR, a quoted name the token QID), so a word inside a string never counts. Rules then read the token
stream. `python classify.py` runs the self-test on hand-written examples.
"""

import re

TOKEN = re.compile(
    r"""--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'|"(?:[^"]|"")*"|`[^`]*`|\[[^\]]*\]
    |::|->>|->|<=>|<->|<\#>|!~\*|!~|~\*|~|<>|<=|>=|!=|\|\||[A-Za-z_][A-Za-z_0-9$]*|\d+(?:\.\d+)?|\S""",
    re.S | re.X,
)

# function names (followed by an opening parenthesis) that SQLite's SQL does not have, and that
# DuckDB, PostgreSQL, or both have. SQLite has: date, time, datetime, julianday, strftime, unixepoch,
# printf, format, group_concat, string_agg (3.44+), concat, concat_ws, min/max with several arguments,
# json_*, and window functions, so none of those is listed.
FUNCS = {
    "greatest", "least", "date_trunc", "date_part", "extract", "to_char", "to_date", "to_timestamp",
    "generate_series", "range", "unnest", "array_agg", "list", "list_agg", "arg_max", "arg_min",
    "max_by", "min_by", "median", "quantile", "quantile_cont", "quantile_disc", "percentile_cont",
    "percentile_disc", "mode", "date_diff", "datediff", "date_sub", "date_add", "age", "time_bucket",
    "date_bin", "regexp_matches", "regexp_replace", "regexp_extract", "regexp_split_to_array",
    "split_part", "string_split", "str_split", "strpos", "position", "left", "right", "now",
    "make_date", "make_timestamp", "epoch", "epoch_ms", "any_value", "first", "last", "bool_or",
    "bool_and", "every", "string_to_array", "array_length", "len", "lpad", "rpad", "repeat",
    "reverse", "isnan", "trunc", "ceil", "ceiling", "floor", "log", "ln", "power", "sign", "mod",
    "bit_count", "md5", "hash", "listagg", "str_agg", "to_json", "json_group_array_agg", "exp", "sqrt",
    "cbrt", "strftime_pg", "generate_subscripts", "array_position", "contains",
    "starts_with", "ends_with", "prefix", "suffix", "initcap", "title", "ucase", "lcase", "if", "iff",
    "nullif_pg", "coalesce_pg", "cardinality", "date_part", "dayofweek", "dow", "hour", "minute",
    "month", "year", "day", "week", "weekofyear", "quarter", "dayname", "monthname", "last_day",
    "datepart", "dateadd", "timestamp_diff", "interval", "histogram", "approx_count_distinct",
    "approx_quantile", "list_sort", "list_distinct", "list_aggregate", "array_to_string", "string_agg_pg",
}
# SQLite 3.54 does have these, so they are not extras even if DuckDB or PostgreSQL has them too
FUNCS -= {"concat_ws", "log", "ln", "power", "sqrt", "exp", "ceil", "ceiling", "floor", "trunc", "mod", "sign"}
# (the maths functions need a build flag in SQLite; HumemDB's build has them or not, which the
# error text of a refused statement shows, so they stay out of the token rules and are read there)


def tokens(sql):
    out = []
    for m in TOKEN.finditer(sql):
        s = m.group(0)
        if s.startswith("--") or s.startswith("/*"):
            continue
        if s[0] == "'":
            out.append("STR")
        elif s[0] in '"`[':
            out.append("QID")
        else:
            out.append(s.lower() if s[0].isalpha() or s[0] == "_" else s)
    return out


def split_statements(sql):
    """Statements separated by a semicolon outside strings and comments; the text is kept as written."""
    parts, start = [], 0
    for m in TOKEN.finditer(sql):
        if m.group(0) == ";":
            parts.append(sql[start : m.start()])
            start = m.end()
    parts.append(sql[start:])
    return [p.strip() for p in parts if re.sub(r"--[^\n]*|/\*.*?\*/", "", p, flags=re.S).strip()]


JOINERS = {"left", "right", "full", "inner", "outer", "cross", "natural"}


def classes(sql):
    t = tokens(sql)
    n = len(t)
    found = set()

    def at(i):
        return t[i] if 0 <= i < n else ""

    for i, w in enumerate(t):
        nxt, nxt2 = at(i + 1), at(i + 2)
        if w in ("asof", "semi", "anti", "positional") and (nxt == "join" or (nxt in JOINERS and nxt2 in JOINERS | {"join"})):
            if at(i - 1) != "as":
                found.add(w + "_join")
        if w == "pivot" and nxt in ("(", "QID") or w == "pivot" and nxt not in ("",) and at(i - 1) in ("from", ")", ","):
            found.add("pivot")
        if w == "unpivot":
            found.add("unpivot")
        if w == "group" and nxt == "by" and nxt2 == "all":
            found.add("group_by_all")
        if w == "order" and nxt == "by" and nxt2 == "all":
            found.add("order_by_all")
        if w == "qualify" and at(i - 1) != "as":
            found.add("qualify")
        if w == "distinct" and nxt == "on" and nxt2 == "(":
            found.add("distinct_on")
        if w == "ilike":
            found.add("ilike")
        if w in ("~", "~*", "!~", "!~*") and (at(i - 1) in ("STR", "QID", ")") or re.fullmatch(r"[a-z_][a-z_0-9$]*", at(i - 1) or "")):
            found.add("regex_operator")
        if w == "similar" and nxt == "to":
            found.add("similar_to")
        if w == "::":
            found.add("cast_colon")
        if w == "*" and nxt == "exclude" and nxt2 == "(":
            found.add("star_exclude")
        elif w == "*" and nxt == "exclude":
            found.add("star_exclude")
        if w == "*" and nxt == "replace" and nxt2 == "(":
            found.add("star_replace")
        if w == "columns" and nxt == "(":
            found.add("columns_expr")
        if w == "rollup" and nxt == "(":
            found.add("rollup")
        if w == "cube" and nxt == "(":
            found.add("cube")
        if w == "grouping" and nxt == "sets":
            found.add("grouping_sets")
        if w == "lateral":
            found.add("lateral")
        if w == "within" and nxt == "group":
            found.add("within_group")
        if w == "using" and nxt == "sample":
            found.add("using_sample")
        if w == "interval" and nxt in ("STR", "(") or w == "interval" and re.fullmatch(r"\d+", nxt or ""):
            found.add("interval_literal")
        if w in ("date", "timestamp", "time", "timestamptz") and nxt == "STR":
            found.add("typed_literal")
        if w == "filter" and nxt == "(" and nxt2 == "where":
            pass  # SQLite has it
        if w == "with" and nxt == "ordinality":
            found.add("with_ordinality")
        if w == "from" and nxt in ("generate_series", "range", "unnest") and at(i + 2) == "(":
            found.add("from_" + nxt)
        if w in FUNCS and nxt == "(" and at(i - 1) not in ("." ,) and w not in ("left", "right", "position", "if", "interval", "extract", "date_part") or w in ("left", "right") and nxt == "(" and at(i - 1) not in ("join", "outer", "inner", "cross", "natural", "full") or w in ("extract", "date_part", "position") and nxt == "(":
            found.add("fn:" + w)
    return found


def _selftest():
    ok = {
        "SELECT t FROM trade ASOF JOIN price ON a=b": {"asof_join", },
        "SELECT t FROM trade x ASOF LEFT JOIN price y ON a=b": {"asof_join"},
        "SELECT * FROM trade AS asof JOIN price ON 1": set(),
        "SELECT 'a ILIKE b ::int QUALIFY' FROM t": set(),
        "SELECT x::int, y::text FROM t": {"cast_colon"},
        "SELECT * EXCLUDE (a, b) FROM t": {"star_exclude"},
        "SELECT a FROM t GROUP BY ALL": {"group_by_all"},
        "SELECT a FROM t -- QUALIFY\n": set(),
        "SELECT a FROM t QUALIFY row_number() OVER (ORDER BY a) = 1": {"qualify"},
        "SELECT DISTINCT ON (a) a, b FROM t": {"distinct_on"},
        "SELECT a FROM t WHERE b ILIKE '%x%'": {"ilike"},
        "SELECT * FROM t PIVOT (sum(x) FOR k IN ('a','b'))": {"pivot"},
        "SELECT a, b FROM t GROUP BY ROLLUP (a, b)": {"rollup"},
        "SELECT a FROM t GROUP BY CUBE (a, b)": {"cube"},
        "SELECT a FROM t GROUP BY GROUPING SETS ((a), ())": {"grouping_sets"},
        "SELECT greatest(1, a), date_trunc('day', ts) FROM t": {"fn:greatest", "fn:date_trunc"},
        "SELECT max(1, a), group_concat(x) FROM t": set(),
        "SELECT a FROM t1 LEFT JOIN t2 ON t1.a = t2.a": set(),
        "SELECT a FROM t WHERE ts > now() - INTERVAL '7 days'": {"interval_literal", "fn:now"},
        "SELECT a FROM t WHERE d = DATE '2026-01-01'": {"typed_literal"},
        "SELECT \"qualify\" FROM t": set(),
        "SELECT a FROM t1 SEMI JOIN t2 USING (a)": {"semi_join"},
        "SELECT a FROM t1 AS anti JOIN t2 ON 1": set(),
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM t": {"fn:percentile_cont", "within_group"},
        "SELECT * FROM generate_series(1, 5)": {"from_generate_series", "fn:generate_series"},
        "SELECT left(name, 2) FROM t": {"fn:left"},
        "SELECT a FROM t1 LEFT JOIN t2 ON 1": set(),
        "SELECT random(), ~1, 1 IS DISTINCT FROM 2": set(),
        "SELECT a FROM t WHERE b ~ 'x'": {"regex_operator"},
    }
    bad = 0
    for sql, want in ok.items():
        got = classes(sql)
        if got != want:
            bad += 1
            print("FAIL", sql, "got", sorted(got), "want", sorted(want))
    print(f"{len(ok) - bad} of {len(ok)} hand-written examples pass")
    assert split_statements("SELECT ';', 1e-9; SELECT 2; -- x") == ["SELECT ';', 1e-9", "SELECT 2"]
    return bad


if __name__ == "__main__":
    raise SystemExit(_selftest())
