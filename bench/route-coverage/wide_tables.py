"""The tables of the generated-statement report, from wide.jsonl and cywide.jsonl: writes wide.md."""

import json
import collections

W = [json.loads(l) for l in open("wide.jsonl")]
C = [json.loads(l) for l in open("cywide.jsonl")]
ran = [r for r in W if "sqlite_error" not in r]
al = [r for r in ran if r["engine"] == "duckdb"]
ref = [r for r in ran if r["engine"] != "duckdb"]
cr = [r for r in C if "err" not in r]
ca = [r for r in cr if r["engine"] == "duckdb"]
cf = [r for r in cr if r["engine"] != "duckdb"]
used = set()


def row(model, name, match, safe):
    rs = [r for r in ref if match(r["fam"])]
    assert rs, name
    for r in rs:
        assert id(r) not in used, (name, r["fam"])
        used.add(id(r))
    plain = sum(r["plain"] in ("same", "order") for r in rs)
    withc = [r for r in rs if r.get("cand_vs")]
    cand = f"{sum(r['cand_vs'] == 'same' for r in withc)}/{len(withc)}" if withc else "none tried"
    return f"| {name} | {model} | {len(rs)} | {plain} | {cand} | {safe} |"


def f(*names):
    return lambda x: x in names


def pre(*p):
    return lambda x: x.startswith(p)


head = [
    "| refused | model set (of 167) | generated | plain DuckDB, same rows | my rewrite, identical | safe if |",
    "|---|---:|---:|---:|---:|---|",
]
first = head + [
    row(
        40,
        "`group_concat`",
        pre("group_concat"),
        "the text is `string_agg` with a total `ORDER BY` inside it (the subquery's order does not carry over by itself), and the column is TEXT or INTEGER: every mismatch was a REAL, which DuckDB prints another way. A `group_concat` with no order matched here too, on small data, which says nothing about large data",
    ),
    row(
        35,
        "`date`, `julianday` difference, `strftime` of an epoch",
        pre("date", "julianday", "strftime"),
        "every stored text is a valid date or NULL (check at run time, give up otherwise, as `strftime` does now); the epoch is in range. Rewrites use `substr`, `date_diff`, `make_timestamp`",
    ),
    row(
        30,
        "`SUM` of a condition, `SUM(CASE ... THEN 1)`",
        lambda x: x.startswith("SUM of") or x.startswith("COALESCE(SUM(CASE"),
        "it is written as `count(*) FILTER (WHERE c)`. I tested it only inside `coalesce(..., 0)`: a bare `SUM` is NULL where `count` is 0, so the rule has to keep that. No overflow is possible",
    ),
    row(
        20,
        "moving frame: `count`, `min`, `max`",
        f("moving frame: count, min, max"),
        "the order is total (or the tie check runs); `min`/`max` of REAL wait for the signed-zero fix",
    ),
    row(
        "(in the row above)",
        "moving frame: `sum`, `avg` of INTEGER",
        f("moving frame: sum, avg, total of integers"),
        "the exact aggregates of `exact_sum.rs` work over a frame, or the sum is shown not to overflow",
    ),
    row(
        "(in the row above)",
        "moving frame: `sum`, `avg` of REAL",
        f("moving frame: sum, avg, total of REAL"),
        "an aggregate that repeats SQLite's add-and-remove arithmetic exists. Without it the last digits differ: keep refused",
    ),
    row(
        20,
        "INTEGER compared with REAL",
        f("INTEGER compared with REAL"),
        "no integer in the comparison is past 2^53 (`9007199254740993 > 9007199254740992.0` is true in SQLite, false in DuckDB), known from column statistics or checked at run time. The generated data did not catch this; a direct probe did",
    ),
    row(
        14,
        "`%` with INTEGER left side and a written non-zero integer",
        f("% with a written non-zero integer"),
        "exactly that shape (`-2^63 % -1` still to be checked); `NULLS FIRST` as usual",
    ),
    row(
        7,
        "`CASE`/`coalesce` mixing types",
        f("coalesce/CASE with branches of different types", "COALESCE(SUM(REAL), 0)"),
        "only INTEGER 0 beside a REAL sum, written as `0.0` where `round` or arithmetic takes it. TEXT mixed with numbers: keep refused",
    ),
    row(
        1,
        "`WITH RECURSIVE`",
        pre("WITH RECURSIVE"),
        "a number series from integer literals with a bounded step. Walks over edges are another question and were not generated",
    ),
]
second = head + [
    row(
        0,
        "`length`, `trim`, `ltrim`, `replace`, `instr`, `nullif`, `sign`, `iif`, `min`/`max` of several",
        lambda x: (
            x
            in (
                "text function: length",
                "text function: trim",
                "text function: ltrim",
                "text function: replace",
                "text function: instr",
                "nullif",
                "arithmetic: sign",
                "iif",
                "min()/max() of several values",
            )
        ),
        "arguments of one known type; `instr` as `strpos`, `min(a, b)` with its NULL rule; `length` of a text with a NUL still to be checked",
    ),
    row(
        0,
        "`ntile`, `percent_rank`, `cume_dist`, `first_value`, `last_value`, `nth_value`, unique order",
        lambda x: x.startswith("window:") and "unique" in x,
        "the order ends in a unique column; `NULLS FIRST`/`LAST` written out",
    ),
    row(
        0,
        "the same and `row_number`, `lag`, `lead`, with ties possible",
        lambda x: x.startswith("window:") and "ties" in x,
        "the tie check that exists gives up (`percent_rank` and `cume_dist` need none)",
    ),
    row(
        0,
        "`sum`/`avg` of `DISTINCT`, `total`",
        pre("aggregate:"),
        "`DISTINCT` goes through the exact aggregates; `total` is `sum` with 0.0 for none",
    ),
    row(
        0,
        "`GLOB`, `LIKE ... ESCAPE`",
        f("GLOB", "LIKE ... ESCAPE"),
        "`GLOB` on a TEXT column (all matched); `ESCAPE` needs the ASCII-only case folding that `LIKE` has now",
    ),
    row(
        0,
        "`%` by zero, by a column, or of a REAL",
        f("% by zero, a column, or a REAL"),
        "SQLite turns both sides into integers first; a function of our own, or keep refused",
    ),
    row(
        0,
        "`upper`, `lower`, `hex`, `unicode`, `printf`, `CAST` to or from TEXT/BLOB",
        lambda x: (
            x.startswith("CAST")
            or x.startswith("printf")
            or x in ("text function: upper", "text function: lower", "text function: hex", "text function: unicode")
        ),
        "a function of our own that repeats SQLite. DuckDB's give other answers: keep refused",
    ),
    row(
        0,
        "`substr`, `LIKE` on an expression",
        f("text function: substr", "LIKE/substr on an expression, not a column", "text ||"),
        "the inner expression is allowed TEXT by itself",
    ),
    row(
        0,
        "`abs`, bit operators, `IS` value, TEXT compared with numbers, `i * big`, `r / i`, `HAVING` beside an integer sum",
        lambda x: (
            x
            in (
                "arithmetic: abs",
                "bit operators",
                "IS / IS NOT a value",
                "comparison across declared types",
                "arithmetic: i * big",
                "arithmetic: r / i",
                "plain GROUP BY (control)",
                "join and group (control)",
            )
        ),
        "mostly keep refused: DuckDB raises, overflows, or compares otherwise",
    ),
]
third = head + [
    row(
        "20 lookups",
        "`json_extract` or `->>` compared with a written text",
        f("json_extract = a text, in WHERE", "->> = a text, in WHERE"),
        "the rewrite also checks `json_type` is a string",
    ),
    row(0, "`json_array_length`", f("json_array_length"), "every document is valid JSON (SQLite raises otherwise)"),
    row(
        0,
        "`json_extract` grouped, summed, or counted",
        pre("json_extract:"),
        "a reader of our own, or a typed copy column: one field holds integers, REALs, texts, and booleans, and DuckDB returns text or JSON",
    ),
    row(
        "20 lookups (`json_each`)",
        "`json_each`, `json_type`",
        f("json_each over an array of texts", "json_type"),
        "a reader of our own: both gave other rows",
    ),
]
left = collections.Counter(r["fam"] for r in ref if id(r) not in used)
assert not left, left


def cause(r):
    m = r["reason"]
    if "no form for the copy" in m:
        return {
            "undirected, one label": "an undirected relationship between one label",
            "type with two label pairs, target open": "a target that may be one of several labels",
            "label alternation": "a target that may be one of several labels",
            "variable length": "a variable-length path",
            "start from one node": "a start from one node by `id`",
        }.get(r["pattern"], "other, no form for the copy")
    if "not one query" in m:
        return "a `DATE` or datetime property used by the read"
    if "held in the copy with another type" in m:
        return "a `BOOL` or list property"
    if "humemdb_mod" in m:
        return "`%` (the compiler writes `humemdb_mod`)"
    if "humemdb_lower" in m:
        return "`toLower` (`humemdb_lower`)"
    if "json_group_array" in m:
        return "`collect()`"
    if "node or relationship column" in m:
        return "a whole node returned"
    if "substr" in m:
        return "`STARTS WITH`"
    return "other: " + m[:60]


cc = collections.Counter(cause(r) for r in cf)
need = {
    "a `DATE` or datetime property used by the read": "the check that the values have the standard form runs before the copy is asked, and the read still routes",
    "a target that may be one of several labels": "the planner's `Union` counts for the copy (`may_scan`), and the union of the tables is checked like any compound read",
    "an undirected relationship between one label": "the same, with the self-loop counted once as SQLite's plan does",
    "a variable-length path": "a DuckDB form of the walk with the same rows",
    "a start from one node by `id`": "nothing for a lookup; a multi-hop aggregate from one node could be priced instead of excluded",
    "a `BOOL` or list property": "the copy holds the column with SQLite's type, or the rule reads the other one",
    "`%` (the compiler writes `humemdb_mod`)": "the router has a rule for `humemdb_mod`",
    "`toLower` (`humemdb_lower`)": "the copy registers `humemdb_lower`",
    "`collect()`": "an ordered list aggregate that gives the same JSON text",
    "a whole node returned": "low value: rows come from SQLite",
    "`STARTS WITH`": "a rule for its compiled `substr`",
}
zero = sum(1 for r in al if r["allowed_vs"] == "DIFFERS")
czero = sum(1 for r in ca if r["vs"] == "DIFFERS")
n = lambda v: f"{v:,}"
out = (
    [
        f"**Wider test: {n(len(ran) + len(cr))} generated statements on hard data. It found one difference on statements the router allows today: `min`/`max` of a REAL may return the other signed zero on DuckDB.**",
        "",
        "```sql",
        "CREATE TABLE z(g INTEGER, r REAL);",
        "INSERT INTO z VALUES (1, 0.0), (1, -0.0), (2, -0.0), (2, 0.0);  -- -0.0 bound as a parameter",
        "SELECT g, min(r) FROM z GROUP BY g ORDER BY g;",
        "-- SQLite: (1, 0.0), (2, -0.0)    forced DuckDB: (1, -0.0), (2, 0.0)",
        "```",
        "",
        f"`max(r)` does the same, and so does Cypher `min(a.r)`/`max(a.r)`. The two values are equal as numbers, but not the same bits. All {zero} SQL and {czero} Cypher differences are this; the other {n(len(al) - zero)} SQL and {len(ca) - czero} Cypher statements that used DuckDB gave SQLite's answer.",
        "",
        f'SQL: {n(len(ran))} statements ran, {len(al)} used DuckDB, {n(len(ref))} were refused. Each refused one also ran on plain DuckDB 2.0.1, as written and in a rewrite I wrote by hand. "Same rows" ignores order (NULL placement, which the router writes out). A full score on this data is evidence for a rule, not a proof.',
        "",
        "**Rule candidates that the model-written set needs**, by how often it is refused there:",
        "",
    ]
    + first
    + [
        "",
        "<details><summary>Candidates the model-written set did not need (SQL functions, windows, JSON)</summary>",
        "",
    ]
    + second
    + ["", "**JSON**", ""]
    + third
    + [
        "",
        "</details>",
        "",
        f"**Cypher**: {len(cr)} generated reads, {len(ca)} used DuckDB, {len(cf)} refused. Plain DuckDB cannot run Cypher, so only the first refusal reason is counted. The mix is mine, so the counts rank causes within this set, not real traffic.",
        "",
        "| refused for | reads | would need |",
        "|---|---:|---|",
    ]
    + [f"| {k} | {v} | {need.get(k, 'not looked at')} |" for k, v in cc.most_common()]
    + [
        "",
        "The hard data: NULLs, ties, integers past 2^53, `-0.0`, unicode, number-like and empty text, leap days, two datetime spellings, and JSON fields that change type from row to row. Not in it: BLOBs, infinities, NUL characters, invalid dates, invalid JSON, and columns that mix storage types, so a rule built from this list needs those added to `tests/differential.rs`. No router change, no PR, no speed measured.",
    ]
)
open("wide.md", "w").write("\n".join(out) + "\n")
