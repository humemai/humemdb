"""The features of one statement (humemdb#616), each with what it costs to get at query time (`COST`)."""

import math
import re

# what each group costs when a statement is first seen; `plan_ns` and `estimate_ns` of every line say how much
COST = {
    "formula": "the estimate the router makes today: nothing more",
    "plan": "SQLite's plan, which the estimate already asks for, and row counts from sqlite_stat1: one walk of both",
    "text": "counts over the parsed statement, which routing parses already for its safety check: one walk",
    "schema": "column types, widths, and distinct counts: kept per schema version; widths and distinct counts need ANALYZE-like sampling that the router does not do today",
    "machine": "one fixed read on each engine, once per database file and machine",
    "result": "known only after a first run (rows, bytes, SQLite's work counters): free for a repeated statement",
}
# the groups of each feature set that validation chooses between; `result` is reported apart
SETS = {
    "formula": ("formula",),
    "plan": ("formula", "plan"),
    "text": ("formula", "plan", "text", "machine"),
    "all": ("formula", "plan", "text", "schema", "machine"),
    "after_a_run": ("formula", "plan", "text", "schema", "machine", "result"),
}
ESTIMATE = re.compile(
    r"sqlite_ns: ([\d.e+-]+), duck_rows: ([\d.e+-]+), touched: ([\d.e+-]+).*?may_end_early: (\w+), "
    r"only_counts: (\w+), varies: (\w+), whole_table: (\w+)"
)


def log(v):
    return math.log1p(max(v, 0.0))


def aliases(sql, tables):
    found = {t: t for t in tables}
    for table, alias in re.findall(r'(?:FROM|JOIN|,)\s+[`"]?(\w+)[`"]?(?:\s+(?:AS\s+)?[`"]?(\w+)[`"]?)?', sql, re.I):
        if table.lower() in tables and alias:
            found[alias.lower()] = table.lower()
    return found


def formula(record):
    m = ESTIMATE.search(record["estimate"])
    if not m:
        return None
    sqlite_ns, duck_rows, touched = float(m[1]), float(m[2]), float(m[3])
    return {
        "f_sqlite_ns": log(sqlite_ns),
        "f_duck_rows": log(duck_rows),
        "f_touched": log(touched),
        "f_may_end_early": float(m[4] == "true"),
        "f_only_counts": float(m[5] == "true"),
        "f_varies": float(m[6] == "true"),
        "f_whole_table": float(m[7] == "true"),
    }


def features(record, stats):
    tables = stats["tables"]
    sql = record["sql"]
    names = aliases(sql, tables)
    out = {}
    out.update({("formula", k): v for k, v in (formula(record) or {}).items()})

    plan = record["plan"]
    parents = {r[0]: r[1] for r in plan if isinstance(r, list)}

    def depth(node):
        d = 1
        while parents.get(node, 0) in parents:
            node, d = parents[node], d + 1
        return d

    p = dict.fromkeys(
        [
            "scan",
            "search",
            "covering",
            "automatic",
            "temp_group",
            "temp_order",
            "temp_distinct",
            "compound",
            "correlated",
            "subquery",
            "materialize",
            "merge",
        ],
        0.0,
    )
    scanned = covered = searched = equality = 0.0
    stat1 = {idx: stat for _, idx, stat in stats["sqlite_stat1"] if idx}
    for _, _, detail in (r for r in plan if isinstance(r, list)):
        words = detail.split()
        rows = 0.0
        if words[0] in ("SCAN", "SEARCH") and len(words) > 1:
            table = names.get(words[1].lower())
            rows = float(tables[table]["rows"]) if table else 0.0
        if words[0] == "SCAN":
            p["scan"] += 1
            if "COVERING" in detail:
                covered += rows
            else:
                scanned += rows
        elif words[0] == "SEARCH":
            p["search"] += 1
            searched += rows
            index = re.search(r"INDEX (\S+)", detail)
            if index and index[1] in stat1 and "=?" in detail:
                per_key = stat1[index[1]].split()
                k = detail.count("=?")
                equality += float(per_key[min(k, len(per_key) - 1)])
        p["covering"] += "COVERING" in detail
        p["automatic"] += "AUTOMATIC" in detail
        p["temp_group"] += "TEMP B-TREE FOR GROUP" in detail
        p["temp_order"] += "ORDER BY" in detail and "TEMP B-TREE" in detail
        p["temp_distinct"] += "DISTINCT" in detail
        p["compound"] += detail.startswith("COMPOUND")
        p["correlated"] += "CORRELATED" in detail
        p["subquery"] += "SUBQUERY" in detail
        p["materialize"] += detail.startswith(("MATERIALIZE", "CO-ROUTINE"))
        p["merge"] += detail.startswith("MERGE")
    used = sorted({t for a, t in names.items() if re.search(rf"\b{re.escape(a)}\b", sql, re.I)})
    p.update(
        depth=max((depth(n) for n in parents), default=0),
        rows=len(parents),
        scanned_rows=log(scanned),
        covered_rows=log(covered),
        searched_table_rows=log(searched),
        equality_rows=log(equality),
        tables=len(used),
        read_rows=log(sum(tables[t]["rows"] for t in used)),
        largest_table=log(max((tables[t]["rows"] for t in used), default=0)),
    )
    out.update({("plan", "p_" + k): float(v) for k, v in p.items()})

    upper = re.sub(r"'(?:[^']|'')*'", "''", sql.upper())

    def count(pattern):
        return float(len(re.findall(pattern, upper)))

    limit = re.search(r"\bLIMIT\s+(\d+)", upper)
    text = {
        "join": count(r"\bJOIN\b"),
        "predicates": count(r"\bWHERE\b|\bAND\b|\bOR\b|\bHAVING\b"),
        "equals": count(r"(?<![<>!])="),
        "ranges": count(r"[<>]|\bBETWEEN\b"),
        "in": count(r"\bIN\s*\("),
        "like": count(r"\bLIKE\b"),
        "date_functions": count(r"\b(STRFTIME|DATE|DATETIME|JULIANDAY|UNIXEPOCH)\s*\("),
        "string_functions": count(r"\b(SUBSTR|LENGTH|LOWER|UPPER|REPLACE|INSTR)\s*\("),
        "case": count(r"\bCASE\b"),
        "aggregates": count(r"\b(COUNT|SUM|AVG|MIN|MAX|TOTAL|GROUP_CONCAT)\s*\("),
        "count_distinct": count(r"\bCOUNT\s*\(\s*DISTINCT\b"),
        "distinct": count(r"\bSELECT\s+DISTINCT\b"),
        "group": count(r"\bGROUP BY\b"),
        "order": count(r"\bORDER BY\b"),
        "has_limit": float(bool(limit)),
        "limit": log(float(limit[1])) if limit else 0.0,
        "window": count(r"\bOVER\s*\("),
        "set_operations": count(r"\b(UNION|INTERSECT|EXCEPT)\b"),
        "exists": count(r"\bEXISTS\b"),
        "selects": count(r"\bSELECT\b"),
        "star": count(r"SELECT\s+\*"),
        "length": log(len(sql)),
        "cypher": float(record["cypher"]),
    }
    out.update({("text", "t_" + k): v for k, v in text.items()})

    widths, distinct, types = 0.0, [], dict.fromkeys(["TEXT", "REAL", "INTEGER", "BLOB"], 0.0)
    scanned_bytes = 0.0
    for t in used:
        row = 0.0
        for column, c in tables[t]["columns"].items():
            if re.search(rf"\b{re.escape(column)}\b", sql, re.I) or "SELECT *" in upper:
                row += c["avg_bytes"]
                distinct.append(c["distinct_in_sample"] / max(c["sampled"], 1))
                kind = c["type"].upper().split("(")[0]
                types[kind if kind in types else "TEXT"] += 1
        widths += row
        scanned_bytes += row * tables[t]["rows"]
    schema = {
        "row_bytes": log(widths),
        "read_bytes": log(scanned_bytes),
        "least_distinct_share": min(distinct, default=0.0),
        "most_distinct_share": max(distinct, default=0.0),
        **{"columns_" + k.lower(): v for k, v in types.items()},
    }
    out.update({("schema", "s_" + k): v for k, v in schema.items()})
    out.update(
        {
            ("machine", "m_calib_sqlite"): log(record["calib_sqlite_ns"]),
            ("machine", "m_calib_duckdb"): log(record["calib_duckdb_ns"]),
            ("machine", "m_threads"): float(record["threads"]),
            ("result", "r_rows"): log(record["result_rows"]),
            ("result", "r_columns"): float(record["result_cols"]),
            ("result", "r_bytes"): log(record["result_bytes"]),
        }
    )
    work = record.get("work") or {}
    out.update(
        {("result", "r_" + k): log(work.get(k, 0)) for k in ("vm_steps", "fullscan_steps", "sorts", "autoindex")}
    )
    return out
