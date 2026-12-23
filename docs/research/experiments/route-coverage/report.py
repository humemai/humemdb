"""results/tables.md from results/outcomes.jsonl, results/rules.jsonl and ../sql-extras."""

import collections
import json
import re

from measure import LAYOUTS, LOOKUP, RES, statements  # puts ../sql-extras on the path
import classify  # noqa: E402

WINDOW = {"over", "row_number", "rank", "lag"}
CTE_NAMES = {"reach", "hours", "walk", "bfs"}  # `WITH name(column) AS` is read as a function call


def rule(message, sql):
    """One failed check, as the rule that a change to the list would lift; None for a side effect of another."""
    m = message
    has_over = "over" in classify.tokens(sql)
    has_like = "like" in classify.tokens(sql)
    if m.startswith("function `"):
        name = m.split("`")[1]
        if name == "values":
            return "VALUES"
        if name in WINDOW:
            return "window functions"
        if name in CTE_NAMES or name == "cast":
            return "WITH (CTE)" if name != "cast" else "CAST"
        return f"function {name}()"
    if "does not begin with SELECT" in m or m.startswith("`with`"):
        return "WITH (CTE)"
    if m.startswith("`over`"):
        return "window functions"
    if m.startswith("`like`"):
        return "LIKE"
    if m.startswith("`cast`"):
        return "CAST"
    if m.startswith(("`union`", "`intersect`", "`except`")):
        return "UNION / INTERSECT"
    if m.startswith("`case`"):
        return "CASE"
    # `LIKE 'x'` also trips the rule for a text after a word it does not know
    if m.startswith("a text right after") and has_like:
        return "LIKE"
    # the frame `ROWS BETWEEN n PRECEDING` of a window is read as a BETWEEN
    if m.startswith("BETWEEN") and has_over and re.search(r"(?i)\b(rows|range)\s+between\b", sql):
        return "window functions"
    if "with several arguments" in m:
        return "min() / max() of several values"
    if "INTEGER and a REAL" in m or "beside an INTEGER" in m or "IN list of numbers" in m:
        return "REAL compared with INTEGER"
    if "compares a number with something that may be text" in m:
        return "comparison of an operand with unknown type"
    if "is also a numeric column" in m:
        return "alias spelled like a numeric column"
    if m.startswith(("`sum` of", "`avg` of")):
        return f"{m[1:4]}() of an expression"
    if m.startswith("a `/`"):
        return "/ beyond integers"
    if m == "the character `%`":
        return "% operator"
    if m.startswith("a REAL written as text"):
        return "|| with a REAL"
    if m.startswith("a text or another value"):
        return "bare value used as a condition"
    if m.startswith("`values`"):
        return "VALUES"
    return m


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|---" + "|---:" * (len(head) - 1) + "|"]
    return "\n".join(out + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]) + "\n"


def share(n, d):
    return f"{n} ({100 * n / d:.1f}%)" if d else str(n)


DOC = RES.parents[2] / "routing-and-dialect.md"
BEGIN = "<!-- route-coverage: written by experiments/route-coverage/report.py -->"
END = "<!-- route-coverage: end -->"


def write():
    st = {s["key"]: s for s in statements()}
    out = {r["key"]: r for r in map(json.loads, (RES / "outcomes.jsonl").read_text().splitlines())}
    rl = {r["key"]: r for r in map(json.loads, (RES / "rules.jsonl").read_text().splitlines())}
    ran = [k for k in out if "sqlite_error" not in out[k]]
    assert set(ran) == set(rl)
    allow = {lay: {k for k in ran if out[k][lay]["engine"] == "duckdb"} for lay in LAYOUTS}
    fail = {
        lay: {k: frozenset(filter(None, (rule(m, st[k]["sql"]) for m in rl[k][lay]))) for k in ran} for lay in LAYOUTS
    }
    assert all((k in allow[lay]) == (not fail[lay][k]) for lay in LAYOUTS for k in ran)
    allowed, fails = allow["own"], fail["own"]
    heavy = [k for k in ran if st[k]["task"] not in LOOKUP]
    light = [k for k in ran if st[k]["task"] in LOOKUP]

    def task(ks):
        return {st[k]["task"] for k in ks}

    parts = [
        f"Library: `origin/main` at `{out[ran[0]]['commit'][:8]}`. {len(out)} statements, {len(ran)} of them run on SQLite ({len(out) - len(ran)} do not and are left out). `own tables`: the database holds only the task's schema; `12 tables`: all four schemas together. Everything after the first table is for `own tables` unless it says otherwise.\n"
    ]

    # 1 and 2
    rows = []
    for lay, label in [("own", "own tables"), ("all", "12 tables")]:
        for name, ks in [("heavy", heavy), ("lookup", light), ("all", ran)]:
            a = [k for k in ks if k in allow[lay]]
            by_task = collections.defaultdict(list)
            for k in ks:
                by_task[st[k]["task"]].append(k in allow[lay])
            rows.append(
                [
                    f"{label}, {name}",
                    len(ks),
                    share(len(a), len(ks)),
                    share(len(ks) - len(a), len(ks)),
                    len(by_task),
                    sum(all(v) for v in by_task.values()),
                    sum(any(v) and not all(v) for v in by_task.values()),
                    sum(not any(v) for v in by_task.values()),
                ]
            )
    parts.append(
        "### Allowed on the DuckDB copy (forced engine)\n\n"
        + table(
            [
                "database, kind",
                "statements",
                "allowed",
                "refused",
                "tasks",
                "tasks all allowed",
                "tasks partly",
                "tasks never",
            ],
            rows,
        )
    )
    parts.append(f"Distinct statement texts: {len({st[k]['sql'] for k in ran})}.\n")

    # 3 and 4
    rows = []
    for name, ks in [
        ("heavy, allowed", [k for k in heavy if k in allowed]),
        ("lookup, allowed", [k for k in light if k in allowed]),
    ]:
        c = collections.Counter(out[k]["own"]["copy_vs_sqlite"] for k in ks)
        rows.append([name, len(ks), c["same"], c["same value"], c["different"] + c["order"], 0])
    other = [out[k]["all"]["copy_vs_sqlite"] for k in allow["all"]]
    parts.append(
        "### Allowed: the copy's answer against SQLite's\n\n"
        + table(
            ["set", "statements", "identical", "same value, other type or last digits", "different", "raised"], rows
        )
    )
    parts.append(f"With 12 tables, {other.count('same')} of the {len(other)} allowed statements are identical.\n")
    rows = []
    for name, ks in [
        ("heavy, refused", [k for k in heavy if k not in allowed]),
        ("lookup, refused", [k for k in light if k not in allowed]),
    ]:
        c = collections.Counter(out[k]["duck"] for k in ks)
        n = len(ks)
        rows.append(
            [
                name,
                n,
                share(c["same"], n),
                share(c["same value"], n),
                share(c["different"] + c["order"], n),
                share(c["raises"], n),
            ]
        )
    parts.append(
        "### Refused: the same text on a plain DuckDB database\n\n"
        + table(
            [
                "set",
                "statements",
                "identical to SQLite",
                "same value, other type or last digits",
                "different, no error",
                "raises",
            ],
            rows,
        )
    )

    ref = [k for k in heavy if k not in allowed]
    by = collections.defaultdict(collections.Counter)
    for k in ref:
        by[st[k]["task"]][out[k]["duck"]] += 1
    rows = [[t, c["same"] + c["same value"], c["different"] + c["order"], c["raises"]] for t, c in sorted(by.items())]
    parts.append(
        "### Refused heavy statements on plain DuckDB, by task\n\n"
        + table(["task", "SQLite's answer", "different", "raises"], rows)
    )
    errs = collections.Counter(
        re.sub(r"\s+LINE \d.*", "", out[k]["duck_error"])[:90] for k in ran if out[k]["duck"] == "raises"
    )
    parts.append(
        "### What plain DuckDB raised (all refused statements)\n\n"
        + table(["error, first 90 characters", "statements"], [[f"`{e}`", n] for e, n in errs.most_common()])
    )

    # rules
    names = collections.Counter(r for k in ran for r in fails[k])
    rows = []
    first = collections.Counter(rule(out[k]["own"]["reason"], st[k]["sql"]) for k in ran if k not in allowed)
    for r, n in names.most_common():
        alone = [k for k in ran if fails[k] == {r}]
        rows.append(
            [
                r,
                n,
                len(task([k for k in ran if r in fails[k]])),
                first[r],
                len(alone),
                sum(k in set(heavy) for k in alone),
                len(task(alone)),
            ]
        )
    rows.sort(key=lambda x: (-x[4], -x[1]))
    parts.append(
        "### Failed rules, ranked by what lifting that one alone would allow\n\n"
        + table(
            [
                "rule",
                "statements that fail it",
                "tasks",
                "reported as the reason",
                "allowed if only it were lifted",
                "of those heavy",
                "tasks of those",
            ],
            rows,
        )
    )
    per = collections.Counter(len(fails[k]) for k in ran if k not in allowed)
    parts.append(
        "### How many rules a refused statement fails\n\n" + table(["rules", "statements"], sorted(per.items()))
    )

    # cumulative, greedy
    for title, ks in [("all statements", ran), ("heavy statements", heavy)]:
        lifted, rows = set(), []
        done = sum(not fails[k] for k in ks)
        while done < len(ks):
            sets = {frozenset(fails[k] - lifted) for k in ks} - {frozenset()}

            def gain(add):
                return sum(fails[k] <= lifted | add for k in ks) - done

            best = min(sets, key=lambda a: (-gain(a) / len(a), len(a), sorted(a)))
            g = gain(best)
            lifted |= best
            done += g
            rows.append(
                [
                    len(rows) + 1,
                    ", ".join(sorted(best)),
                    len(lifted),
                    g,
                    share(done, len(ks)),
                    len(task([k for k in ks if fails[k] <= lifted])),
                ]
            )
        parts.append(
            f"### Rules lifted one group at a time, {title} (greedy: most statements per rule added)\n\n"
            + table(
                [
                    "step",
                    "rules added",
                    "rules lifted in all",
                    "statements gained",
                    "allowed",
                    "tasks with at least one allowed",
                ],
                rows,
            )
        )

    names12 = collections.Counter(r for k in ran for r in fail["all"][k])
    rows = [
        [r, names[r], n, sum(fails[k] == {r} for k in ran), sum(fail["all"][k] == {r} for k in ran)]
        for r, n in names12.most_common()
        if n != names[r] or sum(fails[k] == {r} for k in ran) != sum(fail["all"][k] == {r} for k in ran)
    ]
    parts.append(
        "### Rules whose counts differ between the two layouts\n\n"
        + table(["rule", "fail it, own tables", "fail it, 12 tables", "alone, own tables", "alone, 12 tables"], rows)
    )

    # constructs
    refused = [k for k in ran if k not in allowed]
    have = collections.defaultdict(set)
    for k in refused:
        t = classify.tokens(st[k]["sql"])
        for i, w in enumerate(t):
            nxt = t[i + 1] if i + 1 < len(t) else ""
            if w in ("with", "case", "like", "union", "intersect", "over", "cast", "exists"):
                have[{"over": "OVER (window)", "cast": "CAST"}.get(w, w.upper())].add(k)
            elif nxt == "(" and re.fullmatch(r"[a-z_]+", w) and w not in classify_words and w not in CTE_NAMES:
                have[f"{w}()"].add(k)
            elif w in ("/", "%", "||"):
                have[f"`{w.replace('|', chr(92) + '|')}`"].add(k)
        if any(
            w in ("strftime", "date", "julianday", "datetime", "unixepoch") and i + 1 < len(t) and t[i + 1] == "("
            for i, w in enumerate(t)
        ):
            have["any date function"].add(k)
    hv = set(heavy)
    rows = [[n, len(v), len(v & hv), len(task(v))] for n, v in sorted(have.items(), key=lambda x: (-len(x[1]), x[0]))]
    parts.append(
        "### Constructs and functions in the refused statements\n\n"
        + table(["construct", "refused statements that use it", "of those heavy", "tasks"], rows)
    )
    (RES / "tables.md").write_text("\n".join(parts))

    rows = []
    for label, lay, ks in [
        ("heavy, own tables", "own", heavy),
        ("lookup, own tables", "own", light),
        ("all, own tables", "own", ran),
        ("all, 12 tables", "all", ran),
    ]:
        n = len(ks)
        no = [k for k in ks if k not in allow[lay]]
        c = collections.Counter(out[k]["duck"] for k in no)
        rows.append(
            [
                label,
                n,
                share(n - len(no), n),
                share(c["same"] + c["same value"], n),
                share(c["different"] + c["order"], n),
                share(c["raises"], n),
            ]
        )
    main = table(
        [
            "statements",
            "run on SQLite",
            "allowed on the copy",
            "refused, plain DuckDB gives SQLite's answer",
            "refused, plain DuckDB differs without an error",
            "refused, plain DuckDB raises",
        ],
        rows,
    )
    same = sum(out[k][lay]["copy_vs_sqlite"] == "same" for lay in LAYOUTS for k in allow[lay])
    total = sum(len(allow[lay]) for lay in LAYOUTS)
    main += (
        f"\nMeasured on `origin/main` at `{out[ran[0]]['commit'][:8]}`: {len(out)} statements for {len(task(ran))} tasks, "
        f"{len({st[k]['sql'] for k in ran})} distinct texts. Of the allowed runs in both layouts, {same} of {total} gave SQLite's rows, identical in type and value.\n"
    )
    doc = DOC.read_text()
    head, rest = doc.split(BEGIN)
    DOC.write_text(head + BEGIN + "\n\n" + main + "\n" + END + rest.split(END)[1])


classify_words = {
    "select",
    "from",
    "where",
    "and",
    "or",
    "not",
    "in",
    "exists",
    "join",
    "on",
    "by",
    "having",
    "as",
    "union",
    "all",
    "except",
    "intersect",
    "case",
    "when",
    "then",
    "else",
    "between",
    "over",
    "with",
    "cast",
    "values",
    "like",
}
