"""Write the numbers of README.md (between its marks) and results/exceptions.md from results/.

uv run --no-project python report.py
"""

import json
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
RES = HERE / "results"

# why a text that only the typed rules allow is one, first match wins: (class, test of (reason, sql))
CLASSES = [
    (
        "`min` or `max` in `HAVING` beside an integer `sum` (needs a DuckDB run)",
        lambda why, sql: "sum(j)" in sql and "HAVING" in sql,
    ),
    (
        "`sum` or `avg` over a derived column named like a column elsewhere (**wrong without a typed rewrite**)",
        lambda why, sql: sql.startswith(("SELECT sum(", "SELECT avg(")) and "FROM (SELECT" in sql,
    ),
    ("a name that is both a result name and a column, told apart by scope", lambda why, sql: "is defined by" in why),
    ("`NOT IN (SELECT ...)`", lambda why, sql: "NOT IN (SELECT" in sql),
    ("`min` or `max` in a comparison (subquery or derived column)", lambda why, sql: "MAX(" in sql or "max(" in sql),
    ("`ORDER BY ... LIMIT 1` scalar subquery in a comparison", lambda why, sql: "LIMIT 1 )" in sql),
    ("a computed column of a derived table in a comparison", lambda why, sql: " AS c0" in sql),
    ("`avg` column of a derived table in a comparison", lambda why, sql: "avg_value" in sql),
    ("a type known per table or expression, not by name", lambda why, sql: True),
]


def one_line(sql):
    return " ".join(sql.split()).replace("|", "\\|")


def table(head, rows):
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    return "\n".join(lines + ["| " + " | ".join(map(str, r)) + " |" for r in rows])


def main():
    r = json.loads((RES / "typing.json").read_text())
    x = [json.loads(line) for line in (RES / "exceptions.jsonl").read_text().splitlines()]
    today_only = [o for o in x if o["side"] == "today only"]
    typed_only = [o for o in x if o["side"] == "typed only"]

    groups = defaultdict(list)
    for o in typed_only:
        groups[next(name for name, test in CLASSES if test(o["why"], " ".join(o["sql"].split())))].append(o)
    order = [name for name, _ in CLASSES if name in groups]

    out = ["# Every text where today's rules and the typed version differ", ""]
    out += ["## Today allows, typed refuses", ""]
    for o in today_only:
        out.append(f"- {o['source']}: `{one_line(o['sql'])}` ({o['why'].replace('`', '')})")
    out += ["", "## Typed allows, today refuses", ""]
    for name in order:
        out += [f"### {name}", ""]
        for o in groups[name]:
            out.append(f"- {o['source']}: `{one_line(o['sql'])}`")
            out.append(f"  - today: {o['why']}")
        out.append("")
    (RES / "exceptions.md").write_text("\n".join(out).rstrip() + "\n")

    us = r["microseconds"]
    n = [
        "### Coverage of the sql-extras statements",
        "",
        table(
            ["", "statements", "every expression typed"],
            [
                ["all", f"{r['statements']:,}", f"{r['all_expressions_typed']:,}"],
                ["analytic", f"{r['analytic']:,}", f"{r['analytic_all_typed']:,}"],
            ],
        ),
        "",
        f"{r['expressions']:,} expressions; the deepest tree is {r['deepest']} levels.",
        "",
        "### What leaves an unknown",
        "",
        table(
            ["cause", "statements", "analytic", "analytic with no other cause"],
            [[k, *v] for k, v in sorted(r["unknown_causes"].items(), key=lambda kv: (-kv[1][1], -kv[1][0], kv[0]))],
        ),
        "",
        "### Cost per statement, release build, microseconds",
        "",
        table(
            ["", "median", "p99", "max"],
            [
                [label, *(f"{us[k][q]:.1f}" for q in ("median", "p99", "max"))]
                for label, k in (
                    ("parse, types, and the rules on the tree", "parse_types_rules"),
                    ("the whole typed verdict, with the token rules", "typed_verdict"),
                    ("today's `meaning_kept`", "todays_rules"),
                )
            ],
        ),
        "",
        "### Verdicts",
        "",
        table(
            ["texts", "SQLite reads", "today allows", "only typed allows", "only today allows"],
            [
                [
                    "sql-extras (with repeats)",
                    f"{r['statements']:,}",
                    r["today_allows"],
                    r["typed_allows"] - r["both_allow"],
                    r["today_allows"] - r["both_allow"],
                ]
            ]
            + [[k, *v] for k, v in r["test_texts"].items()],
        ),
        "",
        "Distinct texts where only the typed rules allow, by class:",
        "",
        table(["class", "texts"], [[name, len(groups[name])] for name in order]),
    ]
    readme = HERE / "README.md"
    text = readme.read_text()
    a, b = "<!-- numbers -->\n", "<!-- /numbers -->"
    head, rest = text.split(a)
    readme.write_text(head + a + "\n".join(n) + "\n" + b + rest.split(b)[1])


if __name__ == "__main__":
    main()
