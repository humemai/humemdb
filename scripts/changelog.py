"""Write CHANGELOG.md from the merged pull requests of `git log` (first parent of a ref).

    uv run --no-project python scripts/changelog.py --since 2026-12-03T20:37:21+09:00 --until 458090f --version 0.3.0 > CHANGELOG.md

Each pull request is a line of its subject, with its number linked, put in one group by the
first rule that matches its subject (RULES below). Nothing is typed by hand: a subject that
matches no rule lands in "Other", which is the place to look when a rule is missing. The date of
a line is its commit date. The same arguments give the same file.
"""

import argparse
import re
import subprocess
import sys
from collections import OrderedDict

REPO = "https://github.com/humemai/humemdb"

# (group, pattern on the subject), first match wins; the groups print in this order.
GROUPS = [
    "Language (Cypher and SQL)",
    "Safety",
    "Speed",
    "Python and install",
    "Evidence (agent tasks)",
    "Research and benchmark kits",
    "CI and dependencies",
    "Docs and notes",
    "Other",
]
RULES = [
    ("Evidence (agent tasks)", r"^Agent tasks"),
    (
        "Safety",
        r"^(Page checksums|Damage tests|Process tests|Fault test|I/O error|Power-cut|Write-pattern|Nightly|"
        r"Remove the page map|Page map|Crash test|Torn|Random graphs|Named points|Coverage-guided|Fuzz|crash-soak|"
        r"TCK|Default durability|repair_checksums|Litestream)",
    ),
    (
        "Research and benchmark kits",
        r"^(graph-scale|filtered-vector-timing|bench/|Research|Graph-schema study|Edge search timing|Vector values note|"
        r"Mixed edge|Add the harness|Add the cold-rebuild|Kit for|Pre-register|test: recall|Filtered-vector tests)",
    ),
    (
        "CI and dependencies",
        r"^(Bump|CI:|Add the house|Keep CodeRabbit|Add CodeRabbit|Move serde|conformance-neo4j|test_interrupt)",
    ),
    (
        "Speed",
        r"^(Fixed cost|Pool|Node values|Rows no longer|Value::Entity|RETURN n as typed|Release profile|"
        r"Cypher call:|Cypher path:|Python binding:|Python: (a node|SQL rows|counters)|bench:|Python binding note)",
    ),
    (
        "Python and install",
        r"^(Release|wheels:|Ctrl-C|Python:|A free-threaded|install-from-index|Python Cypher results)",
    ),
    (
        "Language (Cypher and SQL)",
        r"^(Cypher|Parser|SEARCH|A list or a datetime|Notice for|Rows|SQL:|Declare the graph|Make the traversal|"
        r"Traversal indexes|Resolve each|A key constraint|Mapping|Filtered vector search|Vector indexes|"
        r"Relationship|repair2|Store vectors|Refuse legacy|Check a legacy|Send a list|Write the JSON|Keep the held|"
        r"Test the stored type|type_of)",
    ),
    ("Docs and notes", r"^(Docs|docs|README)"),
]


def group(subject):
    for name, pattern in RULES:
        if re.search(pattern, subject):
            return name
    return "Other"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--since", required=True, help="a date, as git log --since reads it")
    p.add_argument("--until", default="HEAD", help="a ref: the last commit of the release")
    p.add_argument("--version", required=True)
    a = p.parse_args()
    log = subprocess.run(
        ["git", "log", "--first-parent", a.until, f"--since={a.since}", "--format=%h%x09%ad%x09%s", "--date=short"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    out = OrderedDict((g, []) for g in GROUPS)
    count = 0
    for line in log.splitlines():
        sha, date, subject = line.split("\t", 2)
        number = re.search(r"\(#(\d+)\)\s*$", subject)
        text = subject[: number.start()].rstrip() if number else subject
        link = f" ([#{number.group(1)}]({REPO}/pull/{number.group(1)}))" if number else f" (`{sha}`)"
        out[group(subject)].append(f"- {text}{link}, {date}")
        count += 1
    print(f"# Changes in {a.version}\n")
    print(
        f"The {count} pull requests merged from {a.since} to `{a.until}`, from `git log --first-parent`, "
        "grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in "
        f"[the milestones]({REPO}/milestones) and [the state of the research](docs/README.md).\n"
    )
    for name, lines in out.items():
        if lines:
            print(f"## {name}\n")
            print("\n".join(lines))
            print()
    sys.stdout.flush()


if __name__ == "__main__":
    main()
