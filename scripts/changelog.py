"""Write CHANGELOG.md from the merged pull requests of `git log` (first parent of a ref).

    python3 scripts/changelog.py --since 2026-12-02 --until origin/main --version 0.2.0.dev0 > CHANGELOG.md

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
    "Docs and notes",
    "Other",
]
RULES = [
    ("Evidence (agent tasks)", r"^Agent tasks"),
    ("Safety", r"^(Page checksums|Damage tests|Process tests|Fault test|I/O error|Power-cut|Write-pattern|Nightly)"),
    (
        "Speed",
        r"^(Fixed cost|Pool|Node values|Rows no longer|Value::Entity|RETURN n as typed|Release profile|"
        r"Cypher call:|Cypher path:|Python binding:|Python: (a node|SQL rows|counters)|bench:|Python binding note)",
    ),
    ("Python and install", r"^(Release|wheels:|Ctrl-C|Python:)"),
    ("Language (Cypher and SQL)", r"^(Cypher|Parser|SEARCH|A list or a datetime|Notice for|Rows)"),
    ("Docs and notes", r"^(Docs|docs)"),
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
