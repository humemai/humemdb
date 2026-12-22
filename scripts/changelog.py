"""Write CHANGELOG.md from the merged pull requests of `git log` (first parent of a ref).

    uv run --no-project python scripts/changelog.py --since 2026-12-19T09:33:35+02:00 --until HEAD --version 0.5.0 > CHANGELOG.md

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
    "DuckDB copy and routing (behind the analytics feature, not in the wheel)",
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
    (
        "DuckDB copy and routing (behind the analytics feature, not in the wheel)",
        r"^(DuckDB copy|Routing|routing:|Database::query|Take the rebuild lock|analytics:|Cypher reads that could be heavy|Analytical copy|Automatic engine choice|Engine choice|Keep the choice of engine|Give up the DuckDB copy|Do not refresh the DuckDB copy|Keep the compiled programs across the analytical copy|Stop the background copy|rebuild:|Document and measure what a write costs while the DuckDB|DuckDB reads|The engine-choice tests|A text with no semicolon is not counted in a new DuckDB|Exact sum|fix\(routing\)|Route sum)",
    ),
    ("Evidence (agent tasks)", r"^Agent tasks"),
    (
        "Safety",
        r"^(Page checksums|Damage tests|Process tests|Fault test|I/O error|Power-cut|Write-pattern|Nightly|"
        r"Remove the page map|Page map|Crash test|Torn|Random graphs|Named points|Coverage-guided|Fuzz|crash-soak|"
        r"TCK|Default durability|A connection keeps|repair_checksums|Litestream)",
    ),
    (
        "Research and benchmark kits",
        r"^(graph-scale|filtered-vector-timing|bench/|bench\(|Study:|SQL forms kit|Fence test|Research|Graph-schema study|Edge search timing|Vector values note|"
        r"Mixed edge|Add the harness|Add the cold-rebuild|Kit for|Pre-register|test: recall|Filtered-vector tests|"
        r"diff-soak|route-cost|route-scenario|Differential soak|Bench:|Study kit|SQL extras: agents|test\(differential\)|Overhead kit|differential-soak)",
    ),
    (
        "CI and dependencies",
        r"^(Bump|CI:|ci:|Vendor|CodeRabbit:|Add the house|Keep CodeRabbit|Add CodeRabbit|Move serde|conformance-neo4j|test_interrupt|Workflows:|Tests:|Build\(deps\)|Fix flaky|deploy-docs:|conformance:)",
    ),
    (
        "Speed",
        r"^(Vector search: AVX2|executemany|Fixed cost|Pool|Node values|Rows no longer|Value::Entity|RETURN n as typed|Release profile|"
        r"Cypher call:|Cypher path:|Python binding:|Python: (a node|SQL rows|counters)|bench:|Python binding note|Delete a node by its key|Batch MERGE)",
    ),
    (
        "Python and install",
        r"^(Release|wheels:|Ctrl-C|Python:|python:|python -m|A free-threaded|Python package|Packaging:|Import|install-from-index|Python Cypher results)",
    ),
    (
        "Language (Cypher and SQL)",
        r"^(Cypher|Parser|SEARCH|SQL vector|vector_distance|pgvector|vec1:|CREATE FULLTEXT|CREATE batch|Schema tokenizer|Vector follow-ups|Digit-first|decypher|EXPLAIN of|A list or a datetime|Notice for|Rows|SQL:|Declare the graph|Make the traversal|"
        r"Traversal indexes|Resolve each|A key constraint|Mapping|Filtered vector search|Vector indexes|"
        r"A read returns|Relationship|repair2|Store vectors|Refuse legacy|Check a legacy|Send a list|Write the JSON|Keep the held|"
        r"Test the stored type|type_of|A search index belongs|Open graph)",
    ),
    ("Docs and notes", r"^(Docs|docs|README|STRICT migration|Remove the literature reviews)"),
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
