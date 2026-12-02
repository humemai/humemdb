"""The reference table of README.md: how many reference statements HumemDB runs and gets right.

    uv run --no-project python bench/agent-tasks/reference_table.py LABEL=RESULTS.jsonl [LABEL=...] [--readme]

Each RESULTS file is what run_humemdb.py wrote for the reference statements of one language
(validate.py --reference-statements). A task is counted once, and all runs of it must agree.
"gives a result" is status `ok`; "right" is also the expected rows or end state (score.same_result).
The refusals are grouped by the feature tag in the refusal text; a tag without a name below shows as itself. With --readme the table replaces the text between the two marker lines of
README.md. The numbers are printed by this script and never typed.
"""

import collections
import re
import sys

import common
import score

BEGIN = "<!-- reference-table:begin -->"
END = "<!-- reference-table:end -->"

# the feature tag that a refusal names, "not supported yet (read.temporal): ..."; a new tag shows as itself
CAUSES = {
    "read.temporal": "temporal functions that are not built, here `duration.inDays()` (the string literals `date('...')`, `datetime('...')`, `localdatetime('...')` are built since [#291](https://github.com/humemai/humemdb/issues/291))",
    "read.functions.vector_similarity": "`vector.similarity.cosine()`",
}


def cause(row):
    found = re.search(r"not supported yet \(([^)]+)\)", row.get("error") or "")
    tag = found[1] if found else (row.get("error") or "no error text")[:60]
    return CAUSES.get(tag, f"`{tag}`")


def tally(path, language):
    tasks, answers, expected = score.expected_results()
    by_task = collections.defaultdict(list)
    for (tid, _run), row in sorted(score.index(path, "results").items()):
        by_task[tid].append(row)
    assert by_task.keys() == tasks.keys(), "the file does not hold all 100 tasks"
    ok = right = 0
    causes = collections.Counter()
    for tid, rows in by_task.items():
        outcomes = {(r["status"], r["status"] == "ok" and score.same_result(tasks[tid], answers[tid], r, expected[tid]))
                    for r in rows}
        assert len(outcomes) == 1, f"{tid}: the runs of one task differ"
        status, is_right = outcomes.pop()
        ok += status == "ok"
        right += is_right
        if status != "ok":
            causes[cause(rows[0])] += 1
    return ok, right, causes, rows[0].get("humemdb_version")


def table(pairs):
    lines = ["| statements | give a result | right | what the others stop on |", "|---|---:|---:|---|"]
    for label, path in pairs:
        language = "sql" if label.lower().startswith("sql") else "cypher"
        ok, right, causes, _ = tally(path, language)
        stops = "; ".join(f"{name} {n}" for name, n in causes.most_common()) or "nothing"
        lines.append(f"| {label} | {ok} of 100 | {right} of 100 | {stops} |")
    return "\n".join(lines)


def main(argv):
    readme = "--readme" in argv
    pairs = [tuple(a.split("=", 1)) for a in argv if a != "--readme"]
    text = table(pairs)
    if not readme:
        print(text)
        return
    path = common.HERE / "README.md"
    content = path.read_text(encoding="utf-8")
    assert content.count(BEGIN) == 1 and content.count(END) == 1, "the README needs one pair of markers"
    head, rest = content.split(BEGIN)
    _, tail = rest.split(END)
    path.write_text(f"{head}{BEGIN}\n{text}\n{END}{tail}", encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1:])
