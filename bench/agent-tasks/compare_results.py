"""Which cases of the task set changed between two runs of run_humemdb.py on the same statements.

    uv run --no-project python bench/agent-tasks/compare_results.py BEFORE.jsonl AFTER.jsonl

A case is a task and a run. It is right when the runner got `ok` and the rows or end state are
the expected ones (score.same_result). The numbers print as JSON, so none is typed by hand.
"""

import collections
import json
import sys

import common
import score


def main(before_path, after_path):
    _, _, tasks, answers = common.load_set()
    _, _, expected = score.expected_results()

    def load(path):
        results = score.index(path, "results")
        return {
            case: (
                got["status"] == "ok" and score.same_result(tasks[case[0]], answers[case[0]], got, expected[case[0]]),
                got,
            )
            for case, got in results.items()
        }

    before, after = load(before_path), load(after_path)
    assert before.keys() == after.keys(), "the two files hold different cases"
    changed = collections.Counter()
    for case in before:
        if before[case][0] != after[case][0]:
            kind = answers[case[0]]["search"]
            changed[
                f"{tasks[case[0]]['op']}, search {kind}: {'wrong or refused to right' if after[case][0] else 'right to wrong or refused'}"
            ] += 1
    print(
        json.dumps(
            {
                "cases": len(before),
                "right_before": sum(v[0] for v in before.values()),
                "right_after": sum(v[0] for v in after.values()),
                "tasks_changed_to_right": len({c[0] for c in before if not before[c][0] and after[c][0]}),
                "cases_with_set_up_gaps_before": sum(bool(v[1].get("setup_gaps")) for v in before.values()),
                "cases_with_set_up_gaps_after": sum(bool(v[1].get("setup_gaps")) for v in after.values()),
                "changed": dict(sorted(changed.items())),
            },
            indent=1,
        )
    )


if __name__ == "__main__":
    main(*sys.argv[1:3])
