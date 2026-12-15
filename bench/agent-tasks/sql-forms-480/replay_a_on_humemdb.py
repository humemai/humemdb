"""Replays the recorded form A (pgvector) statements of #480 on HumemDB, with no model call (#566).

    uv run --no-project --python 3.12 --with ../../../dist/humemdb-X.whl python replay_a_on_humemdb.py \
        --statements results/2026-12-15/statements.jsonl --out results/2026-12-15/replay-a-humemdb.jsonl

The statements are the ones the models wrote in the counted run (results/2026-12-15, form A only). Each answer
runs in its own copy of the fixture with the cosine vector index, as form B is scored (score.py), and a search is
right by the same check (`score.check_rows`: the exact nearest ids, the distance column, S8's two columns). An
index task is run on a copy without the index: HumemDB's index statement is `CREATE VECTOR INDEX`, so pgvector's
`CREATE INDEX ... USING hnsw` is expected to be refused, and the replay records what it says.
"""

import argparse
import json
import sys

import kit
import score


def replay(row):
    form, docs, tid = row["task_id"].split("-")
    task = kit.TASK[tid]
    out = {
        "task_id": row["task_id"],
        "docs": docs,
        "task": tid,
        "op": task["op"],
        "run": row["run"],
        "model": row["model"],
    }
    reply = kit.parse_reply(row["response"])
    if reply is None:
        return {**out, "verdict": "invalid_reply", "detail": row["response"][:200], "statements": []}
    stmts = [s if isinstance(s, dict) else {"text": str(s)} for s in reply["statements"]]
    out["statements"] = [s.get("text") for s in stmts]
    try:
        if task["op"] == "search":
            params = kit.params_of(task)
            rows = None
            with score.scratch_c() as c:
                for s in stmts:
                    text, values = score.qmark(s["text"], params)
                    cur = c.execute(text, values)
                    rows = cur.fetchall() if cur.description else rows
            if rows is None:
                verdict, detail = "wrong", "no statement returned rows"
            else:
                verdict, detail = score.check_rows(task, [tuple(r) for r in rows])
        else:
            with score.scratch_c(index=False) as c:
                for s in stmts:
                    c.execute(s["text"])
            verdict, detail = "wrong", "the statement ran, but HumemDB's index statement is CREATE VECTOR INDEX"
    except Exception as e:
        verdict, detail = "error", f"{type(e).__name__}: {e}"[:400]
    return {**out, "verdict": verdict, "detail": detail}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--statements", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    import humemdb

    rows = [json.loads(line) for line in open(args.statements, encoding="utf-8") if line.strip()]
    rows = [r for r in rows if r["task_id"].startswith("A-")]
    kit.check_fixture()
    with open(args.out, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(replay(r), ensure_ascii=False) + "\n")
    print(f"replayed {len(rows)} form A answers on humemdb {getattr(humemdb, '__version__', '?')}", file=sys.stderr)


if __name__ == "__main__":
    main()
