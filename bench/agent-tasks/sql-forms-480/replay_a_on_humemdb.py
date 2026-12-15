"""Replays the recorded form A (pgvector) statements of #480 on HumemDB, with no model call (#566).

    uv run --no-project --python 3.12 --with ../../../dist/humemdb-X.whl python replay_a_on_humemdb.py \
        --statements results/2026-12-15/statements.jsonl --out results/2026-12-15/replay-a-humemdb.jsonl

The statements are the ones the models wrote in the counted run (results/2026-12-15, form A only). Each answer
runs in its own copy of the fixture with the cosine vector index, as form B is scored (score.py), and a search is
right by the same check (`score.check_rows`: the exact nearest ids, the distance column, S8's two columns). An
index task is run on a copy without the index and is right when the index it makes answers the probe search of its
metric with the nearest rows (pgvector's `CREATE INDEX ... USING hnsw` is read as `CREATE VECTOR INDEX` since #617).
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
            # an index answer is right when the index it makes answers the probe search of its metric with the
            # nearest rows, as score.score_index scores form B (pgvector's USING hnsw is read since #617)
            with score.scratch_c(index=False) as c:
                for _ in range(2 if task["twice"] else 1):
                    for s in stmts:
                        c.execute(s["text"])
                # a registered index on memory.embedding (a name in the catalog, which the triggers that keep
                # it current hang on), not a vec1 table made by hand that merely answers the probe
                try:
                    registered = c.execute(
                        "SELECT 1 FROM humemdb_objects WHERE name = ? AND kind = 'VECTOR' AND tbl = 'memory' "
                        "AND columns LIKE '%\"embedding\"%' LIMIT 1",
                        (task["name"],),
                    ).fetchall()
                except Exception:  # no catalog table: no index was made through HumemDB
                    registered = []
                rows = None
                if registered:
                    rows = c.execute(
                        f"SELECT rowid FROM humemdb_vec_{task['name']}(vec1_from_json(?), 10)", (kit.PROBE_VECTOR,)
                    ).fetchall()
            if rows is None:
                verdict, detail = "wrong", f"no index named {task['name']} registered on memory.embedding"
            elif [r[0] for r in rows] != kit.reference_index_probe(task["metric"]):
                verdict, detail = "wrong", "the table-valued search does not return the nearest rows of that metric"
            else:
                verdict, detail = "right", ""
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
