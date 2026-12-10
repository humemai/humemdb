"""The agent check of #510: a small model gets the docs and a task, nothing else.

It writes a Python script over `conn` (an open in-memory HumemDB connection). The harness runs the
script, and feeds back what a real user would see: the error of a refusal, or the notices of the
Cypher statements. The model may revise up to MAX_ROUNDS times. Afterwards the harness reads the
final schema from SQLite and checks that a lookup by every foreign-key column (the two directions of
a traversal) is an index search. Each API call is logged to ledger.jsonl with its cost.

Run (the key is passed on this one command only):
  ANTHROPIC_API_KEY=... uv run --project crates/humemdb-python --with anthropic python \
      docs/research/experiments/traversal-indexes-510/run.py TRIALS
"""

import contextlib
import io
import json
import re
import sys
import time
from pathlib import Path

import anthropic
import humemdb

MODEL = "claude-haiku-5-5"
# USD per million tokens, Claude Haiku 5.5, prompts up to 100K tokens
PRICE_IN, PRICE_OUT = 0.10, 0.50
MAX_ROUNDS = 4
BUDGET_USD = 3.0
HERE = Path(__file__).resolve().parent
DOCS = HERE.parents[2]

TASK = """Using HumemDB as the documentation above describes it, build a small database of people, cities, and who knows whom: 3 cities, 6 people who each live in one city, and 6 pairs of people where the first knows the second. Then, with Cypher, run three traversals and print their results: the people of one city, who one person knows, and who knows that person.

Reply with exactly one ```python code block and nothing else. In it, `conn` is an open `humemdb.connect(":memory:")` connection and `humemdb` is imported. Print the results."""


class Conn:
    """The connection the script sees: records the notices of every Cypher statement."""

    def __init__(self, conn, seen):
        self._conn, self._seen = conn, seen

    def cypher(self, *args, **kwargs):
        result = self._conn.cypher(*args, **kwargs)
        self._seen.extend(result.notices)
        return result

    def transaction(self, *args, **kwargs):
        return Block(self._conn.transaction(*args, **kwargs), self._seen)

    def __getattr__(self, name):
        return getattr(self._conn, name)


class Block:
    """`with conn.transaction() as tx:` hands the script a recording `tx`."""

    def __init__(self, block, seen):
        self._block, self._seen = block, seen

    def __enter__(self):
        return Conn(self._block.__enter__(), self._seen)

    def __exit__(self, *exc):
        return self._block.__exit__(*exc)


class Module:
    """`humemdb` as the script sees it: a connection that the script opens itself is the one that
    is checked, and records its notices too."""

    def __init__(self, seen):
        self.opened, self._seen = [], seen

    def connect(self, *args, **kwargs):
        conn = humemdb.connect(*args, **kwargs)
        self.opened.append(conn)
        return Conn(conn, self._seen)

    def __getattr__(self, name):
        return getattr(humemdb, name)


def run_script(code):
    conn = humemdb.connect(":memory:")
    notices, out, error = [], io.StringIO(), None
    module = Module(notices)
    module.opened.append(conn)
    real = sys.modules["humemdb"]
    sys.modules["humemdb"] = module  # the script's own `import humemdb` gets the recording one
    try:
        with contextlib.redirect_stdout(out):
            exec(compile(code, "agent.py", "exec"), {"conn": Conn(conn, notices), "humemdb": module})
    except BaseException as e:  # the script is the model's: report anything it raises
        error = f"{type(e).__name__}: {e}"
    finally:
        sys.modules["humemdb"] = real
    return module.opened[-1], out.getvalue(), notices, error


def unindexed(conn):
    """Every foreign-key column whose lookup is a scan: a traversal over it scans."""
    bad, checked = [], []
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite%' AND name != 'humemdb_objects'").fetchall()]
    for t in tables:
        for fk in conn.execute(f'SELECT "from" FROM pragma_foreign_key_list("{t}")').fetchall():
            column = fk[0]
            plan = " | ".join(r[3] for r in conn.execute(f'EXPLAIN QUERY PLAN SELECT * FROM "{t}" WHERE "{column}" = 1').fetchall())
            checked.append((t, column, plan))
            if "SCAN" in plan:
                bad.append((t, column, plan))
    return checked, bad


def main(trials):
    client = anthropic.Anthropic()
    docs = "\n\n".join((DOCS / name).read_text() for name in ("mapping.md", "cypher.md"))
    system = "Documentation of HumemDB:\n\n" + docs
    ledger = (HERE / "ledger.jsonl").open("a")
    spent, report = 0.0, []
    for trial in range(trials):
        messages = [{"role": "user", "content": TASK}]
        followed, final = set(), None
        for rnd in range(1, MAX_ROUNDS + 1):
            if spent >= BUDGET_USD:
                sys.exit("budget reached")
            reply = client.messages.create(model=MODEL, max_tokens=8000, system=system, messages=messages)
            cost = (reply.usage.input_tokens * PRICE_IN + reply.usage.output_tokens * PRICE_OUT) / 1e6
            spent += cost
            ledger.write(json.dumps({"time": time.strftime("%Y-%m-%dT%H:%M:%S"), "trial": trial, "round": rnd, "model": MODEL, "input_tokens": reply.usage.input_tokens, "output_tokens": reply.usage.output_tokens, "cost_usd": round(cost, 6)}) + "\n")
            ledger.flush()
            text = "".join(b.text for b in reply.content if b.type == "text")
            block = re.search(r"```python\n(.*?)```", text, re.S)
            if not block:
                final = {"error": "no code block"}
                break
            conn, out, notices, error = run_script(block.group(1))
            messages += [{"role": "assistant", "content": text}]
            if error and "to create it, run" in error:
                followed.add("refusal with the SQL of the relationship table")
            if notices:
                followed.add("notice: " + ("; ".join(sorted({n.split(':')[0][:60] for n in notices}))))
            final = {"rounds": rnd, "error": error, "notices": notices, "stdout": out, "code": block.group(1), "conn": conn}
            if not error and not notices:
                break
            feedback = f"The script printed:\n{out}\n"
            if error:
                feedback += f"It failed with: {error}\n"
            if notices:
                feedback += "Notices from your Cypher statements:\n" + "\n".join(notices) + "\n"
            messages.append({"role": "user", "content": feedback + "Reply with the corrected script, one ```python block."})
        checked, bad = unindexed(final["conn"]) if "conn" in final else ([], [])
        report.append({"trial": trial, "rounds": final.get("rounds"), "error": final.get("error"), "followed": sorted(followed), "notices_left": final.get("notices"), "fk_lookups": checked, "scans": bad})
        (HERE / f"trial-{trial}.py").write_text(final.get("code", ""))
    (HERE / "results.json").write_text(json.dumps(report, indent=1))
    print(f"spent {spent:.4f} USD")


if __name__ == "__main__":
    main(int(sys.argv[1]))
