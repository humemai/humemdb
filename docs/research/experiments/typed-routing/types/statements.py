"""Write the inputs of the report into OUTDIR: what ../harness/inputs.py writes, and typed.jsonl, every
statement of sql-extras that runs on SQLite (with its repeats), with its task and schema.

  uv run --no-project python statements.py OUTDIR
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "harness"))
import inputs  # noqa: E402

# the tasks that look a few rows up (route-coverage/measure.py); the others are analytic
LOOKUP = set("m01 m06 m07 m10 e01 e08 e09 t09 t12 t13 g01 g02 g03 g06 g07 g11".split())


def main(out):
    inputs.main(out)
    schema_of = {t["id"]: t["schema"] for t in inputs.tasks.T}
    with open(inputs.EXTRAS / "results/classified.jsonl") as f, open(Path(out) / "typed.jsonl", "w") as w:
        for line in f:
            o = json.loads(line)
            if o["err_class"] is None:
                row = {"task": o["task"], "analytic": o["task"] not in LOOKUP, "sql": o["sql"]}
                w.write(json.dumps(row | {"db": f"extras-{schema_of[o['task']]}"}) + "\n")


if __name__ == "__main__":
    main(sys.argv[1])
