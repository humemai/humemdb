"""Cost of handing a vector to the binding, without writing it: `RETURN 1` with `$v` bound and unused, against the
same call with no parameter, best of 3 calls of 10,000 each. The binding converts every keyword argument to an
engine value before the call (`borrowed_parameters` in crates/humemdb-python/src/lib.rs), so the difference to the
baseline is that conversion (list: one Python float to one value each; bytes: one copy) plus the drop of the value.
It still includes the call and the fetch, which the baseline pays too, and the engine still receives `$v` and
handles it as a parameter even though the statement never reads it, so the difference is the binding's conversion
plus the engine's handling of an unused parameter, a difference of totals, not a timer on the conversion alone.
The conversion alone (`value` in crates/humemdb-python/src/lib.rs) is not exposed to Python and is not timed here.

Run from the repository root with uv (for a branch, build its wheel as in measure.py and pass it to --with):
  uv run --no-project --with humemdb==0.2.0 --with numpy python -I docs/research/experiments/vector-values/param_only.py
"""
import time, numpy as np, humemdb

N, D = 10000, 1536
arr = np.random.default_rng(0).standard_normal((N, D)).astype("float32")
c = humemdb.connect(":memory:")
lists = [a.tolist() for a in arr]
bs = [a.tobytes() for a in arr]


def best(f):
    out = []
    for _ in range(3):
        s = time.perf_counter(); f(); out.append(time.perf_counter() - s)
    return min(out)


print("| call | s | us per call |\n|---|---|---|")
base = best(lambda: [c.cypher("RETURN 1 AS n").single() for _ in range(N)])
print(f"| cypher RETURN 1, no parameter | {base:.2f} | {base / N * 1e6:.0f} |")
for name, ps in (("list", lists), ("bytes", bs)):
    t = best(lambda: [c.cypher("RETURN 1 AS n", v=v).single() for v in ps])
    print(f"| cypher RETURN 1, $v unused, {name} | {t:.2f} | {t / N * 1e6:.0f} |")
base = best(lambda: [c.execute("SELECT 1").fetchone() for _ in range(N)])
print(f"| sql SELECT 1, no parameter | {base:.2f} | {base / N * 1e6:.0f} |")
for name, ps in (("list", lists), ("bytes", bs)):
    t = best(lambda: [c.execute("SELECT 1 WHERE ? IS NOT NULL", (v,)).fetchone() for v in ps])
    print(f"| sql SELECT 1 WHERE ? IS NOT NULL, {name} | {t:.2f} | {t / N * 1e6:.0f} |")
