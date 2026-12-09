"""Parameter cost without a write: `RETURN size($v)` and `SELECT length(?)` for a list and for bytes, best of 3.
Run as measure.py does (build-slot.sh, uv run --no-project --with <humemdb build> --with numpy python -I param_only.py)."""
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
for name, ps in (("list", lists), ("bytes", bs)):
    t = best(lambda: [c.cypher("RETURN size($v) AS n", v=v).single() for v in ps])
    print(f"| cypher RETURN size($v), {name} | {t:.2f} | {t / N * 1e6:.0f} |")
for name, ps in (("list", lists), ("bytes", bs)):
    t = best(lambda: [c.execute("SELECT length(?)", (v,)).fetchone() for v in ps])
    print(f"| sql SELECT length(?), {name} | {t:.2f} | {t / N * 1e6:.0f} |")
