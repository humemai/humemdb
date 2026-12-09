"""Rough laptop check for docs/research/cypher-vector-values.md: 10,000 inserts of a 1536-dimension float32 vector.

Run one build at a time. From a fresh checkout, with uv installed:

  # PyPI 0.2.0
  uv run --no-project --with humemdb==0.2.0 --with numpy python -I measure.py
  # a branch: build its wheel, then pass the wheel (the build needs Rust and a C compiler, see docs/install.md)
  (cd crates/humemdb-python && uv run --with maturin==1.16.0 maturin build --release -o /path/to/wheels)
  uv run --no-project --with /path/to/wheels/humemdb-*.whl --with numpy python -I measure.py

Each case writes a database of up to 307 MB and removes it afterwards. They go to the system temp folder, which is RAM
on some systems: set VECM_DIR to a folder on disk first. The notes were made on a laptop through a local wrapper
that runs the command niced on 4 cores with a 6 GB cap; it is not needed to reproduce the figures.

Timed span of every insert row: the loop (or the one executemany call) inside one `with conn.transaction()`
block, including its commit. The parameters (`tolist()`, `tobytes()`) are made before the clock starts. The two
`make` rows time only that conversion. Every Cypher call and every `per row` SQL call is one call per row;
`executemany` is one call for all rows. The file, the table and the index are made before the clock starts.
"""
import os, shutil, tempfile, time
import numpy as np, humemdb

N, D = 10000, 1536
arr = np.random.default_rng(0).standard_normal((N, D)).astype("float32")
CYPHER = "CREATE (:doc {id: $id, embedding: $v})"
INDEX = ("CREATE VECTOR INDEX e IF NOT EXISTS FOR (d:doc) ON d.embedding OPTIONS "
         "{indexConfig: {`vector.dimensions`: 1536, `vector.similarity_function`: 'cosine'}}")


def clock(f):
    s = time.perf_counter(); f(); return time.perf_counter() - s


def row(name, el, extra=""):
    print(f"| {name} | {el:.2f} | {el / N * 1e6:.0f} | {extra} |", flush=True)


def case(name, mk, how, index):
    d = tempfile.mkdtemp(prefix="vecm_", dir=os.environ.get("VECM_DIR"))
    p = os.path.join(d, "x.db")
    c = humemdb.connect(p)
    try:
        c.executescript("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB);")
        if index:
            c.cypher(INDEX)
        ps = [mk(i) for i in range(N)]

        def go():
            with c.transaction():
                if how == "cypher":
                    for i, v in enumerate(ps):
                        c.cypher(CYPHER, id=i, v=v)
                elif how == "sql per row":
                    for i, v in enumerate(ps):
                        c.execute("INSERT INTO doc VALUES (?, ?)", (i, v))
                else:
                    c.executemany("INSERT INTO doc VALUES (?, ?)", [(i, v) for i, v in enumerate(ps)])

        el = clock(go)
        n, ty, ln = list(c.execute("SELECT count(*), min(typeof(embedding)), min(length(embedding)) FROM doc"))[0]
        row(f"{how}, {name}, index={int(index)}", el, f"{n} rows, {ty}, {ln} bytes, file {os.path.getsize(p) / 1e6:.0f} MB")
    except Exception as e:
        print(f"| {how}, {name}, index={int(index)} | refused or failed | | {type(e).__name__}: {str(e)[:100]} |", flush=True)
    finally:
        c.close()
        shutil.rmtree(d)


print("humemdb", getattr(humemdb, "__version__", "?"), "numpy", np.__version__)
print("| case | s | us per row | note |\n|---|---|---|---|")
row("make: tolist() x 10,000", clock(lambda: [a.tolist() for a in arr]))
row("make: tobytes() x 10,000", clock(lambda: [a.tobytes() for a in arr]))
for index in (False, True):
    for how in ("sql per row", "sql executemany", "cypher"):
        case("bytes", lambda i: arr[i].tobytes(), how, index)
        case("list", lambda i: arr[i].tolist(), how, index)
        case("ndarray", lambda i: arr[i], how, index)
