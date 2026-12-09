"""Rough laptop check for docs/research/cypher-vector-values.md: 10,000 inserts of a 1536-dimension float32 vector.

Run one build at a time, through the build slot (nice, 4 cores, 6 GB):

  # PyPI 0.2.0
  build-slot.sh uv run --no-project --with humemdb==0.2.0 --with numpy python -I measure.py
  # a wheel of the PR 484 head (maturin build --release in crates/humemdb-python)
  build-slot.sh uv run --no-project --with /path/to/humemdb-0.2.0-cp311-abi3-*.whl --with numpy python -I measure.py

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
    d = tempfile.mkdtemp(prefix="vecm_", dir=os.path.expanduser("~/build-scratch"))  # disk, not the RAM /tmp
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
