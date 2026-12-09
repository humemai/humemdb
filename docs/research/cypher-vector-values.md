# Vectors as values in Cypher

Research note for [#487](https://github.com/humemai/humemdb/issues/487) and [#482](https://github.com/humemai/humemdb/issues/482), 2026-12-09. A vector is usually written in Cypher as a list of floats. Is that slow, and should HumemDB have a vector value type in Cypher?

## Answer

- **The list is not slow in Cypher itself, it is slow in Python.** `tolist()` costs 67 µs per 1536-dimension row (0.67 s per 10,000), 70 times `tobytes()`. Handing a list to the binding costs no more than handing `bytes` (the difference is under the noise of the fixed Cypher cost per call). The rest of the gap is in the write path of the list (inferred, see below).
- **A typed value exists in Neo4j.** Neo4j 2025.10 has `VECTOR` (Cypher 25), a `vector(value, dimension, coordinateType)` constructor, coordinate types down to `INTEGER8`, and a `Vector` class with NumPy interop in the 6.0 Python driver. FalkorDB has `vecf32()`. Memgraph, LadybugDB, and ArcadeDB take plain lists or arrays; Apache AGE hands the work to pgvector with a cast.
- **Recommendation:** an engine-level float32 vector value, a buffer parameter that makes it (#487), `vector(v, n, FLOAT32)` in Neo4j's syntax, and `bytes` accepted for a vector property. No column type syntax and no reads as arrays yet. Filed as [#488](https://github.com/humemai/humemdb/issues/488).

## 1. Neo4j

| Fact | Value | Source |
|---|---|---|
| Native type | `VECTOR`, Cypher 25, Neo4j 2025.10 (Enterprise and Aura, `block` format); Community from 2026.11 | [Cypher manual: vector](https://neo4j.com/docs/cypher-manual/current/values-and-types/vector/) |
| Constructor | `vector(vectorValue, dimension, coordinateType)`, for example `vector([1, 2, 3], 3, INTEGER)`; the first argument is a list or a string | [functions](https://neo4j.com/docs/cypher-manual/current/functions/vector/) |
| Coordinate types | `FLOAT` (`FLOAT64`), `FLOAT32`, `INTEGER` (`INT64`), `INTEGER32`, `INTEGER16`, `INTEGER8` | same |
| Dimension | 1 to 4096 | same |
| Elements | no element access or slice; `toFloatList()` or `toIntegerList()` converts back | same |
| Storage | "stored more efficiently than a list"; narrower coordinates need less; before 2026.11 Community stores only `LIST<INTEGER \| FLOAT>` | same |
| Functions | `vector_dimension_count`, `vector_distance` (2025.10), `vector_norm` (2025.20); `vector.similarity.*` take a vector or a list; math runs in float32 | functions page |
| Index | `vector-2.0` provider (5.18) indexes both `VECTOR` and `LIST<INTEGER \| FLOAT>`; `vector-1.0` only lists | [vector indexes](https://neo4j.com/docs/cypher-manual/current/indexes/semantic-indexes/vector-indexes/) |
| Writing | `db.create.setNodeVectorProperty()` writes "in a more space-efficient way than directly using `SET`"; the docs give no size figures | same |
| Python driver | 6.0 and later: `neo4j.vector.Vector(data, dtype)`, dtypes `f32 f64 i8 i16 i32 i64`, built from a list, `bytes`, a NumPy or pyarrow array; `from_numpy` takes a 1-D array; `to_numpy()` returns a big-endian array; passed as an ordinary parameter (`SET p.embedding = $vector`) | [driver API](https://www.neo4j.com/docs/api/python-driver/current/types/vector.html), [blog](https://neo4j.com/blog/developer/introducing-neo4j-native-vector-data-type/) |
| Older drivers | a returned `VECTOR` becomes a placeholder map and a warning | Cypher manual |

Not found in the docs: the on-disk size of a `LIST<FLOAT>`, whether it is float64, and the wire format. Inferred, not read from a spec for this note: a list of floats is 8 bytes per element plus a marker in Bolt's PackStream, so about twice the bytes of a float32 vector, and the driver's `Vector` keeps bytes (big-endian) so no per-element Python object is made. Treat both as likely, unverified.

## 2. Other engines

| Engine | Vector in the query language | Source | Credibility |
|---|---|---|---|
| Memgraph | A property holds a plain numeric list; the vector lives only in the USearch index, the property keeps a reference; index `scalar_kind` defaults to `f32`; search takes `List[float\|int]`; dropping the index moves vectors back at 64-bit by default | [vector search](https://memgraph.com/docs/querying/vector-search) | vendor docs |
| FalkorDB | `vecf32([..])` must wrap the list on write, else it is a plain list and the index skips it silently; examples build the query text with `embedding.tolist()` | [vector index](https://docs.falkordb.com/cypher/indexing/vector-index.html) | vendor docs; the return form is not documented |
| LadybugDB | A fixed-size `ARRAY` column such as `FLOAT[384]`; `FLOAT` or `DOUBLE`; indexed with `CALL CREATE_VECTOR_INDEX`; the query vector is a `LIST[FLOAT]`, examples use `.tolist()` | [vector extension](https://docs.ladybugdb.com/extensions/vector) | vendor docs |
| Apache AGE | No vector type; pgvector is used beside it through a cast, `(m.embedding)::vector`, in AGE's regression test `regress/sql/pgvector.sql`; an `agtype`-to-`vector` cast is not in the docs I read | [AGE test](https://apache.googlesource.com/age/+/HEAD/regress/sql/pgvector.sql) | primary (test file); the cast mechanism is unconfirmed |
| ArcadeDB | `ARRAY_OF_FLOATS` property (another page says `LIST OF FLOAT`), `LSM_VECTOR` index with quantization; the docs say vector functions work in SQL and Cypher; I could not read the Cypher page | [vector search](https://docs.arcadedb.com/arcadedb/concepts/vector-search) | vendor docs, partly read |
| pgvector | `vector(n)` type, `4 * n + 8` bytes, up to 16,000 dimensions (2,000 indexed), text input `'[1,2,3]'`; the Python client takes a list or a NumPy array (`Vector(np.array(..))`) after `register_vector` | [README](https://github.com/pgvector/pgvector), [pgvector-python](https://github.com/pgvector/pgvector-python) | primary, widely used |
| sqlite-vec | JSON text or a compact float32 blob; a NumPy array can be bound directly through the buffer protocol after `astype(np.float32)`; the README says pre-v1 | [Python guide](https://alexgarcia.xyz/sqlite-vec/python.html) | primary; one author, pre-v1 |

Reading: Neo4j is the only one with a typed value in the query language and a typed driver class. The others take a list on write and often tell Python users to call `tolist()`. pgvector and sqlite-vec show the pattern that matches the buffer proposal: the client sends the array as it is.

## 3. Cost of the list form (rough laptop check, not a benchmark)

Setup: 10,000 rows of 1536 `float32` values, one transaction, `humemdb` 0.2.0 from PyPI and the [#484](https://github.com/humemai/humemdb/pull/484) head (`8a364f4`, JSON text replaced by blobs) built with `maturin build --release`, `cargo -j 2`, both through `build-slot.sh` (nice, 4 cores, 6 GB), on a laptop in use. One run each unless a range is shown; no warm-up; noise is not measured. The scripts are at the end of this note.

| Case | Time (s) | µs per row |
|---|---|---|
| Python: `arr[i].tolist()` for 10,000 rows | 0.67 | 67 |
| Python: `arr[i].tobytes()` for 10,000 rows | 0.009 | 1 |
| 0.2.0, SQL insert into a `BLOB` column, `bytes` | 0.23 | 23 |
| 0.2.0, SQL insert, list (stored as 30 KB JSON text, file 307 MB against 82 MB) | 2.34 | 234 |
| 0.2.0, Cypher `CREATE` into a `BLOB` column, `bytes` | 1.64 | 164 |
| 0.2.0, Cypher `CREATE`, list into a `BLOB` or `TEXT` column | refused | |
| 0.2.0, any statement, NumPy array | refused | |
| 0.2.0, `RETURN size($v)` only, list or `bytes` (best of 3) | 2.57 or 2.80 | 257 or 280 |
| #484, no index, SQL insert, `bytes` | 0.19 | 19 |
| #484, no index, Cypher `CREATE`, `bytes` | 1.48 | 148 |
| #484, no index, Cypher `CREATE`, list | refused | |
| #484, vector index, SQL insert, `bytes` (two runs) | 6.50, 6.57 | 650, 657 |
| #484, vector index, Cypher `CREATE`, list (two runs) | 12.83, 14.73 | 1,283, 1,473 |
| #484, vector index, Cypher `CREATE`, `bytes` | refused ("takes a list of numbers") | |

What this says, and what it does not:

- **Observed.** Making the list costs 67 µs a row in Python, and a list parameter costs the same as a `bytes` one when nothing is stored (`RETURN size($v)`), so the conversion from a Python list to the engine value is not the cost. Over SQL into a plain column the list is 10 times slower than bytes in 0.2.0 because it is written as text.
- **Observed.** Each Cypher call costs about 130 µs more than the SQL insert of the same bytes (148 against 19), which is the fixed cost of a call, not of the vector.
- **Observed.** With the index, a Cypher list insert takes 2 to 2.3 times the SQL blob insert. The index trigger (about 630 µs a row) is common to both.
- **Inferred.** The 600 to 800 µs a row above the SQL blob insert is the list's tolist (67), the fixed call cost (about 130), and the remainder in the engine's list-to-blob pack and finite check; I did not profile it.
- **Not measured.** Bolt, since HumemDB is embedded: the Neo4j wire cost does not exist here. Storage after #484 is already the blob, so a typed value changes transport and typing, not the file.
- A NumPy array as a parameter is refused in both builds, and on #484 a `bytes` parameter is refused by a Cypher write to an indexed vector property. A user with an embedding in NumPy has one working path in Cypher, `emb.tolist()`.

## 4. Recommendation

Smallest design, in the order that gives the most per change. It matches Neo4j's syntax where one exists, and no backward compatibility is kept.

| Step | What | Matches | Why |
|---|---|---|---|
| 1 | An engine value `Vector` (float32) that a vector property holds. The Python binding maps a 1-D C-contiguous `f` buffer to it ([#487](https://github.com/humemai/humemdb/issues/487)); `bytes` of `dimensions * 4` bytes is accepted for a vector property in a Cypher write | pgvector-python, sqlite-vec, Neo4j `Vector.from_numpy` | removes `tolist()`, one copy, no NumPy dependency; closes the gap that `bytes` works in SQL and not in Cypher |
| 2 | `vector(value, dimension, FLOAT32)` in Cypher, with `vector_dimension_count`; other coordinate types refused with the fix named | Neo4j 2025.10, Cypher 25 | familiar to users and agents; a place for the dimension check; lets Cypher text carry a vector as a literal |
| 3 | Later: an option to return vectors as NumPy arrays; reads stay lists by default | Neo4j `to_numpy()` | separate decision, no new type needed to read |
| Not now | A `VECTOR<FLOAT32>(n)` column or constraint, `INTEGER8` and other coordinates, `vector_distance` | Neo4j | the index declares the dimensions; storage is already float32; add on demand |

The case against a type: the file already holds a float32 blob, a list works in Cypher on #484, and a type is more engine surface. The case for: the buffer path is needed anyway (#487), Cypher refuses `bytes` today for the property that matters, and `vector()` is what a user of Neo4j 2025.10 or an agent trained on its docs writes. Hence step 1 is the buffer, step 2 is cheap once step 1 exists. Filed as [#488](https://github.com/humemai/humemdb/issues/488).

## Sources and how far to trust them

Neo4j, Memgraph, FalkorDB, LadybugDB, ArcadeDB, pgvector, and sqlite-vec figures are from their own documentation or README; they were read through a page fetcher that summarizes, so exact wording is checked only where quoted. AGE is from its test file. The ArcadeDB and AGE rows are thin. All timings are one laptop, in use, in single runs.

<details><summary>Scripts</summary>

```python
import time, os, tempfile, numpy as np, humemdb
N, D = 10000, 1536
arr = np.random.default_rng(0).standard_normal((N, D)).astype("float32")
def t(f):
    s = time.perf_counter(); f(); return time.perf_counter() - s
def run(name, mk, how, index):
    d = tempfile.mkdtemp(prefix="vecm_"); p = os.path.join(d, "x.db")
    c = humemdb.connect(p)
    c.executescript("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB);")
    if index:
        c.cypher("CREATE VECTOR INDEX e IF NOT EXISTS FOR (d:doc) ON d.embedding OPTIONS {indexConfig: {`vector.dimensions`: 1536, `vector.similarity_function`: 'cosine'}}")
    try:
        ps = [mk(i) for i in range(N)]
        def go():
            with c.transaction():
                if how == "cypher":
                    for i, v in enumerate(ps):
                        c.cypher("CREATE (:doc {id: $id, embedding: $v})", id=i, v=v)
                else:
                    c.executemany("INSERT INTO doc VALUES (?, ?)", [(i, v) for i, v in enumerate(ps)])
        el = t(go)
        row = tuple(list(c.execute("SELECT count(*), min(typeof(embedding)), min(length(embedding)) FROM doc"))[0])
        print(f"{name:26s} idx={int(index)} {el:6.2f} s {el/N*1e6:6.0f} us/row {row} {os.path.getsize(p)/1e6:.0f}MB")
    except Exception as e:
        print(f"{name:26s} idx={int(index)} FAILED {type(e).__name__}: {str(e)[:140]}")
    finally:
        c.close()
for index in (True,):
    run("cypher list (tolist)", lambda i: arr[i].tolist(), "cypher", index)
    run("cypher bytes", lambda i: arr[i].tobytes(), "cypher", index)
    run("sql bytes", lambda i: arr[i].tobytes(), "sql", index)
c = humemdb.connect(":memory:"); c.executescript("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB);")
c.cypher("CREATE VECTOR INDEX e IF NOT EXISTS FOR (d:doc) ON d.embedding OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}")
c.cypher("CREATE (:doc {id:1, embedding:$v})", v=[1.0,2.0,3.0])
print("read back:", c.cypher("MATCH (d:doc) RETURN d.embedding AS e").single()["e"])
c.cypher("CREATE (:doc {id:2, embedding:$v})", v=np.array([1,2,3],dtype="float32").tobytes())
print("read back bytes-written:", [r["e"] for r in c.cypher("MATCH (d:doc) RETURN d.embedding AS e")])
```

```python
import time, numpy as np, humemdb
N, D = 10000, 1536
arr = np.random.default_rng(0).standard_normal((N, D)).astype("float32")
c = humemdb.connect(":memory:")
def t(f):
    s = time.perf_counter(); f(); return time.perf_counter() - s
lists = [a.tolist() for a in arr]; bs = [a.tobytes() for a in arr]
for name, ps, q in [("list", lists, "RETURN size($v) AS n"), ("bytes", bs, "RETURN size($v) AS n")]:
    best = min(t(lambda: [c.cypher(q, v=v).single() for v in ps]) for _ in range(3))
    print(f"cypher param only, {name:6s} {best:6.2f} s {best/N*1e6:7.0f} us/call")
best = min(t(lambda: [c.execute("SELECT length(?)", (v,)).fetchone() for v in bs]) for _ in range(3)); print(f"sql param only, bytes {best:6.2f} s {best/N*1e6:7.0f} us/call")
best = min(t(lambda: [c.execute("SELECT length(?)", (v,)).fetchone() for v in lists]) for _ in range(3)); print(f"sql param only, list  {best:6.2f} s {best/N*1e6:7.0f} us/call")
print(c.cypher("RETURN size($v) AS n", v=bs[0]).single()["n"], c.cypher("RETURN size($v) AS n", v=lists[0]).single()["n"])
```

The 0.2.0 rows of the SQL and Cypher tables used the same loops against a `BLOB` column with no index (`uv run --with humemdb --with numpy`).

</details>
