# Vectors as values in Cypher

Research note for [#487](https://github.com/humemai/humemdb/issues/487) and [#482](https://github.com/humemai/humemdb/issues/482), 2026-12-09. A vector is usually written in Cypher as a list of floats. Is that slow, and should HumemDB have a vector value type in Cypher?

## Answer

- **The list is slow in Python, not in the engine's types.** `tolist()` costs about 55 µs per 1536-dimension row (0.55 s per 10,000, the clock stopped before the lists are freed), against about 1 µs for `tobytes()`. Handing the list to the call costs about 66 µs more than handing the same vector as `bytes` (2 µs), measured on 0.2.0 with the parameter bound and unused; that is the binding's conversion plus the engine's handling of an unused parameter, not the conversion alone. With a vector index, a Cypher list insert takes 2.3 to 2.7 times the SQL blob insert; the rest of that gap is not isolated (inferred, see below).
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

Setup: 10,000 rows of 1536 `float32` values, `humemdb` 0.2.0 from PyPI (`==0.2.0`) and a `maturin build --release` wheel (`cargo -j 2`) of the [#484](https://github.com/humemai/humemdb/pull/484) head `7be7a51` (vectors as blobs, finite check removed; it still reports version 0.2.0), both through a local wrapper that runs them niced on 4 cores with a 6 GB cap, on a laptop in use. Single runs, no warm-up (the two `make` rows are one run of `measure.py make`, shown in both columns because they do not use the engine), noise not measured: the same case moved by up to 20% between two runs (the SQL blob insert with an index took 3.3 to 4.1 s), so read ratios, not microseconds.

**Timed span.** Each insert row is the loop (or the one `executemany`) inside one `with conn.transaction()` block, commit included. The file, table and index are made before the clock, and so are the parameters: `tolist()` and `tobytes()` run before it and are timed only in their own two `make` rows. "Per row" means one `execute` or `cypher` call per row, so the SQL and Cypher arms are compared on the same footing; `executemany` is one call for all rows and is shown beside them. The scripts (plain `uv run` commands in their headers; the laptop wrapper is only a local nice and memory cap) are [`measure.py`](experiments/vector-values/measure.py) and [`param_only.py`](experiments/vector-values/param_only.py), with the commands in their headers; they print these rows.

| Case | 0.2.0 (s) | 0.2.0 (µs per row) | #484 `7be7a51` (s) | #484 (µs per row) |
|---|---|---|---|---|
| make: `tolist()` | 0.55 | 55 | 0.55 | 55 |
| make: `tobytes()` | 0.01 | 1 | 0.01 | 1 |
| SQL per row, `bytes`, no index | 0.30 | 30 | 0.27 | 27 |
| SQL `executemany`, `bytes`, no index | 0.24 | 24 | 0.34 | 34 |
| SQL per row, list, no index (stored as 30 KB JSON text, file 307 MB against 82 MB) | 2.32 | 232 | 2.57 | 257 |
| Cypher per row, `bytes`, no index | 1.69 | 169 | 1.63 | 163 |
| Cypher per row, list, no index | refused | | refused | |
| SQL per row, `bytes`, vector index | refused (index needs JSON text) | | 4.10 | 410 |
| SQL `executemany`, `bytes`, vector index | refused | | 3.45 | 345 |
| Cypher per row, list, vector index | refused | | 9.27 | 927 |
| Cypher per row, `bytes`, vector index | refused | | refused ("takes a list of numbers") | |
| SQL or Cypher, NumPy array, any case | refused | | refused | |
| `RETURN 1` per call: no parameter, `$v` unused list, `$v` unused `bytes` | 2, 66, 2 µs | | not measured | |
| SQL `SELECT 1 WHERE ? IS NOT NULL` per call: no parameter, list, `bytes` | 1, 146, 2 µs | | not measured | |

What this says, and what it does not:

- **Observed (0.2.0 only).** Binding the vector, with the statement not using it (`RETURN 1` with `$v` unused, so no JSON encoding of the value; an earlier version of this note used `RETURN size($v)`, which makes the engine encode the value as JSON and does not isolate the binding): a list adds 64 µs a call to the no-parameter baseline (66 against 2), a `bytes` value adds none. The binding converts every keyword argument to an engine value before the call, and the engine still receives `$v` and handles it as a parameter although the statement never reads it. So the 64 µs is the conversion of 1536 Python floats, the drop of the value, and the engine's handling of an unused parameter, together; it includes the call and the fetch, which the baseline pays too. It is a difference of totals, not a timer on the conversion alone, and the conversion alone is not isolated (`value` is not exposed to Python). Making the list in Python costs 55 µs a row against 1 for `tobytes()`; the clock stops before the lists are freed (an earlier run of 79 to 88 µs included the freeing). I did not run it on the #484 head (the binding code is the same, unverified).
- **Observed.** In 0.2.0 a list written by SQL is stored as JSON text and takes 8 to 10 times as long as `bytes` (232 against 30 µs a row) and 3.7 times the file.
- **Observed, same footing.** With one call per row on both sides and no index, a Cypher `CREATE` takes 163 to 169 µs against 27 to 30 µs for the SQL insert of the same bytes: about 135 µs more. A bare Cypher call is not the cause (`RETURN 1` takes 2 µs), and `executemany` is not either, since per-row SQL and `executemany` agree. The gap is in the `CREATE` path (inferred: compile or cache lookup of a statement with parameters, the mapping, the write plan); not profiled.
- **Observed.** With the index, the Cypher list insert takes 927 µs a row against 345 to 410 for the SQL blob insert, 2.3 to 2.7 times. The index trigger is common to both.
- **Inferred, not profiled.** The 500 to 580 µs above the SQL blob insert is the `CREATE` path (about 135 µs, observed above), the binding's conversion of the list together with the engine's handling of an unused parameter (about 65 µs, observed above), and the rest, roughly 300, in the engine's pack and check of the list on the way to the blob. `tolist()` (about 55 µs) is made before the clock, so it is not in the 927; it is the cost a caller pays beside it.
- **Not measured.** Bolt, since HumemDB is embedded: the Neo4j wire cost does not exist here. Storage after #484 is already the blob, so a typed value changes transport and typing, not the file.
- A NumPy array is refused in both builds, and on #484 a `bytes` parameter is refused by a Cypher write to an indexed vector property. A user with an embedding in NumPy has one working path in Cypher, `emb.tolist()`.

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

Neo4j, Memgraph, FalkorDB, LadybugDB, ArcadeDB, pgvector, and sqlite-vec figures are from their own documentation or README; they were read through a page fetcher that summarizes, so exact wording is checked only where quoted. AGE is from its test file. The ArcadeDB and AGE rows are thin. All timings are one laptop, in use, in single runs; the scripts are in [`experiments/vector-values`](experiments/vector-values/).
