# Using each data model

A HumemDB database is one SQLite file, and SQLite runs every write; from 0.6 a read can also run on a DuckDB copy kept beside the file ([limits](limits.md#duckdb-in-the-python-package)). Each data model is a way to lay out tables in that file, so every model below is plain SQL (or Cypher for the graph). Another SQLite program can read the same tables; the vector functions and Cypher need HumemDB. You do not need to learn a second API. This page gives, for each model, the statement that creates it, how to write and read it, and the one mistake to avoid.

Every block on this page runs in CI against the wheel of the pull request, with the output shown. Install it with `uv add humemdb`. The last section lists what `0.11.0` has that `0.10.0` lacked.

| Model | What to create | Language | The one rule |
|---|---|---|---|
| [Table](#table) | your own `CREATE TABLE` | SQL | give every table a primary key, so the graph mapping can see it |
| [Document](#document) | a `TEXT` column of JSON and an index on each field you filter | SQL | never filter on a field without an index, and write the query the way the index is written |
| [Key-value](#key-value) | `(ns, k, v)` as `WITHOUT ROWID` | SQL | scan a prefix with a range, never with `LIKE` |
| [Time series](#time-series) | `(series, ts, value)` as `WITHOUT ROWID` | SQL | one transaction for many points; delete old rows yourself |
| [Text search](#text-search) | an FTS5 table, or `CREATE FULLTEXT INDEX` | SQL or Cypher | the index holds a copy: write both in one transaction |
| [Vector](#vector) | a `BLOB` of 32-bit or 16-bit floats | SQL or Cypher | the dimension is fixed, and a row without a vector must be left out of the distance |
| [Graph](#graph) | tables with foreign keys, or `CREATE NODE TABLE` | Cypher | a relationship table has a key of exactly two references |

The figures below come from [the storage study](https://github.com/humemai/humemdb/blob/main/docs/research/storage-per-model.md) and [the multi-model note](https://github.com/humemai/humemdb/blob/main/docs/research/multi-model-demand.md). They ran in Python's own SQLite (3.46.1 for the storage study, 3.53.1 for the multi-model note), not the SQLite (3.55.0) inside HumemDB, so read them as the shape of the answer, not as a speed you will see.

## Table

The user's own tables are the base of everything else. HumemDB maps to them and does not own them: it adds no hidden columns. Open an existing SQLite file and its tables are already there.

```python
import humemdb

conn = humemdb.connect("models.db")
conn.executescript(
    """
    CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)
    );
    """
)
conn.executemany("INSERT INTO person(name) VALUES (?)", [("Ada",), ("Grace",), ("Linus",)])
conn.executemany("INSERT INTO knows VALUES (?, ?)", [(1, 2), (1, 3)])
print(conn.execute("SELECT name FROM person ORDER BY id").fetchall())
```

```text
[('Ada',), ('Grace',), ('Linus',)]
```

Statements outside a `with conn.transaction():` block commit one by one, and each commit under `durability="strict"` costs one disk sync, so put many writes in one block ([transactions](transactions.md)).

## Document

Store the document as JSON text in a `TEXT` column, and put an index on each field that you filter. The index is an expression index: it stores the value of `json_extract` for every row.

```python
import json

conn.executescript(
    """
    CREATE TABLE event(
        id INTEGER PRIMARY KEY,
        doc TEXT NOT NULL CHECK (json_valid(doc))
    );
    CREATE INDEX event_user ON event(json_extract(doc, '$.user'));
    """
)
events = [
    {"user": f"u{i % 5}", "kind": "click" if i % 3 else "view", "tags": ["web", f"t{i % 4}"]}
    for i in range(20)
]
with conn.transaction():
    conn.executemany("INSERT INTO event(doc) VALUES (?)", [(json.dumps(e),) for e in events])

# read: a field, and a document by id
print(conn.execute("SELECT count(*) FROM event WHERE json_extract(doc, '$.user') = ?", ("u3",)).fetchone())
print(conn.execute("SELECT json_extract(doc, '$.kind') FROM event WHERE id = 4").fetchone())

# update one field of one document
conn.execute("UPDATE event SET doc = json_set(doc, '$.kind', 'purchase') WHERE id = 4")
print(conn.execute("SELECT doc ->> '$.kind' FROM event WHERE id = 4").fetchone())
```

```text
(4,)
('view',)
('purchase',)
```

`->>` is fine for reading a value out. It is the filter where the form matters. See with `EXPLAIN QUERY PLAN` whether SQLite uses the index: a line that starts `SEARCH ... USING ... INDEX` uses it, and `SCAN` reads the whole table.

```python
def plan(sql, *args):
    return [row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + sql, args).fetchall()]

print(plan("SELECT id FROM event WHERE json_extract(doc, '$.user') = ?", "u3"))
print(plan("SELECT id FROM event WHERE doc ->> '$.user' = ?", "u3"))
print(plan("SELECT id FROM event WHERE json_extract(doc, '$.kind') = ?", "click"))
```

```text
['SEARCH event USING COVERING INDEX event_user (<expr>=?)']
['SCAN event']
['SCAN event']
```

The index serves only the expression it was made from. `doc ->> '$.user'` means the same as `json_extract(doc, '$.user')`, and SQLite still does not use the index for it (checked on `0.3.0`, SQLite 3.54.1; the [multi-model note](https://github.com/humemai/humemdb/blob/main/docs/research/multi-model-demand.md#22-json-and-key-value) found the same: 0.01 ms against 134.46 ms on 500,000 documents). The third query filters a field with no index, so it scans. If you like `->>`, write the index with it and filter with it:

```python
conn.execute("CREATE INDEX event_kind ON event((doc ->> '$.kind'))")
print(plan("SELECT id FROM event WHERE doc ->> '$.kind' = ?", "click"))
print(plan("SELECT id FROM event WHERE json_extract(doc, '$.kind') = ?", "click"))
```

```text
['SEARCH event USING COVERING INDEX event_kind (<expr>=?)']
['SCAN event']
```

Pick one form for each field and use it everywhere. A filter on a field with no index is a scan, and its cost grows with the table.

A member of an array has no index in SQLite. Finding the documents whose `tags` hold a value is a scan with `json_each`:

```python
sql = """
    SELECT count(*) FROM event, json_each(event.doc, '$.tags') AS tag
    WHERE tag.value = ?
"""
print(plan(sql, "t1"))
print(conn.execute(sql, ("t1",)).fetchone())
```

```text
['SCAN event', 'SCAN tag VIRTUAL TABLE INDEX 3:']
(5,)
```

If you search tags often, keep them in a table of their own, `event_tag(tag, event_id)` with a primary key on both, written in the same transaction as the document, and join it. That is SQL you write; HumemDB does not do it for you.

Why this layout: in the storage study an indexed filter was 13,634 times faster than an unindexed one at 100,000 rows and 121,186 times at 1,000,000. A side table that splits the document into one row per field was about 3 times the file and slower to update (3.03 and 3.04 times the size), so the study did not choose it ([storage per model](https://github.com/humemai/humemdb/blob/main/docs/research/storage-per-model.md)). `jsonb()` instead of text makes the file about 0.76 to 0.79 of the size and a read by id 1.18 times slower; use it only when size matters.

### Which index is missing

`conn.advise(statement)` says which index would serve a statement, and does neither run it nor make anything. It returns rows with an `action`, a `statement` to run as it is, and `why`:

```python
for row in conn.advise("SELECT id FROM event WHERE json_extract(doc, '$.tool') = ?").data():
    print(row["action"], "|", row["statement"])
for row in conn.advise("SELECT id FROM event WHERE json_extract(doc, '$.kind') = ?").data():
    print(row["action"], "|", row["statement"])
print(conn.advise("SELECT id FROM event WHERE json_extract(doc, '$.user') = ?").data())
```

```text
create index | CREATE INDEX IF NOT EXISTS event_tool ON event (json_extract(doc, '$.tool'))
rewrite | SELECT id FROM event WHERE doc ->> '$.kind' = ?
[]
```

The first field has no index. The second has one, on `doc ->> '$.kind'`, so the answer is the statement written the way that index serves it. The third is served, so there is nothing to say.

- It takes SQL and Cypher, and covers ordinary columns, JSON fields, and the properties of nodes and relationships. In Rust it is `Database::advise`, and on the command line `humemdb memory.db --advise "..."`.
- Each suggestion is made on a copy of the tables and indexes, without the rows, and SQLite's plan there uses it. HumemDB never creates the index: you do, or not. Every index costs each write and disk space, and one on a value that most rows share may be slower than none.
- It suggests indexes for `=`, `IN`, `IS NULL`, ranges, joins, and `ORDER BY`. It says nothing about the two sides of an `OR`, about `LIKE`, about what a view reads inside, or about the lookup of a `MERGE`, and it refuses a statement on a table of an attached database. For an array member or for words in a text, see above and [text search](#text-search).

## Key-value

HumemDB has no key-value API. A key-value store is a convention: one table of key and `BLOB` value, declared `WITHOUT ROWID`, with a column for the namespace and one for expiry ([#383](https://github.com/humemai/humemdb/issues/383)). A test of agent-written code found this form and a `kv(namespace)` handle equal. The storage study found `WITHOUT ROWID` smaller (0.85 of the file) and faster (`get` 0.78 and 0.88 of the time) than an ordinary table with a key index. Reads of a `WITHOUT ROWID` table always run on SQLite, so counts and sums over the store get [no speed-up from DuckDB](limits.md#how-humemdb-picks-the-engine).

```python
import time

conn.execute(
    "CREATE TABLE IF NOT EXISTS kv ("
    "ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# put: an upsert, so the second put replaces the first
put = (
    "INSERT INTO kv(ns, k, v, expires) VALUES (?, ?, ?, ?) "
    "ON CONFLICT (ns, k) DO UPDATE SET v = excluded.v, expires = excluded.expires"
)
with conn.transaction():  # many writes: one transaction, one sync
    conn.execute(put, ("app", b"user:7", b"Ada", None))
    conn.execute(put, ("app", b"user:7", b"Ada L.", None))
    conn.execute(put, ("app", b"user:9", b"Grace", None))
    conn.execute(put, ("app", b"user;1", b"not a user: key", None))  # the trap

# get: an expired row is invisible to the read, whether or not it was swept
live = "(expires IS NULL OR expires > ?)"
get = f"SELECT v FROM kv WHERE ns = ? AND k = ? AND {live}"
print(conn.execute(get, ("app", b"user:7", time.time())).fetchone())

# delete one key
conn.execute("DELETE FROM kv WHERE ns = ? AND k = ?", ("app", b"user;1"))

# range scan: every key from a to b, in key order
rng = f"SELECT k FROM kv WHERE ns = ? AND k >= ? AND k < ? AND {live} ORDER BY k"
print(conn.execute(rng, ("app", b"user:7", b"user:9", time.time())).fetchall())


# prefix scan: k >= prefix AND k < the prefix with its last byte incremented
def upper_bound(prefix: bytes) -> bytes | None:
    p = bytearray(prefix)
    while p and p[-1] == 0xFF:  # 0xFF cannot be incremented: drop it, carry
        p.pop()
    if not p:
        return None  # every key from the prefix on matches
    p[-1] += 1
    return bytes(p)


prefix = b"user:"
hi = upper_bound(prefix)  # b"user;", since ";" follows ":" in ASCII
print(hi)
print(conn.execute(rng, ("app", prefix, hi, time.time())).fetchall())

# counter: one upsert, so two writers never lose an update
bump = (
    "INSERT INTO kv(ns, k, v) VALUES (?, ?, 1) "
    "ON CONFLICT (ns, k) DO UPDATE SET v = v + 1 RETURNING v"
)
for _ in range(3):
    n = conn.execute(bump, ("app", b"hits")).fetchone()
print(n)

# expiry: a column (epoch seconds), the filter above, and a sweep that deletes
conn.execute(put, ("app", b"session:1", b"tok", time.time() + 1))
print(conn.execute(get, ("app", b"session:1", time.time())).fetchone())
time.sleep(1.1)
print(conn.execute(get, ("app", b"session:1", time.time())).fetchone())
print(conn.execute("DELETE FROM kv WHERE expires <= ?", (time.time(),)).rowcount)
```

```text
(b'Ada L.',)
[(b'user:7',)]
b'user;'
[(b'user:7',), (b'user:9',)]
(3,)
(b'tok',)
None
1
```

- Do not scan a prefix with `LIKE`: `_` and `%` in the prefix are wildcards, and ASCII letters match in either case, so `k LIKE 'a_b%'` also returns `axb` and `A_b`. A range on the primary key returns exactly the keys that start with the prefix.
- When `upper_bound` returns `None` (an empty prefix, or one of only `0xFF` bytes), every key from the prefix on matches: leave out the `k < ?` part of the query, since binding `None` to it returns no rows.
- The upper bound is the prefix with its last byte incremented, which is `user;` for `user:`. The key `user;1` sorts just after every `user:` key and is not in the range. A bound written by hand (`user:~`, say) leaves out keys such as `user:\xff`.
- SQLite has no time to live. Expiry is the column, the filter in every read, and a sweep (`DELETE ... WHERE expires <= ?`) that you run when you like. The filter keeps the answer right even before the sweep.
- Under `durability="strict"` every commit costs one sync, about 5 ms for a single-row write on one laptop ([measurement](https://github.com/humemai/humemdb/issues/383#issuecomment-7414225343)). The default is relaxed.

## Time series

A time series is a table with the key `(series, ts)`, declared `WITHOUT ROWID`, so the points of one series are stored together in time order. Use whole seconds (or milliseconds) in an integer column for `ts`. Reads of a `WITHOUT ROWID` table [always run on SQLite](limits.md#how-humemdb-picks-the-engine), so if counts and averages over many points matter more to you, keep the rowid: DuckDB can then run them.

```python
t0 = 1767225600  # 2026-01-01T00:00:00Z

conn.execute(
    "CREATE TABLE point(series TEXT NOT NULL, ts INTEGER NOT NULL, value REAL NOT NULL, "
    "PRIMARY KEY (series, ts)) WITHOUT ROWID"
)
with conn.transaction():
    conn.executemany(
        "INSERT INTO point VALUES (?, ?, ?)",
        [("cpu", t0 + 600 * i, float(i % 10)) for i in range(288)]  # two days, every 10 minutes
        + [("mem", t0 + 600 * i, 50.0 + i % 3) for i in range(288)],
    )

# latest value of one series
print(conn.execute("SELECT ts, value FROM point WHERE series = ? ORDER BY ts DESC LIMIT 1", ("cpu",)).fetchone())

# a recent range: the last hour before the newest point
newest = t0 + 600 * 287
print(
    conn.execute(
        "SELECT ts, value FROM point WHERE series = ? AND ts > ? ORDER BY ts", ("cpu", newest - 3600)
    ).fetchall()
)

# average per hour: integer division is the bucket
hourly = (
    "SELECT ts / 3600 * 3600 AS hour, avg(value), count(*) FROM point "
    "WHERE series = ? AND ts >= ? AND ts < ? GROUP BY hour ORDER BY hour"
)
print(conn.execute(hourly, ("cpu", t0, t0 + 3 * 3600)).fetchall())

# the latest point of every series
print(conn.execute("SELECT series, max(ts), value FROM point GROUP BY series ORDER BY series").fetchall())
```

```text
(1767397800, 7.0)
[(1767394800, 2.0), (1767395400, 3.0), (1767396000, 4.0), (1767396600, 5.0), (1767397200, 6.0), (1767397800, 7.0)]
[(1767225600, 2.5, 6), (1767229200, 5.166666666666667, 6), (1767232800, 4.5, 6)]
[('cpu', 1767397800, 7.0), ('mem', 1767397800, 52.0)]
```

Keeping hourly averages and deleting old data is two statements in one transaction, run when you choose. The rollup table has the same key shape. The cutoff must be the start of an hour: a cutoff inside an hour would keep half of that hour as its average, and the next run would fail on the key of the same hour. `DELETE` frees pages for reuse and does not shrink the file; `VACUUM` does.

```python
conn.execute(
    "CREATE TABLE point_hourly(series TEXT NOT NULL, hour INTEGER NOT NULL, avg REAL NOT NULL, n INTEGER NOT NULL, "
    "PRIMARY KEY (series, hour)) WITHOUT ROWID"
)
now = newest + 600
cutoff = (now - 24 * 3600) // 3600 * 3600  # raw points older than one day go, in whole hours
with conn.transaction():
    conn.execute(
        "INSERT INTO point_hourly SELECT series, ts / 3600 * 3600, avg(value), count(*) FROM point "
        "WHERE ts < ? GROUP BY series, ts / 3600 * 3600",
        (cutoff,),
    )
    print(conn.execute("DELETE FROM point WHERE ts < ?", (cutoff,)).rowcount)
print(conn.execute("SELECT count(*) FROM point_hourly").fetchone(), conn.execute("SELECT count(*) FROM point").fetchone())
```

```text
288
(48,) (288,)
```

The value of a point at a time, as of an event (an as-of join), is a correlated subquery that uses the key once for each event:

```python
conn.execute("CREATE TABLE alert(id INTEGER PRIMARY KEY, at INTEGER NOT NULL)")
conn.executemany("INSERT INTO alert(at) VALUES (?)", [(t0 + 90000,), (t0 + 100000,)])
asof = """
    SELECT a.id, (SELECT p.value FROM point p WHERE p.series = 'cpu' AND p.ts <= a.at ORDER BY p.ts DESC LIMIT 1)
    FROM alert a ORDER BY a.id
"""
print(conn.execute(asof).fetchall())
print(plan(asof))
```

```text
[(1, 0.0), (2, 6.0)]
['SCAN a', 'CORRELATED SCALAR SUBQUERY 1', 'SEARCH p USING PRIMARY KEY (series=? AND ts<?)']
```

What SQLite does not have, and HumemDB does not add: an `ASOF JOIN` syntax (the subquery above is the form, about 111 ms for 100,000 events against 1,000,000 points in the multi-model note), `time_bucket` (integer division does the job and was about twice as fast as `strftime`), compression, and automatic retention. Cutting a series into blocks of 1,000 points in one row gave half the file (0.53 and 0.55) but an append 3.65 and 5.17 times as slow, so the study did not choose it; and compressing hourly blocks in your own code shrank a test series by a factor of 17 more, on data that is easy to compress. Retention is the `DELETE` above, or one table for each period that you `DROP`, which frees its pages at once. The figures are from [storage per model](https://github.com/humemai/humemdb/blob/main/docs/research/storage-per-model.md) (window 0.59 and 0.38 of the time, file 0.47 of an ordinary table with an index) and [the multi-model note](https://github.com/humemai/humemdb/blob/main/docs/research/multi-model-demand.md#27-time-series). DuckDB has `ASOF JOIN` and `time_bucket`, but HumemDB reads SQLite's SQL, also for a read that runs on the DuckDB copy that the package has from 0.6 ([limits](limits.md#duckdb-in-the-python-package)).

## Text search

A full-text index is an FTS5 table. The simplest form is a table of your own, with the row id of the row it indexes, written in the same transaction as the row:

```python
conn.executescript(
    """
    CREATE TABLE memory(id INTEGER PRIMARY KEY, person_id INTEGER REFERENCES person(id), body TEXT, embedding BLOB);
    CREATE VIRTUAL TABLE memory_fts USING fts5(body, tokenize = 'porter unicode61');
    """
)
rows = [
    (1, 1, "red apple pie recipe", "[1, 0, 0]"),
    (2, 2, "green pear tart", "[0, 1, 0]"),
    (3, 2, "apple orchard visit", "[0.7, 0.7, 0]"),
    (4, 3, "plum jam and apples", "[0.9, 0.1, 0]"),
]
with conn.transaction():
    for id_, person, body, vec in rows:
        conn.execute("INSERT INTO memory VALUES (?, ?, ?, vector_from_json(?))", (id_, person, body, vec))
        conn.execute("INSERT INTO memory_fts(rowid, body) VALUES (?, ?)", (id_, body))
print(conn.execute("SELECT rowid FROM memory_fts WHERE memory_fts MATCH ? ORDER BY bm25(memory_fts)", ("apple",)).fetchall())
```

```text
[(3,), (1,), (4,)]
```

`porter` makes `apples` match `apple`. `CREATE FULLTEXT INDEX` in Cypher makes the same table and keeps it in step with triggers, so you write no second insert; it is described with the search procedures in [Keyword and vector search](cypher.md#keyword-and-vector-search). Since `0.4.0` its tokenizer is `porter unicode61`, since the [FTS5 quality study](https://github.com/humemai/humemdb/blob/main/docs/research/fts-quality.md) found it ranks at least as well on five test sets. An index that `0.3.0` made keeps `unicode61`, with no stemming; `explain` names the tokenizer of each index a statement reads.

`MATCH` reads its text as [FTS5's query language](https://www.sqlite.org/fts5.html#full_text_query_syntax), so words from a person or a model can fail there: `what's` and `C++` are syntax errors, and `up-to-date` is `no such column: to`. `fts_text(text)` (from 0.7.0) makes a query that searches for the words themselves:

```python
question = "what's the apple-pie recipe, or a pear tart?"
print(conn.execute("SELECT fts_text(?)", (question,)).fetchone()[0])
print(conn.execute("SELECT rowid FROM memory_fts WHERE memory_fts MATCH fts_text(?) ORDER BY bm25(memory_fts)", (question,)).fetchall())
```

```text
"what's" OR "the" OR "apple-pie" OR "recipe" OR "or" OR "a" OR "pear" OR "tart"
[(2,), (1,)]
```

- Each piece between spaces is put in double quotes, and the pieces are joined with `OR`. A row needs one of them, and `bm25` ranks a row with more of them, and with rarer ones, first. Common words such as `the` count too, so use `LIMIT`.
- A piece that the tokenizer splits, such as `apple-pie`, is a phrase: its parts must be next to each other. `NOT`, `NEAR`, `*`, and `name:` have no special meaning.
- Punctuation (`. , ; : ! ?`, and `。？！，、；：`), quotes, and brackets are cut from both ends of a piece, so `(memory)?` finds `memory` on every tokenizer. `C++`, `C#`, and `up-to-date` stay whole.
- Text with no letter or digit finds nothing and is no error. `fts_text(NULL)` is `NULL`, which `MATCH` refuses as a syntax error. A number or a blob is refused: write `fts_text(CAST(x AS TEXT))`.
- It needs a table with FTS5's default `detail=full`: with `detail=none` or `detail=column`, a piece that is a phrase is an error.
- Chinese and Japanese are written without spaces, and `unicode61` (also with `porter`) keeps a run of such characters as one token, so a word inside a sentence is not found. On a `trigram` index (`cjk`), a piece is found as a part of the text, so a whole sentence without spaces must be in the row as it is. A piece shorter than 3 characters finds nothing, except in a Cypher search for that one word (`fts_text('東京')`), which reads it with `LIKE` as it reads the raw word.

In Cypher, pass `humemdb.fts_text(text)` (`humemdb::fts_text` in Rust) as the [parameter of the search](cypher.md#keyword-and-vector-search). To use FTS5's query language, pass your own query as before.

## Vector

A vector is a `BLOB` of packed 32-bit floats, or of 16-bit ones in about half the space ([half-size vectors](cypher.md#half-size-vectors-float16)). `vector_from_json` makes one, and `vector_distance` compares two, with the metric `'cosine'` or `'l2'`. The query below reads every row, so its time grows with the table.

```python
query = "[0.1, 0.9, 0]"
print(
    conn.execute(
        "SELECT id, round(vector_distance(embedding, vector_from_json(?1), 'cosine'), 3) "
        "FROM memory WHERE embedding IS NOT NULL "
        "ORDER BY vector_distance(embedding, vector_from_json(?1), 'cosine') LIMIT 2",
        (query,),
    ).fetchall()
)
```

```text
[(2, 0.006), (3, 0.219)]
```

```python
conn.execute("CREATE VECTOR INDEX IF NOT EXISTS memory_embedding ON memory(embedding) WITH (metric = 'cosine')")
print(
    conn.execute(
        "SELECT id, round(vector_distance(embedding, vector_from_json(?1), 'cosine'), 3) AS distance FROM memory "
        "ORDER BY vector_distance(embedding, vector_from_json(?1), 'cosine') LIMIT 2",
        (query,),
    ).fetchall()
)
print(
    conn.execute(
        "SELECT id, round(embedding <=> vector_from_json(?1), 3) AS distance FROM memory "
        "ORDER BY embedding <=> vector_from_json(?1) LIMIT 2",
        (query,),
    ).fetchall()
)
```

```text
[(2, 0.006), (3, 0.219)]
[(2, 0.006), (3, 0.219)]
```

Sort by the distance itself, as here, and round only what you show. Rows with a null vector are left out, since the distance of a null is an error. `CREATE VECTOR INDEX ... FOR (n:Label) ON n.column` makes an index, and a search can filter inside it: see [Keyword and vector search](cypher.md#keyword-and-vector-search) and [a filter inside a vector search](cypher.md#a-filter-inside-a-vector-search). Use the metric that the model which made the vectors names, usually cosine or `l2`. SQL has the same two things without Cypher: `vector_distance(a, b, metric)` and `CREATE VECTOR INDEX ... ON table(column)` ([Vector search in SQL](cypher.md#vector-search-in-sql)), and pgvector's `<=>`, `<->`, and `<#>` read as `vector_distance` ([pgvector operators](cypher.md#pgvector-operators)). Both forms below ask the index for the nearest rows and give the same answer as the scan above. `vector_distance` of a null vector is `NULL`, not an error, and a query that no index serves sorts such rows first, so keep `WHERE embedding IS NOT NULL` when the column can hold nulls.

## Graph

The tables of the first section are already a graph: `person` is a node label, and `knows`, a table whose key is two references, is a relationship type. Read it with Cypher, in the same file and the same transactions.

```python
print(
    conn.cypher(
        "MATCH (a:person {name: 'Ada'})-[:knows]->(b:person) RETURN b.name AS name ORDER BY name"
    ).data()
)
```

```text
[{'name': 'Grace'}, {'name': 'Linus'}]
```

Name a path to read its length, and `shortestPath()` finds the shortest path between two nodes, with or without an upper bound on the length ([path length and shortestPath](cypher.md#path-length-and-shortestpath)).

```python
print(
    conn.cypher(
        "MATCH path = shortestPath((a:person {name: 'Ada'})-[:knows*..4]->(b:person {name: 'Linus'})) "
        "RETURN length(path) AS steps"
    ).data()
)
```

```text
[{'steps': 1}]
```

To start from the graph instead, `CREATE NODE TABLE` and `CREATE REL TABLE` make the tables for you. [Tables as a graph](mapping.md) says how names become labels, and [Cypher support](cypher.md) lists what is read, written, and refused.

## Graph with names nobody declared

By default a `CREATE` of a label that has no table is refused, and the refusal says what to write: `CREATE NODE TABLE`, or the open graph below. Open the file with `open_graph=True` and a write may use any label, relationship type, or property, with no setup. The names are kept in two tables that HumemDB owns, never one table per label.

```python
import humemdb

og = humemdb.connect("open.db", open_graph=True)
og.cypher("CREATE (:City {id: 1, name: 'Seoul'}), (:City {id: 2, name: 'Oslo'})")
og.cypher(
    "MATCH (a:City {id: 1}), (b:City {id: 2}) CREATE (a)-[:SISTER {since: 1990}]->(b)"
)
print(
    og.cypher(
        "MATCH (a:City)-[r:SISTER]->(b:City) "
        "RETURN a.name AS a, type(r) AS type, r.since AS since, b.name AS b"
    ).data()
)
```

```text
[{'a': 'Seoul', 'type': 'SISTER', 'since': 1990, 'b': 'Oslo'}]
```

The rules:

| | |
|---|---|
| Where the rows go | `humemdb_open_node(nid, kind, props)` holds a node (its label in `kind`, its properties as JSON text in `props`, so `id` is a property like any other) and `humemdb_open_edge(eid, src, dst, kind, props)` a relationship (its type in `kind`). They are made when the file is opened with the option, and a table you declared is never changed. |
| Who may write | The option is per database handle. A handle opened without it still reads the open tables, and refuses a write to them with the way to switch it on. In Rust, `Options::with_open_graph(true)`. In Python, every `connect()` of one file in one process shares the first handle, so it uses the setting of the first open, and passing a different value raises an error. |
| One label per node | `(:A:B)` is refused. Pick one label, or declare the table. |
| A name nobody wrote | `MATCH (n:Citty)` returns no rows and a notice says that no node has the label yet, so a misspelling is not mistaken for an empty graph. The same holds for a relationship type. |
| Types of values | A property keeps its JSON type: `1`, `'1'`, `1.0`, and `true` are stored as four different JSON values, `true` reads back as a boolean, a number never equals `true` or a string, and `1` and `1.0` compare equal, as in Cypher. A key with a quote, a backslash, or a control character is refused: rename it. |
| Finding a node by a property | `MATCH (n:City {id: $id})` and `MERGE (n:City {id: $id})` use an index on that property. A write that looks a property up makes the index in its own transaction, once, and a read only says in a notice which `CREATE INDEX IF NOT EXISTS FOR (n:City) ON (n.id)` would help. One index serves a property for every label. |
| A pattern with no type | `-[r]->` reads the open relationships too, and `type(r)` tells each one's type. |
| A key that must be unique | A unique index on an open label is refused. `CREATE CONSTRAINT ... REQUIRE n.id IS UNIQUE` declares the label as a table instead, and `CREATE NODE TABLE` does the same. |
| A label declared later | `CREATE NODE TABLE City` while open `City` nodes exist is accepted: a read reads both, and new `CREATE`s go to the table. A `MERGE` of that label is refused until the open nodes are moved, since it would read the table only and could make a second node. Move them, in one transaction, with `INSERT INTO "City" (id, name) SELECT json_extract(props, '$.id'), json_extract(props, '$.name') FROM humemdb_open_node WHERE kind = 'City'`, then `DELETE FROM humemdb_open_node WHERE kind = 'City'`. This moves nodes only: a node that still has an open relationship cannot be deleted, so keep the label open unless you can delete the open relationships of those nodes first. A relationship type is read the same way. |
| A relationship between a declared row and an open node | `MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)` works when `Pet` is a declared table and `Person` is open, in either direction, and `MERGE`, `SET`, `DELETE`, `DETACH DELETE` and reads of either end work as for any other relationship. The relationship type may be one that no table declares, between a declared row and an open node or between two declared rows. The table needs a key of one column (a table with more is refused with the fix). The first such relationship makes `humemdb_open_proxy`, which says which row of which table an end of `humemdb_open_edge` stands for, and two triggers on that table: a key that changes follows in the registry, and a row that is deleted (or replaced) takes its relationships with it, in SQL as well as in Cypher. A table that is dropped loses its triggers and not its registry rows, so the relationships that named its old rows, and the registry rows themselves, are not read; if the table is made again, the next relationship that names it clears them. A row written to `humemdb_open_node` or `humemdb_open_edge` with plain SQL, on any HumemDB connection (once committed), under a label or type that a table also carries, is read by the next statement. A table that no such relationship names has no trigger, no registry row and no extra step in its statements, and an insert into any table costs nothing more. HumemDB sets `recursive_triggers` on its own connections, which the replace case needs: a writer that turns it off can leave relationships behind. Cypher `CREATE` and `MERGE` refuse to create a row that would inherit them, even when the query mentions no relationship. A direct SQL insert can still reuse the key. |
| Not built yet | A boolean key that passes through `WITH` stays a boolean (`WITH n.flag AS f RETURN f`, a test on `f` after it, `collect(f)`), with one exception: the elements of a list that `WITH collect(n.flag) AS l` made read back as `1` and `0` after `UNWIND l`, so `UNWIND` the keys before you collect them, or read the list as it is. A statement that names a first relationship between a declared row and an open node, and matches no row, still makes the empty registry and the triggers (the tables are made before the statement reads, so that one run does the work). `shortestPath()` over open relationships is refused with the fix (it does not test the type column): a bounded path such as `-[:R*1..4]->` is exact. `SET n = {...}` is refused on a node or relationship that keeps keys in a JSON column: use `SET n += {...}` and `REMOVE n.key`. |
| What it costs | A point lookup by a property is 3.96 to 4.85 times the lookup in a table of its own at 1 million nodes ([the study](research/graph-scale-results.md)). Declare a table for a label that is large or hot. |

## Join the models in one query

All of this is one file, so one statement can use several models. The query below takes the people that Ada knows (graph tables), keeps their memories that match a word (text), keeps only people who have an event document for the same user (document), and ranks what is left by distance to a vector (vector).

```python
sql = """
    SELECT m.id, p.name, round(vector_distance(m.embedding, vector_from_json(?1), 'cosine'), 3)
    FROM knows k
    JOIN person p ON p.id = k.dst
    JOIN memory m ON m.person_id = p.id
    JOIN memory_fts f ON f.rowid = m.id
    WHERE k.src = (SELECT id FROM person WHERE name = ?2)
      AND memory_fts MATCH ?3
      AND m.embedding IS NOT NULL
      AND EXISTS (SELECT 1 FROM event e WHERE json_extract(e.doc, '$.user') = 'u' || p.id)
    ORDER BY vector_distance(m.embedding, vector_from_json(?1), 'cosine')
    LIMIT 3
"""
print(conn.execute(sql, ("[1, 0, 0]", "Ada", "apple")).fetchall())
```

```text
[(4, 'Linus', 0.006), (3, 'Grace', 0.293)]
```

Write the rows of all the models in one `with conn.transaction():` block and they commit together.

## Load a CSV or JSON file

`conn.import_file(path, ...)` reads a CSV, JSON Lines (`.jsonl`), or JSON array (`.json`) file into any model, in one transaction: all rows or none. Name what the file holds with exactly one of `table=`, `documents=`, `node=`, or `relationship=`. A [server connection](server.md#import-a-file) sends the local file to the server, subject to the server's request limit. The importer reads in chunks. For an existing table it uses the declared types. It still checks every JSON object before insertion because keys can be missing or appear late in the file. SQL and Cypher never read a file (`LOAD CSV` is refused and names this function), so a path never reaches a statement an agent wrote.

| The file holds | Call | If the table is missing |
|---|---|---|
| rows | `import_file("orders.csv", table="orders", key="id")` | made from the file: names from the header, a column is a number only if every value in the whole file is one (`007` stays text, an integer too long for 64 bits stays text, and integers above 2^53 together with decimals make the column `TEXT`, since a `REAL` would change their digits), an empty unquoted CSV field is `NULL`, and a quoted empty field `""` is an empty string |
| documents | `import_file("visits.jsonl", documents="visit")` | `visit(id, doc)`, one JSON object per row, as in [Document](#document) |
| nodes | `import_file("cities.csv", node="city", key="id")` | `CREATE NODE TABLE`: a table with the label's name (a label may have a space, as in `import_file("old towns.csv", node="old town", key="id")`; Cypher writes it in backticks), so a lookup is as fast as in any table |
| relationships | `import_file("trains.csv", relationship="train", source="city", target="city", source_key="from_id", target_key="to_id")` | `CREATE REL TABLE`, with foreign keys to the two node tables and the traversal indexes |

The result says what it did: `rows`, `name`, `created`, `skipped`, `columns` (each with the SQL type used), and `statement` (what made the table). A table that exists is used as it is: its declared types decide how a value is read (an `INTEGER` column takes `"12"` and refuses `"abc"` with the line), and a column of the file that the table lacks is an error that names the `ALTER TABLE` to run. A bad row stops the import and names its line in the file (a quoted CSV field may hold line breaks, so it is the line of the file, not the number of the record), and nothing is kept. Inside `with conn.transaction():` the import runs under a savepoint: if it fails, only it is undone and the block goes on.

In a `BLOB` column (or `BYTEA`, `BINARY`, `VARBINARY`) of an existing table, a JSON array of numbers such as `[1, 0, 0]` becomes a vector (`[]` does not), and any other text is stored as its UTF-8 bytes, so the [key-value](#key-value) table loads from a file. The one catch: a text that itself looks like `[1,2]` becomes a vector too. Write such a value with `INSERT` and a `bytes` parameter. A column with a vector index takes vectors (or the bytes of one) and refuses other text. Without an index, a wrong string in a column that you meant for vectors is stored as bytes, with no error.

`on_conflict` says what a duplicate key does: `"fail"` (the default), `"ignore"` (the row is skipped and counted in `skipped`), or `"replace"` (an upsert: the columns of the file are written over the row, which keeps its relationships and the columns the file does not have; the table needs a primary key). In a JSON file a key that an object lacks is not `null`: `replace` leaves the stored value as it is, `null` writes `NULL`, and a new row takes the `DEFAULT` of the column for it. A graph relationship needs the nodes it joins, so load all nodes first; a missing end stops the import with the line and the key.

The order of the load and its indexes, from [the study of #751](research/experiments/load-forms/results.md): load first and build the full-text index after (about a quarter of the time on an empty table). The other indexes made no measurable difference at the sizes measured. Do not drop an index of a table that has rows to make the load faster: dropping was never faster, and slower for documents and vectors. The import creates no index of its own: a table or documents table that it makes has only its key (a relationship table has its traversal indexes), so make the indexes you need after it.

```python
from pathlib import Path

Path("orders.csv").write_text("id,customer,zip,total\n1,Ada,007,19.5\n2,Grace,12,5\n3,Linus,3,\n")
Path("visits.jsonl").write_text('{"user": "u1", "city": "Seoul"}\n{"user": "u2", "city": "Busan"}\n')
Path("cities.csv").write_text("id,name,people\n1,Seoul,9600000\n2,Busan,3300000\n3,Daegu,2400000\n")
Path("trains.csv").write_text("from_id,to_id,minutes\n1,3,100\n3,2,50\n")

# a table: the types come from the whole file
done = conn.import_file("orders.csv", table="orders", key="id")
print(done.rows, done.created, done.columns)
conn.execute("CREATE INDEX orders_customer ON orders(customer)")  # the index after the load

# documents: one JSON object per row, the index after the load
conn.import_file("visits.jsonl", documents="visit")
conn.execute("CREATE INDEX visit_user ON visit(json_extract(doc, '$.user'))")
print(conn.execute("SELECT json_extract(doc, '$.city') FROM visit WHERE json_extract(doc, '$.user') = 'u2'").fetchall())

# a graph: nodes first, then relationships
conn.import_file("cities.csv", node="city", key="id")
conn.import_file(
    "trains.csv", relationship="train", source="city", target="city", source_key="from_id", target_key="to_id"
)
print([tuple(row) for row in conn.cypher("MATCH (a:city)-[t:train]->(b:city) RETURN a.name, t.minutes, b.name ORDER BY t.minutes")])
```

```text
3 True [('id', 'INTEGER'), ('customer', 'TEXT'), ('zip', 'TEXT'), ('total', 'REAL')]
[('Busan',)]
[('Daegu', 50, 'Busan'), ('Seoul', 100, 'Daegu')]
```

The other models are tables with a special column or index, so they take the same call. Make the table first when it needs more than the file says (a `BLOB` vector column, `WITHOUT ROWID`, a full-text or vector index), and give the import the empty table.

```python
# vectors: a JSON array of numbers goes into an existing BLOB column; the index after the load
conn.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT, embedding BLOB)")
Path("notes.jsonl").write_text(
    '{"id": 1, "body": "red apple", "embedding": [1, 0, 0]}\n{"id": 2, "body": "green pear", "embedding": [0, 1, 0]}\n'
)
conn.import_file("notes.jsonl", table="note")
conn.execute("CREATE VECTOR INDEX IF NOT EXISTS note_embedding ON note(embedding) WITH (metric = 'cosine')")

# full text: the index after the load, which fills it once
conn.cypher("CREATE FULLTEXT INDEX note_body IF NOT EXISTS FOR (n:note) ON EACH [n.body]")
print(conn.cypher("CALL db.index.fulltext.queryNodes('note_body', 'apple') YIELD node RETURN node.id AS id").data())

# time series and key-value: a WITHOUT ROWID table made first, the file read into it
conn.execute(
    "CREATE TABLE reading(series TEXT NOT NULL, ts INTEGER NOT NULL, value REAL NOT NULL, "
    "PRIMARY KEY (series, ts)) WITHOUT ROWID"
)
Path("readings.csv").write_text("series,ts,value\ncpu,1767225600,0.5\ncpu,1767226200,0.75\n")
print(conn.import_file("readings.csv", table="reading").rows)
conn.execute("CREATE TABLE setting(ns TEXT NOT NULL, k TEXT NOT NULL, v TEXT, PRIMARY KEY (ns, k)) WITHOUT ROWID")
Path("settings.csv").write_text("ns,k,v\napp,theme,dark\napp,lang,en\n")
Path("settings2.csv").write_text("ns,k,v\napp,theme,light\n")
conn.import_file("settings.csv", table="setting")
conn.import_file("settings2.csv", table="setting", on_conflict="replace")  # a put: the second value wins
print(conn.execute("SELECT v FROM setting WHERE ns = 'app' AND k = 'theme'").fetchone())

# the key-value table of the Key-value section, whose BLOB columns take the UTF-8 bytes of a text
Path("kv.csv").write_text("ns,k,v\ncfg,theme,dark\n")
Path("kv.jsonl").write_text('{"ns": "cfg", "k": "lang", "v": "en"}\n')
conn.import_file("kv.csv", table="kv")
conn.import_file("kv.jsonl", table="kv")
print(conn.execute("SELECT k, v FROM kv WHERE ns = 'cfg' ORDER BY k").fetchall())
```

```text
[{'id': 1}]
2
('light',)
[(b'lang', b'en'), (b'theme', b'dark')]
```

A JSON object may leave a key out, which is not the same as `null`; and a number is kept as the file wrote it, in a column that holds text too and inside a document. A column named like a keyword (`primary`, `from`) is written quoted by the import, so it works as a node or relationship property.

```python
# a key that an object lacks: replace keeps the stored value, a new row takes the DEFAULT, null writes NULL
conn.execute("CREATE TABLE profile(id INTEGER PRIMARY KEY, name TEXT, plan TEXT DEFAULT 'free', seats INTEGER)")
conn.execute("INSERT INTO profile VALUES (1, 'Ada', 'pro', 5)")
Path("profile.jsonl").write_text('{"id": 1, "seats": 9}\n{"id": 2, "name": "Grace"}\n{"id": 3, "name": "Linus", "plan": null}\n')
conn.import_file("profile.jsonl", table="profile", on_conflict="replace")
print(conn.execute("SELECT id, name, plan, seats FROM profile ORDER BY id").fetchall())

# numbers as written: 1.0 and 1e300 in a column that also holds text, and digits beyond 64 bits in a document
Path("sensor.jsonl").write_text('{"id": 1, "reading": 1.0}\n{"id": 2, "reading": "n/a"}\n{"id": 3, "reading": 1e300}\n')
conn.import_file("sensor.jsonl", table="sensor", key="id")
print(conn.execute("SELECT reading FROM sensor ORDER BY id").fetchall())
Path("big.jsonl").write_text('{"id": 123456789012345678901234567890, "total": 1.50}\n')
conn.import_file("big.jsonl", documents="big")
print(conn.execute("SELECT doc FROM big").fetchone())

# column names that are keywords
Path("stops.csv").write_text("id,primary,from\n1,a,Seoul\n")
conn.import_file("stops.csv", node="stop", key="id")
print(conn.cypher("MATCH (s:stop) RETURN s.`primary` AS p, s.`from` AS f").data())
```

```text
[(1, 'Ada', 'pro', 9), (2, 'Grace', 'free', None), (3, 'Linus', None, None)]
[('1.0',), ('n/a',), ('1e300',)]
('{"id":123456789012345678901234567890,"total":1.50}',)
[{'p': 'a', 'f': 'Seoul'}]
```

What it leaves out: for Parquet use [the bulk helpers](#parquet-and-numpy); a table that has to be made with a vector column, `WITHOUT ROWID`, or a composite key is made by you first; the columns of a JSON file follow the order of the keys of the file (each column where it first appears), while a document's text, and a JSON array or object inside a value, has its keys in alphabetical order and its numbers as the file wrote them; a byte order mark at the start of a file is skipped in every format, and Ctrl-C stops the import while the file is first read as well as while it is written; a record (a line, a CSV row, or one element of a JSON array, stopped up to 1 MiB late for the separators before it) may hold 64 MiB and a table 2,000 columns; a JSON value that has the key `$serde_json::private::RawValue` is kept by a documents import and refused, with a message, in a table row; `replace` needs the file to have every `NOT NULL` column that has no default (SQLite checks the row before it looks for the key); a file column that is a JSON array is stored as JSON text in a new table (a vector needs the `BLOB` column); relationship tables are found by the columns `src` and `dst` that `CREATE REL TABLE` makes; skipping bad rows is not offered; and when the table is not empty the import keeps its indexes and fills them row by row. A label of a database opened with `open_graph=True` that no table declares is imported into a declared table, which is the better form for a load (a lookup in the open tables costs about 4 times as much); the import refuses a label that already has open nodes, and says how to move them.

## Parquet and NumPy

Use `uv add pyarrow` for Parquet and `uv add numpy pyarrow` for matrices. Import the functions below from `humemdb.bulk`. The [runnable example](https://github.com/humemai/humemdb/blob/main/crates/humemdb-python/examples/bulk.py) loads embeddings, exports them, and checks the restored bytes.

| Task | Call |
| --- | --- |
| Load one local file | `import_parquet(conn, "items.parquet", table="items", key="id")` |
| Load one vector per integer ID | `import_numpy(conn, matrix, ids=ids, table="items")` |
| Save an embedded query to a new file | `export_parquet(conn.read("SELECT * FROM items"), "out.parquet")` |

Both imports take a synchronous connection and use [the Arrow importer](#load-arrow-data-pyarrow-polars-pandas-parquet) in one transaction. File paths stay on the client. Over HTTP the [upload limits](server.md#import-arrow-data) apply to the uncompressed Arrow stream. Pass the same target options as for `import_arrow`.

`import_parquet` reads up to 2,048 rows per batch by default for embedded connections and 65,536 over HTTP. Set `batch_size` to a positive integer to change the row count. For wide rows such as embeddings, try `batch_size=2048` over HTTP to reduce client memory use. Smaller batches can increase the upload size because each batch carries metadata and may repeat dictionary values. Check the [request limit](server.md#limits) when choosing a size.

For NumPy use a C-contiguous two-dimensional `float32` matrix and a one-dimensional integer array of IDs. Leave both unchanged during the call. The default columns are `id` and `embedding`; set `key` and `column` to change them. The importer takes the matrix as one Arrow vector column without a Python loop over the rows.

Export consumes the remaining rows of a cursor or an Arrow stream and returns the row count. The destination must be new and its filesystem must support hard links. An embedded cursor already holds its result in memory. Keep each text or binary column below 2 GiB per cursor. For larger exports, pass a PyArrow `RecordBatchReader` with bounded batches and a fixed schema. SQL vector blobs export as binary. Recreate indexes and constraints separately.

## Load Arrow data (pyarrow, Polars, pandas, Parquet)

`conn.import_arrow(data, ...)` (from 0.7.0) takes any object that gives an Arrow stream (`__arrow_c_stream__`): a pyarrow `Table` or `RecordBatchReader`, a Polars or pandas `DataFrame`, a DuckDB result, or a HumemDB cursor or result. It reads the rows in Rust, a batch of the stream at a time, so no Python object is made per value and the import's memory does not grow with the rows (the batches that your library holds are its own). The embedded importer needs none of these libraries. A [server connection](server.md#import-arrow-data) uses pyarrow to send the stream. It takes the same `table=`, `documents=`, `node=`, or `relationship=` (with `key=`, `source=`, `target=`, `source_key=`, and `target_key=`) and `on_conflict=` as `import_file`, and keeps the same rules: one transaction, all rows or none, a savepoint inside `with conn.transaction():`, and an error that names the row.

| Your data | Call |
|---|---|
| a Parquet file, read by pyarrow | `conn.import_arrow(pyarrow.parquet.read_table("events.parquet"), table="events", key="id")` |
| a Parquet file larger than memory | `conn.import_arrow(pyarrow.dataset.dataset("events.parquet").scanner().to_reader(), table="events")` |
| a Polars or pandas frame | `conn.import_arrow(frame, table="events")` |
| a DuckDB result | `conn.import_arrow(duckdb.sql("SELECT ...").to_arrow_table(), table="events")` |

A pandas frame whose index is not a plain range, such as one that was sorted, gives the index as a column named `__index_level_0__`: pass `frame.reset_index(drop=True)` to leave it out.

A new table takes its types from the Arrow schema, not from the values:

| Arrow type | Stored in a new table as |
|---|---|
| integers | `INTEGER` (an unsigned 64-bit value above the signed range is an error) |
| floats | `REAL` (`NaN` is `NULL`) |
| boolean | `BOOLEAN` |
| string, large string, string view, dictionary of strings | `TEXT` |
| binary of any kind | `BLOB` |
| date | `TEXT` in [the standard form](dates.md); `DATE` on a node or relationship |
| timestamp with a time zone | `TEXT` in UTC, as `2026-01-31T09:30:00+00:00`; a datetime on a node or relationship |
| timestamp without a time zone | the same without `+00:00`; a local datetime on a node or relationship |
| fixed-size list of `float32` | a vector: a `BLOB` of 32-bit floats, or of 16-bit ones where the column has an index of float16 vectors; a null or non-finite element is an error |
| null | `TEXT`, every value `NULL` |

A column of any other type (decimal, struct, variable-size list, time, duration, a list of `float64`) raises `ProgrammingError` with its name before anything is written: cast it, or leave it out. A null is `NULL`. A timestamp in nanoseconds is taken when it has whole microseconds. In a documents import each row is one JSON object of its columns, and a binary column is refused. An existing table keeps its declared types, as with a file, and a `BLOB` column takes strings as [a file's text](#load-a-csv-or-json-file): UTF-8 bytes, or a vector for a JSON array of numbers, so the key-value table loads from Parquet. A `float32` that goes into a `TEXT` column or a document is written with the shortest digits that read back as it (`0.1`, not `0.10000000149011612`), and a `NaN` is `NULL` in a `TEXT` column too. The vectors of a Cypher result come as fixed-size lists of `float32`, so they load back as vectors. A date or timestamp goes into an existing column as its text above, whatever the column is for, as an `INSERT` of it would, except into a column of bytes (`BLOB`, `BYTEA`, `BINARY`, `VARBINARY`), which refuses it ([dates](dates.md#the-first-comparison-is-refused)). Inside a transaction block, the code that produces the stream (a Python generator behind a `RecordBatchReader`) cannot use the same connection, and must not wait for another thread that does.

The stream can come from HumemDB itself, so this example needs no other library. It copies a result of one database into a table of another:

```python
source = humemdb.connect(":memory:")
source.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, kind TEXT, score REAL)")
source.executemany("INSERT INTO event VALUES (?, ?, ?)", [(1, "login", 0.5), (2, "logout", None)])

done = conn.import_arrow(source.execute("SELECT * FROM event"), table="event_copy", key="id")
print(done.rows, done.columns)
print(conn.execute("SELECT * FROM event_copy ORDER BY id").fetchall())
source.close()
```

```text
2 [('id', 'INTEGER'), ('kind', 'TEXT'), ('score', 'REAL')]
[(1, 'login', 0.5), (2, 'logout', None)]
```

## What the released version does

| | `0.11.0` (on PyPI) | added since `0.10.0` |
|---|---|---|
| Table, document, key-value, time series | everything above, [file and Arrow imports over HTTP](server.md#import-a-file) | [write transactions over a server connection](server.md#transactions-that-write) |
| Text search | FTS5 tables, `CREATE FULLTEXT INDEX` in Cypher, `fts_text`, [combined text and vector search in LangChain](langchain.md) | no change |
| Vector | `vector_from_json`, `vector_to_json`, Cypher `CREATE VECTOR INDEX`, filtered search, `vector_distance`, `CREATE VECTOR INDEX ... ON table(column)`, pgvector operators in SQL, an index of its own, a DiskANN graph that every write keeps current and that a search with a filter or over a join uses too, including float16 vectors, [LangChain vector store](langchain.md) and [CrewAI memory storage](crewai.md) | [`vector(N)` and `halfvec(N)` columns, and index codes of 1, 2, 4, or 8 bits](cypher.md#vector-storage-and-index-codes) |
| Graph | reads, `CREATE`, `MERGE`, `SET`, `DELETE`, schema statements, `length(path)`, `shortestPath()`, a graph with no declared tables (`open_graph=True`), `import_file` for nodes and relationships, date maths, `UNION`, list comprehensions, statements that go on after a write, and heavy reads on the DuckDB copy, [imports of nodes and relationships over HTTP](server.md#import-a-file) | whole paths as results, the APOC [functions](cypher.md#four-functions-of-apoc), [`apoc.algo.dijkstra`](cypher.md#minimum-total-cost), and [`apoc.meta.data`](cypher.md#the-schema-with-apocmetadata) |

The storage decisions behind it are in [storage per model](https://github.com/humemai/humemdb/blob/main/docs/research/storage-per-model.md), and the evidence for each is in [how others store each model](https://github.com/humemai/humemdb/blob/main/docs/research/storage-prior-art.md) and [the multi-model note](https://github.com/humemai/humemdb/blob/main/docs/research/multi-model-demand.md).
