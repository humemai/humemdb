# Unreleased

- With the `analytics` feature, plain reads of one table, such as `SELECT * FROM t` in a nightly export, no longer start the DuckDB copy or count towards it, and no longer catch it up ([#985](https://github.com/humemai/humemdb/issues/985)).
- Cypher: a statement can go on after it writes, as in `MERGE (a:person {name: 'a'}) WITH a MATCH (b:person {name: 'b'}) MERGE (a)-[:knows]->(b)`. A later part reads everything written before its `WITH`, the counters add up, and the statement stays one transaction. It replaces the narrower form that needed a `CREATE` with a literal key, so a generated key works too. A `WITH` there only passes rows on: aggregates, `ORDER BY`, `LIMIT`, `WHERE`, a `DELETE` before it, and a few values are still refused. ([going on after a write](docs/cypher.md#going-on-after-a-write), [#939](https://github.com/humemai/humemdb/issues/939)).
- With the `analytics` feature, one column with a collation, or with a name such as `collateral`, no longer keeps every read of the database off the DuckDB copy. Only a read that names a column with a collation other than `BINARY`, or includes it with `*`, stays on SQLite for that reason ([#959](https://github.com/humemai/humemdb/issues/959)).
- With the `analytics` feature, a temporary table with `AUTOINCREMENT` no longer keeps every read on SQLite after it is dropped ([#951](https://github.com/humemai/humemdb/issues/951)).
- Cypher: a range filter against arithmetic on literals and parameters, such as `m.created > $now - 86400`, now uses the index of the column, in `MATCH`, `OPTIONAL MATCH`, `SEARCH ... WHERE`, and on a property of the open graph (there a literal bound too). It read the whole table before. The comparison gives the same rows and errors. As with a bound that is a parameter, a row that the index leaves out is no longer tested by the other conditions, so one that would raise there (`10 / m.x > 1`) no longer does ([#900](https://github.com/humemai/humemdb/issues/900)).
- `conn.advise(statement)` (Rust `Database::advise`, command line `--advise`) says which index would serve a SQL or Cypher statement, as rows with the `CREATE INDEX` to run, or the statement written so that an index you already have serves it. It runs nothing and creates nothing: each suggestion is tried on a copy of the schema, and SQLite's plan there uses it ([which index is missing](docs/data-models.md#which-index-is-missing), [#901](https://github.com/humemai/humemdb/issues/901)).
- Cypher: date maths, so that a query can say "the last 7 days": `WHERE e.at > datetime() - duration('P7D')`, which searches the index of the column. `date()`, `datetime()`, `localdatetime()`, and `timestamp()` work in reads, a duration can be added to or taken from a date or datetime, `duration.between()`, `inMonths()`, `inDays()`, and `inSeconds()` give their parts, and a date has `.year`, `.month`, and `.day` ([dates](docs/dates.md), [#938](https://github.com/humemai/humemdb/issues/938)).
- Cypher: `UNION` and `UNION ALL` of reads, as one SQL statement on SQLite: each part has its own `MATCH`, `WITH`, `ORDER BY`, `SKIP`, and `LIMIT`, and the columns are matched by name, as in Neo4j ([how](docs/cypher.md#union-and-union-all)).
- `humemdb.connect(path, duckdb=False)`, and `Options::duckdb` in Rust, keep DuckDB off (added after 0.6.0): every read runs on SQLite, no copy is built, DuckDB is never started, and opening a file that has a copy (in Rust, with the `analytics` feature) drops its triggers and change log, so writes stop paying for it. DuckDB stays on by default ([limits](docs/limits.md#keeping-duckdb-off), [#984](https://github.com/humemai/humemdb/issues/984)).
- Cypher: `date(x)`, `datetime(x)`, and `localdatetime(x)` of a date or datetime work anywhere in a query, so that `WHERE date(e.at) = date()` asks for today's events. A comparison of `date(e.at)` with a date that does not depend on the row searches the index of the column. `.year`, `.month`, and `.day` also work on a value that is a date on some rows and a datetime on others, such as `coalesce(e.day, e.at)`, which failed with `malformed JSON` ([dates](docs/dates.md), [#966](https://github.com/humemai/humemdb/issues/966)).
- With the `analytics` feature, a read forced onto DuckDB (`query_on` with `Engine::DuckDb`) no longer waits about 5 s and then runs on SQLite when another thread of the same `Database` writes transaction after transaction. The copy's own writes now take the next turn after the write that runs ([#991](https://github.com/humemai/humemdb/issues/991)).
- Cypher: `RETURN` after a write of a node or relationship whose table holds a row with a null key is refused, naming the key. It returned that row's values as nulls. The refusals of a read after a write and of a `WITH` that reads the ends of a relationship now say what to write ([#988](https://github.com/humemai/humemdb/issues/988)).
- A transaction does less work at its start and end: `BEGIN IMMEDIATE`, `COMMIT`, and `ROLLBACK` are prepared once per connection, and in Python `commit()` and `rollback()` take the connection's lock once. In a `transaction()` block on a connection that had run Cypher, `SAVEPOINT humemdb_program` and `RELEASE humemdb_program` are now refused like every other transaction statement ([#713](https://github.com/humemai/humemdb/issues/713)).
- `advise` also suggests for a `main.` table under a temporary table of the same name, for a subquery in `HAVING`, `GROUP BY`, `ORDER BY`, `LIMIT`, or `VALUES`, and for SQL that starts with `EXPLAIN` or `CREATE` (a `PRAGMA` gives no rows), instead of an error about Cypher. For an indexed JSON field filtered through a subquery's column it says how to write the field, instead of suggesting a second index ([#993](https://github.com/humemai/humemdb/issues/993)).
- Cypher: a part of a date read out of a map (`{d: coalesce(e.day, e.at)}.d.year`) no longer fails with `malformed JSON`, `datetime()` and `localdatetime()` of a `date` property give null for a null instead of refusing the query, `date(x.d)` raises `TypeError` where a table holds `d` as a dynamic property with a number, and `date(e.at)` compared with a date whose duration has a computed unit searches the index ([#974](https://github.com/humemai/humemdb/issues/974)).
- Text from a person or a model can be searched without a syntax error: the SQL function `fts_text(text)`, as in `MATCH fts_text(?)`, and `humemdb.fts_text(text)` (Rust `humemdb::fts_text`) for the parameter of `db.index.fulltext.queryNodes` make an FTS5 query that finds the rows with any of the words ([how](docs/data-models.md#text-search)). The error of a search that fails for its text now names them ([#1007](https://github.com/humemai/humemdb/issues/1007)).
- Cypher: list comprehensions, `[x IN list WHERE predicate | projection]`, with both parts optional, in reads and in the values that a write sets ([how](docs/cypher.md#lists-comprehensions-and-list-predicates), [#939](https://github.com/humemai/humemdb/issues/939)). Two answers change with it: `any`, `all`, `none`, and `single` over a list parameter that is null give null (`all(x IN $l WHERE x IS NULL)` gave true), and a list inside a list parameter that holds booleans beside other values keeps them as booleans in `UNWIND`.
- With a progress check (`Options::progress`, and Ctrl-C in Python), a short statement outside a transaction that had run many times on a connection could be reported as interrupted after it had committed, so the change was stored. A kept statement now counts its steps from zero there ([#982](https://github.com/humemai/humemdb/pull/982)).
- Cypher: creating a node together with its relationship in one statement, as in `MATCH (t:topic {id: $t}) CREATE (:memory {id: $i, text: $s})-[:about]->(t)`, or two new nodes and their relationship, also for a list under `UNWIND $rows`, is now about as cheap as the same inserts in SQL. It took about 8 times the CPU instructions of SQL before ([#987](https://github.com/humemai/humemdb/issues/987)).
- Cypher: `duration.inDays(a, b)` of two datetimes written without `date()` now counts whole periods of 24 hours, as Neo4j does: it counted calendar days, which `duration.inDays(date(a), date(b))` still does. Date maths and the parts of a date need the standard form of a stored value: a value such as `2026-01-31 09:30:00` now raises an error where `duration.inDays` read it through `date()` before ([#938](https://github.com/humemai/humemdb/issues/938)).
- `import_file` and `import_arrow` load text into a `BLOB` column that has no vector index: a JSON array of numbers is a vector as before, and any other text is stored as its UTF-8 bytes, so the documented key-value table loads from CSV, JSON Lines, and Parquet. It was refused before. A text that itself looks like `[1,2]` becomes a vector. A column with a vector index takes vectors only ([#952](https://github.com/humemai/humemdb/issues/952)).
- `import_arrow`: a `float32` that goes into a `TEXT` column or a document is written as the shortest text that reads back as it (`0.1`), and a `NaN` into a `TEXT` column is `NULL`. A column declared `BYTEA`, `BINARY`, or `VARBINARY` now takes bytes, and in both imports it takes text as a `BLOB` column does: a number or text was stored there as such before, so if you imported into such a key column, convert it before you import again, or the old rows are not found and are added a second time: `UPDATE t SET k = CAST(k AS BLOB) WHERE typeof(k) <> 'blob'` ([#967](https://github.com/humemai/humemdb/issues/967)).
- Python: the Arrow export of a Cypher result gives a vector as a fixed-size list of `float32`, not as a string of JSON text, so `import_arrow` stores it as a vector again. Code that parsed that string now gets a list of numbers ([#967](https://github.com/humemai/humemdb/issues/967)).
- Cypher: a write that creates relationships for a long list and takes the general path, for example with a `RETURN` after it, no longer costs more for each row the longer the list is. Before, 10,000 rows of a node and its relationship read all 10,000 once for each new relationship ([#1005](https://github.com/humemai/humemdb/issues/1005)).
- Cypher: `vector(row.v, n, FLOAT32)` as a written value takes a `float32` array in a row of `UNWIND`. A `MERGE` that compares a bytes property with a key of a row now says what works (a parameter of its own), also for text ([#967](https://github.com/humemai/humemdb/issues/967)).
- Loading: a CSV `[1,0]` goes into a column with no declared type that has a vector index as a vector. `SET n.e = vector(row.v, n, FLOAT32)` takes the JSON text of a list, as `CREATE` does. Python: the Arrow export of a Cypher vector column with no vectors in it is `binary`, not `string`, so `import_arrow` makes a `BLOB` column for it. A key of a row that is written both to a bytes property and to a vector is refused with a message that says to use two keys ([#977](https://github.com/humemai/humemdb/issues/977)).
- Cypher: `CREATE` and `MERGE` of one relationship between two nodes that are matched by their keys, as in `MATCH (a:person {id: $i}), (b:person {id: $j}) CREATE (a)-[:knows]->(b)`, also for a list under `UNWIND`, are several times faster: each relationship is one `INSERT` (with `MERGE`, one query before it) instead of several statements over a temporary table. The answers, the counters, and the atomicity do not change. `ON MATCH SET`, a `SET` or `RETURN` after the write, a table with a trigger, and a relationship held by a foreign key take the same path as before ([#942](https://github.com/humemai/humemdb/issues/942)).
- Python: `conn.import_arrow(data, ...)` loads any object with the Arrow stream interface (a pyarrow table or reader, a Polars or pandas frame, a DuckDB result, and Parquet through them) with the targets, options, and transaction rules of `import_file`; the rows are read in Rust. pyarrow is not a dependency ([example](docs/data-models.md#load-arrow-data-pyarrow-polars-pandas-parquet), [#943](https://github.com/humemai/humemdb/issues/943)).
- A `float32` array (or `bytes`) under a key of the rows of `UNWIND $rows`, or of another map parameter, is now written to a vector or bytes property, as a parameter of its own already was. It was refused before ([#943](https://github.com/humemai/humemdb/issues/943)).
- Cypher: a statement that reads or compares bytes (or a float32 array) inside a list or a map parameter is now refused (`read.params`). Before, they arrived as a list of numbers: `UNWIND $rows AS r MATCH (n:doc {hash: r.hash})` found nothing and said nothing. Pass bytes that you match on as a parameter of their own, as in `{hash: $h}` ([#954](https://github.com/humemai/humemdb/issues/954)).
- Cypher: `EXISTS { pattern }` and `COUNT { pattern }`, each with an optional `WHERE`, in `WHERE`, `RETURN`, `WITH`, and `ORDER BY` ([how](docs/cypher.md#exists-and-count)). A pattern predicate next to an aggregation that reads a variable which is not a grouping key, as in `RETURN count(*) > 0 AND (p)-[:knows]->()`, is now an error, as in Neo4j: it took the value of one row of the group. In the open graph, a relationship type named only by a pattern in a property map or in the `WHERE` of a `CALL ... YIELD` is now read: such a pattern matched nothing ([#939](https://github.com/humemai/humemdb/issues/939)).

# Changes in 0.6.0

0.6.0 puts DuckDB inside the Python package. HumemDB may answer a heavy read from a DuckDB copy that it keeps beside your file, when it expects SQLite's answer and a real saving. You change nothing in your queries to get this, and SQLite still runs every write.

Read these before you upgrade:

- Without `ORDER BY`, the order of the rows is not fixed, and it can now change from one run of a statement to the next, because either engine may answer. A `GROUP BY` that came back sorted may not any more, and `LIMIT` with no `ORDER BY`, or with ties in it, may return other rows. Add an `ORDER BY` that decides the order wherever your program relies on it.
- The package is larger, HumemDB may write a second file (`<file>-duckdb`), and small writes cost a little more while that copy exists. A build from source, which a platform without a ready wheel needs, now takes a C++ compiler and minutes longer. [What it gains and costs](docs/limits.md#duckdb-in-the-python-package).
- To delete data for good, you also have to delete the copy ([how](docs/limits.md#what-a-write-costs-while-the-duckdb-copy-exists)).
- To go back to 0.5.2, the copy needs [a step of its own](docs/limits.md#a-file-with-a-copy-written-without-duckdb). A vector index that you trained or rebuilt yourself on 0.6.0 may need a rebuild there: the item on SQLite 3.55.0 says which.
- A file made by 0.5.2 opens with no migration, except for two kinds of vector index that you trained yourself. One of them needs its step before you upgrade: the item on SQLite 3.55.0 says which.
- If you trained an IVF vector index yourself, a filtered vector search in Cypher may return other rows: it is exact for more filters now, and may take longer. The item on `SEARCH ... WHERE` has the details.
- A Rust program that uses `rusqlite` beside HumemDB needs `rusqlite` 0.44.
- Some string escapes in Cypher now read as in Neo4j, and two forms are now syntax errors: `AS` with no name after it, and `count(DISTINCT)` with no argument. The item on the parser has the details.

## What changed

- The Python package now has DuckDB inside: a read that pays for it runs on a DuckDB copy that HumemDB keeps beside your file ([limits](docs/limits.md)). The package is about 4.6 to 6 times larger (18 to 26 MB per platform, up from 3.7 to 4.4 MB), and a build from source needs a C++ compiler and takes minutes longer. The copy adds triggers and a change log to your database file, which keep growing it if you go back to a build without DuckDB ([what to do](docs/limits.md#a-file-with-a-copy-written-without-duckdb)). Its `license` metadata now names the licences of what is compiled in ([#839](https://github.com/humemai/humemdb/issues/839)).
- On Linux and macOS, the DuckDB copy takes the database file's permissions into account: there is a copy only where a new file is readable by no one who cannot read the database. With the usual umask `022`, a database whose mode you narrowed, to `0600` for example, gets no copy: its reads run on SQLite with a reason that says so, and an existing copy is removed at the next read that would use it. A copy that is readable by more users than the database is removed and built again.
- A database in a folder with a `?` in its name gets no copy, and on Linux and macOS neither does one with a `\` anywhere in its path: every read stays on SQLite, with a reason that names the character ([#856](https://github.com/humemai/humemdb/issues/856)).
- `sum` and `avg` of a column written after the name of its source, as in `avg(f.importance)`, may now run on the DuckDB copy, so a grouped join that asks for them no longer stays on SQLite for that reason. The answers are SQLite's, as for a column written alone ([#857](https://github.com/humemai/humemdb/issues/857)).
- The bundled SQLite and its `vec1` move from 3.54.1 to 3.55.0, through `rusqlite` 0.44.0 and `libsqlite3-sys` 0.41.0, so a Rust program that also uses `rusqlite` needs 0.44. A file made by 0.5.2 opens with no migration, except for the two kinds of index below, and HumemDB's own indexes give the same answers. **Two kinds of `vec1` index that you trained yourself need a step from you.** (1) A cosine index with `quantizer:"bq"`, or with `quantizer:"pq"` and `wht:true`: 3.55.0 prepares these vectors in another order, so searches of an index built earlier return other rows until you rebuild it. For a table `v`: `INSERT INTO v(cmd, arg) SELECT 'rebuild', val FROM v_model`. If you go back to 0.5.2, run the same statement there for every such index that you trained or rebuilt on 0.6.0. (2) An index with both `quantizer:"opq"` and `wht:true`: 3.55.0 no longer supports that pair, and every search, write, and rebuild of the table fails with `vec1: model is corrupt`. Train it again without `wht` before you upgrade. After the upgrade, the vectors are still in the table `v_base` (`id`, `vector`): copy them into a table of your own, drop `v`, create it again, insert them, and train. Other changes that come with SQLite: a hexadecimal integer in JSON that is too large for 64 bits is read as a double (and `json()` writes it as one, where it wrote the digits or said `malformed JSON`), a query through views and subqueries nested more than 1,000 deep in total is refused, and a `PRAGMA mmap_size` that you set yourself can go up to 64 GiB (HumemDB itself keeps it at 0) ([#925](https://github.com/humemai/humemdb/issues/925)).
- Cypher: the parser, `decypher`, moves to 0.7.1. Two forms that were accepted are now syntax errors, as in Neo4j: `AS` with no name after it (`RETURN 1 AS`, `YIELD score AS`) and `DISTINCT` with no argument (`count(DISTINCT)`). The error for a relationship with a missing dash, as in `(a)->(b)`, has a new wording and still says how to write it. The value of a string literal can change: `\U` and the uppercase `\B`, `\F`, `\N`, `\R`, and `\T` are no longer escapes and stay as written, as in Neo4j, so `'a\Nb'` was `a`, a line break, `b` and is now the four characters `a\Nb`. A surrogate pair such as `'\uD83D\uDE00'` is now one character instead of an error. Data already stored is not rewritten: a value written with one of these escapes keeps the old characters, and the same literal no longer matches it (`MERGE` would then create a second node).
- Cypher: a vector search with a filter inside it (`SEARCH ... WHERE`) now ranks only the selected rows when the filter selects up to 100,000 rows; the limit was 1,000. On the flat index, which is what HumemDB builds, the rows returned do not change. If you trained an IVF index yourself, searches that select between 1,001 and 100,000 rows now rank the selected rows instead of the index: they are exact, may return other rows than before, and may take longer (not measured). `Options::with_search_scan_up_to` in Rust sets a lower limit; Python has no setting for it. A search that selects more rows than the limit now counts up to 100,001 of them, not 1,001, before it uses the index; that cost is not measured ([#160](https://github.com/humemai/humemdb/issues/160)).
- Python on Linux and macOS: a child of `os.fork()` could hang at its first `connect()` when another thread of the parent was inside the first `connect()` of the process at the fork. The module now runs that one-time set up when it is imported ([#866](https://github.com/humemai/humemdb/issues/866)).
- The package now carries the copyright notices and licence texts of the Rust standard library compiled into it, in `third-party-licenses/rust-std.txt` ([#860](https://github.com/humemai/humemdb/issues/860)).

## Fixed since 0.5.2 for the DuckDB copy

The package of 0.5.2 had no DuckDB, so the faults below reached you only if you built HumemDB from source with the `analytics` feature. What the items say about 0.6.0 holds for the package too.

- The DuckDB copy and its log got the mode that the umask gave them, whatever the database's was. The item on permissions above says what holds now. If your database is private and has an old copy, delete `<file>-duckdb` and the files whose names start with it, with every program that uses the database stopped.
- A `?` in the database's path no longer leaves the log of the DuckDB copy behind, which could make DuckDB refuse the next copy, or break its build. A database in a folder with a `?`, or on Linux and macOS with a `\` anywhere in its path, gets no copy: every read stays on SQLite, with a reason that names the character. DuckDB reads `\` as a separator between folders, so it could not build the copy there ([#856](https://github.com/humemai/humemdb/issues/856)).
- On macOS, a child of `os.fork()` could die with `SIGTRAP` at its first read on the DuckDB copy, when the thread that forked had waited for such a read before. HumemDB now waits in a way that a fork does not break ([#912](https://github.com/humemai/humemdb/issues/912)).
- A child of `os.fork()` could still hang, very rarely, when it used DuckDB: DuckDB makes two more of the values it keeps for the process while the first DuckDB copy is built, and a fork at that moment left them half made in the child. HumemDB now has DuckDB make them before the first copy, as it does with the others ([#935](https://github.com/humemai/humemdb/issues/935)).
- After a background build of the DuckDB copy failed, the change log stayed and every write kept paying for it. The next read that would use the copy now drops the log and the old copy, and the failure stays remembered: the build is tried again when the schema changes or a forced read runs. A failed first build is remembered too, and a build that only met a held write lock no longer counts as unused work ([#867](https://github.com/humemai/humemdb/issues/867)).
- More shapes of statement that could give another answer on the DuckDB copy than on SQLite now stay on SQLite: `ORDER BY` a result name that `*` gives too, an aggregate of an outer query's column, a column that is neither grouped nor inside an aggregate, an aggregate in `ORDER BY` alone, an outer join inside a subquery, a sum of integers that stands only in `ORDER BY`, and any `OFFSET` ([#651](https://github.com/humemai/humemdb/issues/651)).
- Plain reads of a handle that one thread uses no longer get slower after the DuckDB copy has been built, caught up, or dropped in the background. The copy's own thread counted as a second thread of the program, so every later read went to a reader connection, whose cache each commit empties ([#916](https://github.com/humemai/humemdb/issues/916)).
- A statement in which the same join stands twice could get a wrong answer from the DuckDB copy, without an error. The cause is an optimizer step of DuckDB (`common_subplan`), which the copy now runs without ([#929](https://github.com/humemai/humemdb/issues/929)).
- A read that SQLite ends after a few rows no longer goes to the DuckDB copy, where it took far longer: the newest rows by an index (`ORDER BY ts DESC LIMIT 10`), a short range, `max` and `min` of an indexed column, and any other read whose plan says only the most it can touch. SQLite gets such a read first, for at most a quarter of the time that DuckDB is expected to take, or 0.1 ms ([#947](https://github.com/humemai/humemdb/issues/947)).

# Changes in 0.5.2

0.5.2 makes two kinds of query much faster: graph patterns that close a cycle, such as a triangle count, and vector searches with a range filter. It also fixes hangs at `os.fork()` in Python. No code that ran on 0.5.1 has to change, and a file made by 0.5.1 opens with no migration.

A database made by an earlier release keeps its graph indexes until you ask for the new ones. The first item says how.

- The traversal indexes of an edge table now hold both endpoints, `(src, dst)` and `(dst, src)`, in place of one index on each. A pattern that closes a cycle, such as a triangle count, finds the closing edge by one search, and a hop reads the far node from the index. The indexes make the file larger and the load of edges slower. A database from 0.5 or earlier keeps its indexes and works as before; `conn.executescript(conn.property_graph().replace("CREATE PROPERTY GRAPH", "CREATE OR REPLACE PROPERTY GRAPH", 1))` makes the new ones, once per file ([#906](https://github.com/humemai/humemdb/issues/906)).
- Cypher: a range filter (`<`, `<=`, `>`, `>=`) inside `SEARCH ... WHERE` now uses the index of the filtered column, as `MATCH ... WHERE` does. It read the whole table before, so a filtered vector search cost the same whether 100 rows or all of them passed. A range with two bounds reads only the rows between them in either written order, and a range against a negative float literal uses the index too, both in `MATCH ... WHERE` as well. The answers do not change, except that whether a term such as `10 / m.w > 1` raises can depend on the indexes ([#882](https://github.com/humemai/humemdb/issues/882)).
- Cypher: a range filter (`<`, `<=`, `>`, `>=`) in the `WHERE` of an `OPTIONAL MATCH` now uses the index of the filtered column, as in a plain `MATCH`. It read the whole table before. The answers do not change ([#894](https://github.com/humemai/humemdb/issues/894)).
- Python: a child of `os.fork()` could open a file that the parent still held after `close()`, for example while a statement ran on another thread. It now gets `InterfaceError`, as for any file open at the fork ([#880](https://github.com/humemai/humemdb/issues/880)).
- Python: a program could hang for ever at `os.fork()` when a handler that it registered with `os.register_at_fork` before `import humemdb` used HumemDB, or when two threads forked at once. Both forks now go through ([#868](https://github.com/humemai/humemdb/issues/868)).
- A stop, such as Ctrl-C in Python, that came while a Cypher statement was compiled could be ignored, and later writes on the same connection could then be refused with `the table ... is not described to the compiler`. The statement now ends as interrupted, and the connection keeps working ([#844](https://github.com/humemai/humemdb/issues/844)).
- The package now carries the licence texts and copyright notices of the Rust crates compiled into it, in `third-party-licenses/rust-crates.txt` ([#855](https://github.com/humemai/humemdb/issues/855)).

## Only in a build with the `analytics` feature

The package on PyPI does not contain DuckDB, so nothing below changes it. These items matter if you build HumemDB from source with the `analytics` feature.

- The price of a build of the DuckDB copy, which decides when one starts and when a copy far behind is built again, now depends on the number of tables that the copy holds and on their rows and bytes of values. Indexes, search and vector tables, and free space in the file no longer count. A build of a table with wide rows starts later than before, and one beside a large search index sooner ([#877](https://github.com/humemai/humemdb/issues/877)).
- The DuckDB copy runs with at most 4 threads and 4 `async_threads` instead of one thread per core and many more beside them, and loads no community extension ([#839](https://github.com/humemai/humemdb/issues/839)).
- Two shapes of statement could give another answer on the DuckDB copy than on SQLite, with no error: `x IN name`, where `name` is a table (DuckDB read a column of that name, [#887](https://github.com/humemai/humemdb/issues/887)), and a BLOB in an expression such as `b || 'x'` ([#888](https://github.com/humemai/humemdb/issues/888)). Both run on SQLite now. The rule refuses more than the failing cases, so a statement with a blob parameter, or one that uses a BLOB column as anything but a plain result column, may no longer reach the copy.
- The DuckDB copy is no longer built for the first read that could use it. A build now starts when the time that reads could have saved on the copy adds up to more than the predicted time to build it, as a catch-up already did, so a small database that asks a grouped question once gets no second file and no triggers. A rebuild after a schema change or many writes waits the same way, and a read that alone saves more than a build costs still waits for it ([#861](https://github.com/humemai/humemdb/issues/861)).
- DuckDB's JSON extension is compiled in, so the copy has JSON functions such as `json_extract_string` again, with nothing downloaded or loaded. Which reads the router sends to the copy has not changed ([#872](https://github.com/humemai/humemdb/issues/872)).
- DuckDB no longer downloads or loads extensions by itself, and it opens no file but the copy and its temporary files ([#839](https://github.com/humemai/humemdb/issues/839)).
- One write after a background build or catch-up of the DuckDB copy could take much longer than any other (up to 0.9 s at 10,000,000 rows): it copied the whole write-ahead log that had grown while the copy was read back into the database file. The background thread now does most of that itself, with `PASSIVE` checkpoints, when it ends its read ([#846](https://github.com/humemai/humemdb/issues/846)). Durability does not change.
- One write after a large background build still took 0.2 s or more, because it cut the write-ahead log file back to 64 MiB. A `Database` that uses the copy no longer cuts it back while the copy is set up: it keeps its peak size until the last connection closes, unless you set `PRAGMA journal_size_limit` yourself, which stays on the writer. When the copy is given up, the file goes back to 64 MiB in steps of 128 MiB at most, one each time SQLite starts the log anew, so that no single write pays for the whole cut. The change log of the copy is also trimmed in small batches, so that other writes get in between ([#849](https://github.com/humemai/humemdb/issues/849)).
- A child of `os.fork()` could wait for ever when the parent was using DuckDB for the first time on another thread at the fork. HumemDB now warms DuckDB up once per process, and a fork waits for it ([#885](https://github.com/humemai/humemdb/issues/885)).
- The choice of what may run on the DuckDB copy is now made from the parsed statement and the type of each expression, not from a list of tokens ([#857](https://github.com/humemai/humemdb/issues/857)). More reads may use the copy: comparisons of columns whose names other tables give another type, of subqueries and of aggregates, result names that are also column names, and `sum`, `avg`, and `/` over what a subquery computes. It also closes two wrong answers on the copy ([#902](https://github.com/humemai/humemdb/issues/902)): a double-quoted string could be read as a result name or as a DuckDB function (`SELECT "user" FROM t` answered `duckdb`), and a view named like one of DuckDB's system views, such as `pg_tables`, was answered from DuckDB's catalog; and two more ([#904](https://github.com/humemai/humemdb/issues/904)): a column number in brackets in `ORDER BY`, such as `ORDER BY (+2)`, did not sort, and an `ON` condition that names a table joined later could read a column of the outer query. A build with the feature now contains the parser `sqlite3-parser`. A `RIGHT` or `FULL JOIN` after a comma in the same `FROM`, which could answer with more rows on the copy, now runs on SQLite.
- A package built with DuckDB now carries the licence texts of DuckDB and of the libraries inside it, in `third-party-licenses/duckdb` ([#839](https://github.com/humemai/humemdb/issues/839)). `docs/components.md` lists them and the crates the feature adds.

# Changes in 0.5.1

0.5.1 repairs backups. Upgrade if you make backups with `VACUUM INTO`.

- A `VACUUM INTO` backup of a database larger than the page cache (32 MiB) had wrong checksums on part of its pages, so HumemDB refused to read its own backup. Every release from 0.2.0 to 0.5.0 has this fault; the database itself was never affected. New backups are right ([#836](https://github.com/humemai/humemdb/issues/836), [#837](https://github.com/humemai/humemdb/pull/837)).
- A backup made before this release holds all its data: run `humemdb.repair_checksums(path)` on it, then open it.

Nothing else in the package changes, and no code that ran on 0.5.0 has to change.

# Changes in 0.5.0

0.5.0 adds `conn.import_file` (CSV, JSON, and JSON Lines into tables, documents, nodes, and relationships), `open_graph=True` for Cypher writes with names you have not declared (off by default), and `BEGIN`, `COMMIT`, and `ROLLBACK` as in `sqlite3`. `executemany` no longer holds all rows in memory.

Before you upgrade, these can break a caller:

- Cypher: some statements that changed or deleted the wrong rows, and some reads, now give Neo4j's answer or are refused (details below). If you ran such a statement on 0.4.1, check the rows it changed.
- `rollback()` with no transaction open raises `ProgrammingError`: open one with `execute("BEGIN")` or `with conn.transaction():`.
- A failing `executemany` inside a block now undoes all rows of that call: to keep earlier rows, insert them in their own call.
- Fixed faults around a replaced database file and a forked process: close every connection before you replace or delete the file, and before `os.fork()`.
- SQL text with a NUL character, and parameters nested more than 100 levels deep, are refused: remove the NUL, or pass deep data as JSON text.
- A search index is dropped with its table, and one that no longer fits its table is refused: run the `DROP INDEX` and `CREATE` statements that the message names.
- `cursor.lastrowid` is `None` unless that cursor inserted a row: read it from the cursor that ran the `INSERT`.
- Intel Macs get no ready package: stay on 0.4.1 (`uv add humemdb==0.4.1`) or build from source with a Rust compiler.

## Statements that gave wrong answers in 0.4.1 (#820)

Five kinds of Cypher statements ran without an error in 0.4.1 and changed or deleted rows that Neo4j would not touch. They now give Neo4j's answer, or are refused with a message that says how to write them. If one of them ran in your code on 0.4.1, check the rows it changed.

- `MATCH (p:Person) WHERE p.id < 3 WITH collect(p) AS keep MATCH (q:Person) WHERE NOT q IN keep DETACH DELETE q` deleted every person. A node or relationship was never found in a list that `collect()` made, nor equal to an element of `UNWIND keep`, `any(...)`, or `keep[0]`. It is the same node when its label and key are the same.
- `CASE WHEN p.age > 35 THEN 0 ELSE 'keep' END` took the type of its first branch, so `<> 'keep'` was true for every row and a `DETACH DELETE` behind it removed them all. A `CASE` now has the type of all its branches.
- `UNWIND $l AS r MATCH (p:Person {id: r.id}) DETACH DELETE p` with `{"id": "3"}` deleted person 3, and `{"id": true}` deleted person 1: a value read from a map was compared as SQLite compares it with the column. A text is not a number in Cypher, and a boolean is not a number. The same held for `$m.id`, `UNWIND [2, '3'] AS x MATCH (p {id: x})`, `CASE p.id WHEN $m.x`, `any(x IN $l WHERE p.id = x)`, `<`, and `>`.
- `UNWIND $l AS x CREATE (:City {name: 'new'})` with `l = None` made one city, and `size($l)` gave 0. A null list is no row, and its size is null.
- `NOT p.id IN $m.ids` where `ids` is missing deleted or changed every row. `x IN` a null list (a missing key, `split(null, ',')`, `labels()` of a null node, a literal `null`) is null, and an empty list is false.

## Reads that gave other answers than Neo4j in 0.4.1 (#821)

These Cypher reads ran without an error in 0.4.1 and gave a result that Neo4j does not give. They now give Neo4j's result, or are refused with a message that says how to write them.

- A value read from a map, a parameter, or a list lost its type in `RETURN`, `WITH`, `collect()`, `DISTINCT`, and comparisons: `true` came back as `1`, the text `'3'` equalled the number 3, and a list of two types was merged. Every operator now keeps the type.
- `[1, 2] = [1.0, 2]` and `{a: 1} = {a: 1.0}` were false; they are true, and a null element gives null.
- `'a' + true` did not give `'atrue'`; it does now. `true + 1`, `toString([1])`, `size(5)`, `head('x')`, and `abs([1])` ran; they are errors, as in Neo4j.
- `STARTS WITH` over a value that is no text gave a boolean; it gives null. Arithmetic, `sum()`, and `avg()` over a text or a boolean from a map or a list gave a number or a wrong total; they raise `TypeError`, as Neo4j does.
- `toInteger()` and `toFloat()` of a text read it as SQLite's `CAST` does, and `'12abc'` gave 0; they give what Neo4j gives (`'42.9'` is 42, `' 7 '` is 7, `'0x1A'` is 26, `'12abc'` is null). A text that is beyond the integers is a `TypeError`; `NaN` and the infinities are refused.
- `[9007199254740993] = [9007199254740992.0]` was true; it is false.
- `size('a\u0000b')` gave 1; it gives 3.
- `CASE` and `coalesce()` that give a node, `max(node)`, and `date(...).year` are refused instead of giving a key or a malformed result.

## Pull requests

The 58 pull requests merged from 2026-12-19T09:33:35+02:00 to `bdf09d5239c78d645dc43eae7ba1199f856c72ee`, from `git log --first-parent`, grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in [the milestones](https://github.com/humemai/humemdb/milestones) and [the state of the research](docs/README.md).

## Language (Cypher and SQL)

- Cypher: reads that differed from Neo4j now give its answer or are refused (#821) ([#831](https://github.com/humemai/humemdb/pull/831)), 2026-12-22
- Cypher: statements that deleted or changed the wrong rows now give Neo4j's answer (#820) ([#830](https://github.com/humemai/humemdb/pull/830)), 2026-12-22
- Cypher: say so when a relationship type is the name of a node table ([#828](https://github.com/humemai/humemdb/pull/828)), 2026-12-22
- A search index belongs to its table (#817) ([#826](https://github.com/humemai/humemdb/pull/826)), 2026-12-22
- Cypher: refuse a path that is too long before its SQL is built, and compile long paths faster ([#802](https://github.com/humemai/humemdb/pull/802)), 2026-12-20
- Cypher: MERGE on a key and MATCH ... SET by key are written directly (part of #575) ([#775](https://github.com/humemai/humemdb/pull/775)), 2026-12-19
- Open graph: booleans through WITH, rows written in SQL are read at once, no dead relationships after a DROP TABLE ([#767](https://github.com/humemai/humemdb/pull/767)), 2026-12-19
- Open graph: a relationship between a row of a declared table and an open node ([#766](https://github.com/humemai/humemdb/pull/766)), 2026-12-19
- Open graph: Cypher writes with names nobody declared (open_graph=True) ([#765](https://github.com/humemai/humemdb/pull/765)), 2026-12-19
- Cypher: insert the nodes of a simple CREATE directly, with today's steps as the fallback ([#758](https://github.com/humemai/humemdb/pull/758)), 2026-12-19

## DuckDB copy and routing (behind the analytics feature, not in the wheel)

- Routing: reads that answer differently on DuckDB, and the gaps of the test generator (#823) ([#824](https://github.com/humemai/humemdb/pull/824)), 2026-12-22
- Routing: one slow read of a lookup no longer starts a DuckDB copy ([#822](https://github.com/humemai/humemdb/pull/822)), 2026-12-22
- Routing: integer arithmetic that may overflow, times a constant, stays on SQLite (#810) ([#811](https://github.com/humemai/humemdb/pull/811)), 2026-12-21
- rebuild: write the staging file's mark under a private name and rename it, so a kill in between leaves nothing that the next build refuses (#787) ([#794](https://github.com/humemai/humemdb/pull/794)), 2026-12-20
- Automatic engine choice: stop logging for a copy that must be rebuilt, let a read wait for a rebuild it pays for, run a long graph read once ([#793](https://github.com/humemai/humemdb/pull/793)), 2026-12-20
- Stop the background copy of the tables before the database closes or the program ends ([#788](https://github.com/humemai/humemdb/pull/788)), 2026-12-20
- Document and measure what a write costs while the DuckDB copy exists ([#792](https://github.com/humemai/humemdb/pull/792)), 2026-12-20
- Routing test: decide on the estimate alone, so a busy machine cannot fail it ([#789](https://github.com/humemai/humemdb/pull/789)), 2026-12-19
- Give up the DuckDB copy when no read uses it, so that writes cost the same as SQLite again ([#786](https://github.com/humemai/humemdb/pull/786)), 2026-12-19
- Keep the choice of engine for a query longer when it comes out the same again ([#784](https://github.com/humemai/humemdb/pull/784)), 2026-12-19
- Do not refresh the DuckDB copy again and again when no read uses it ([#782](https://github.com/humemai/humemdb/pull/782)), 2026-12-19
- Keep the compiled programs across the analytical copy's setup (#780) ([#781](https://github.com/humemai/humemdb/pull/781)), 2026-12-19
- Analytical copy: delete the changed rows by range or through the appender (#759) ([#779](https://github.com/humemai/humemdb/pull/779)), 2026-12-19
- Routing: an integer sum that DuckDB may skip stays on SQLite ([#773](https://github.com/humemai/humemdb/pull/773)), 2026-12-19
- Routing: a read no longer waits for a DuckDB catch-up it does not repay, and real read times correct the estimate ([#769](https://github.com/humemai/humemdb/pull/769)), 2026-12-19
- DuckDB reads: a REAL with no value is NULL, and a sum times a constant stays on SQLite ([#744](https://github.com/humemai/humemdb/pull/744)), 2026-12-19
- The engine-choice tests record memory, and their SQLite side is SQLite alone ([#745](https://github.com/humemai/humemdb/pull/745)), 2026-12-19
- A text with no semicolon is not counted in a new DuckDB database (Part of #695) ([#743](https://github.com/humemai/humemdb/pull/743)), 2026-12-19
- Engine choice: read the copy's state and the schema facts with statements that stay prepared ([#742](https://github.com/humemai/humemdb/pull/742)), 2026-12-19

## Safety

- A connection keeps the file it was opened with; fork, nesting and NUL limits (#816) ([#825](https://github.com/humemai/humemdb/pull/825)), 2026-12-22
- Crash test: cut a half-written line off the side log before appending ([#799](https://github.com/humemai/humemdb/pull/799)), 2026-12-20
- Crash tests: the upper limit of a lock wait leaves room for a runner that oversleeps (#763) ([#764](https://github.com/humemai/humemdb/pull/764)), 2026-12-19
- Page checksums: the same bytes, about 2.7 times faster (Part of #713) ([#749](https://github.com/humemai/humemdb/pull/749)), 2026-12-19

## Speed

- Delete a node by its key in one statement when nothing refers to it ([#785](https://github.com/humemai/humemdb/pull/785)), 2026-12-19
- Batch MERGE and CREATE of new nodes into a table that other tables refer to (part of #575) ([#776](https://github.com/humemai/humemdb/pull/776)), 2026-12-19

## Python and install

- Python package and command line: nine smaller faults (#819) ([#829](https://github.com/humemai/humemdb/pull/829)), 2026-12-22
- Import: a missing JSON key is not null, numbers keep the file's text, BOM and interrupt in every pass, quoted names (#818) ([#827](https://github.com/humemai/humemdb/pull/827)), 2026-12-22
- Import: notice edited files, cap huge JSON elements, allow spaces in labels, keep huge integers and key order ([#790](https://github.com/humemai/humemdb/pull/790)), 2026-12-19
- Import a CSV, JSON Lines, or JSON file into a table, documents, nodes, or relationships ([#772](https://github.com/humemai/humemdb/pull/772)), 2026-12-19
- Python: execute("BEGIN") opens a transaction that COMMIT, ROLLBACK, commit(), or rollback() ends ([#760](https://github.com/humemai/humemdb/pull/760)), 2026-12-19
- Python: executemany inserts in chunks, so memory does not grow with the rows ([#757](https://github.com/humemai/humemdb/pull/757)), 2026-12-19
- Packaging: no wheel for Intel Macs from 0.5.0 on (#755) ([#756](https://github.com/humemai/humemdb/pull/756)), 2026-12-19

## Research and benchmark kits

- Overhead kit: allow up to 1 percent of throttled time, and choose the cores ([#778](https://github.com/humemai/humemdb/pull/778)), 2026-12-19
- diff-soak kit: one build log per claim, so that two claims that start together do not stop each other (#651) ([#774](https://github.com/humemai/humemdb/pull/774)), 2026-12-19
- Study: how to load a file fast (one insert per row, full-text index after the load, existing indexes kept) ([#770](https://github.com/humemai/humemdb/pull/770)), 2026-12-19
- differential-soak: build the shadow run with the failpoints feature that direct_create needs ([#761](https://github.com/humemai/humemdb/pull/761)), 2026-12-19

## CI and dependencies

- Build(deps): Bump cc from 1.14.0 to 1.15.0, with docs/components.md regenerated ([#815](https://github.com/humemai/humemdb/pull/815)), 2026-12-22
- Build(deps): Bump taiki-e/install-action from 2.91.4 to 2.91.5 ([#814](https://github.com/humemai/humemdb/pull/814)), 2026-12-22
- Build(deps): Bump mkdocs-material in /docs-site in the docs-build group ([#805](https://github.com/humemai/humemdb/pull/805)), 2026-12-21
- Build(deps): Bump taiki-e/install-action from 2.91.2 to 2.91.4 ([#804](https://github.com/humemai/humemdb/pull/804)), 2026-12-21
- Fix flaky routing test: a read that waited for a rebuild that gave up on a lock ([#809](https://github.com/humemai/humemdb/pull/809)), 2026-12-21
- CI: keep the analytics checks inside the fast tier (shared cache, scheduled refresh) ([#807](https://github.com/humemai/humemdb/pull/807)), 2026-12-21
- conformance: number recorded nodes by content, so conformance-neo4j stops failing at random ([#801](https://github.com/humemai/humemdb/pull/801)), 2026-12-20
- deploy-docs: the docs release asks for no approval ([#798](https://github.com/humemai/humemdb/pull/798)), 2026-12-20

## Docs and notes

- Remove the literature reviews from the public tree (related work, credibility check); kept privately. Closes #812 ([#813](https://github.com/humemai/humemdb/pull/813)), 2026-12-21
- Docs: one page of related work, with a section per part of HumemDB ([#795](https://github.com/humemai/humemdb/pull/795)), 2026-12-20
- Docs: load CSV and JSON files today, and the decisions on import and undeclared names ([#753](https://github.com/humemai/humemdb/pull/753)), 2026-12-19
- Docs: publish the docs of releases only ([#747](https://github.com/humemai/humemdb/pull/747)), 2026-12-19
