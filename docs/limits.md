# Limits

## Status

- HumemDB is an early release. The Python and Rust APIs are unstable and will change.
- The Python package is on PyPI as `humemdb` `0.13.0` ([install](install.md)). There is no crate on crates.io: [build the Rust crates from source](install.md#rust).
- SQLite runs every write and is the source of truth. From 0.6 the Python package has DuckDB inside (the `analytics` feature): a read runs on a DuckDB copy only when HumemDB expects SQLite's answer from it and a saving that is larger than the wait for the copy to catch up, and every other read runs on SQLite. A Rust build has DuckDB only with the feature, off by default. [What that was measured to gain and cost](#duckdb-in-the-python-package).
- The DuckDB of the copy installs and loads no extension and reaches no network and no file but the copy and its temporary files, so a function that needs an extension is an error there, and such a read runs on SQLite ([#839](https://github.com/humemai/humemdb/issues/839)). DuckDB's JSON functions are compiled in, so they are there; the router still sends no read with a JSON function or a `->` or `->>` to the copy.
- The DuckDB of the copy runs with at most 4 threads (fewer on a machine with fewer cores) and 4 `async_threads`, and HumemDB sets no memory limit unless you give one ([`duckdb_memory`](call-limits.md#duckdbs-memory), added in 0.9.0), so DuckDB's own holds (80% of the memory it sees) ([#839](https://github.com/humemai/humemdb/issues/839)).
- On Linux and macOS, there is a DuckDB copy only where a new file is readable by no one who cannot read the database file: DuckDB creates its files with what the umask leaves, again after each checkpoint. With umask `022`, a database at `0600`, `0640`, or `0660` has no copy, and its reads run on SQLite; umask `027` keeps the copy of a `0640` database when new files get the database's group, and `077` that of any database. A private copy that a program with a narrower umask made is left in place by a program that may not use it, and every write keeps adding to the change log until the first program catches the copy up, or until you [remove both](#a-file-with-a-copy-written-without-duckdb). POSIX ACLs are not read, as SQLite does not for its own files. On Windows the copy takes the rights of its folder, as SQLite's files do.

## DuckDB in the Python package

Until 0.6, DuckDB stayed out of the published package until routed answers equalled SQLite's and an agent-memory scenario showed that routing pays for itself ([#651](https://github.com/humemai/humemdb/issues/651), now closed). The bar was changed on purpose: from 0.6 DuckDB is in the package and on by default, although the router does not yet take all of the possible gain.

What was measured: [run 1 of the agent-memory scenario](https://github.com/humemai/humemdb/blob/main/bench/route-scenario/results/2026-12-24/README.md), commit `83cb37df`, one run of each cell on one machine, with 1,000,000 and 10,000,000 rows. No arm gave a wrong answer. The time of the heavy reads with routing, divided by SQLite's (below 1 is faster), over the two mixed traces and both sizes:

| Data | Routed / SQLite |
|---|---:|
| tables | 0.10 to 0.29 |
| time series in a rowid table | 0.02 to 0.16 |
| graph | 0.04 to 0.13 |

What gains nothing:

- Document reads that call `json_extract` stay on SQLite. Every document read of the routed runs ran on SQLite, so routing gained nothing on them.
- `WITHOUT ROWID` tables are not in the copy, so reads of them stay on SQLite and gain nothing.
- A read that names a column declared with a collation other than `BINARY` (`NOCASE`, `RTRIM`, or one of your own) stays on SQLite, and so does a `*` that includes such a column. So does a read with `COLLATE` written in it. Reads of other columns and other tables can use the copy. An index with a collation of its own changes nothing here. In 0.6.0, any schema text that holds `collate`, such as a collated column or index or a table named `collateral`, keeps every read on SQLite.
- In the trace of time series alone, the router gave the copy up, and at 10,000,000 rows it answered every heavy read on SQLite.

Which reads may use the copy is decided from the parsed statement, with the types of the declared columns. What is not shown to give SQLite's answer runs on SQLite. From 0.7.0 these may use the copy too (in 0.6.0 each keeps the read on SQLite):

| What | Only when |
|---|---|
| `sum`, `avg` of an expression | it is an INTEGER or a REAL, without `DISTINCT` |
| `a / b` with a REAL | both are numbers |
| `round(x)`, `round(x, n)` | `x` is a number and `n` a written integer |
| `CASE`, `coalesce`, `ifnull` | the branches have one type; in `sum` and `avg` a written `0` may stand beside REALs, and a `sum` whose rows were all `0` or NULL, with a `0` among them, runs on SQLite, where it is the INTEGER 0 |
| `LIKE`, `NOT LIKE` | a TEXT column against a written pattern, without `ESCAPE` |
| `substr` | a TEXT column, a written start of 1 or more and length |
| `strftime`, `date`, `julianday` | from 0.14.0 for `date`, `julianday`, and `'unixepoch'`. The time is a TEXT column (or, from 0.14.0, a written date) that holds `YYYY-MM-DD`, with or without `HH:MM[:SS]` or `THH:MM[:SS]`, or an INTEGER column with `'unixepoch'` and seconds of the years 1 to 9999. Any other value in a row sends the read to SQLite, among them a fraction of a second, a time zone, `'now'`, and a day that its month lacks. No other modifier. `strftime` takes `'%Y'`, `'%m'`, `'%d'`, `'%Y-%m'`, or `'%Y-%m-%d'` |
| `group_concat`, `string_agg` | from 0.14.0: a TEXT or INTEGER value, a written separator, and an `ORDER BY` inside it, as in `group_concat(name, ', ' ORDER BY id)`, as a result column of the outer `SELECT` (alone or first in `coalesce`) that has no `HAVING` and no `LIMIT`; two rows of a group that tie in it with different values send the read to SQLite, as does a text of 128 MiB or more, or a row whose sort keys, value, and separator come near that together. Without that `ORDER BY`, with `DISTINCT`, of a REAL, with `OVER`, or anywhere else in a statement, the read runs on SQLite |
| `sum` of a condition, or of a `CASE` whose results are `0`, `1`, or NULL | from 0.14.0, as in `sum(score > 5)`. Such a sum cannot overflow, so what is refused below for sums of integers does not hold for it. A window sum of such a `CASE` below the outer `SELECT` is still refused |
| `CAST` | to INTEGER or REAL from a number, to TEXT from an INTEGER or a TEXT, and to INTEGER from `strftime` |
| `FILTER (WHERE ...)` behind `count`, `sum`, `avg`, `min`, `max` | the condition is one that `WHERE` may use, without a subquery |
| `row_number`, `rank`, `dense_rank`, `lag`, `lead` with `OVER` | there is an `ORDER BY` in `OVER`; `lag` and `lead` take a written integer offset and a written default of the value's type |
| `count`, `sum`, `avg`, `min`, `max` with `OVER` | no frame, or a `ROWS` or `RANGE` frame from `UNBOUNDED PRECEDING` to `CURRENT ROW` or `UNBOUNDED FOLLOWING`, without `EXCLUDE` |
| `WITH` | not recursive; each table of it is read somewhere, by none but the parts after it; its body names no column of a `SELECT` around it |
| `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT` | each column has the same type in every part (or is NULL in some), `ORDER BY` names a column number or a column of the first part, and the compound `SELECT` is not inside `IN`, `EXISTS`, or a scalar subquery |

Where the order of tied rows decides the answer (`row_number`, `lag`, `lead`, and a running `ROWS` frame), a read in which two rows of a partition tie in the `ORDER BY` of `OVER` runs on SQLite; add a key, such as `ORDER BY created, id`, to let it use the copy. These run on SQLite too: a constant, a parameter, a subquery, or a sum of integers inside `OVER`, a named window (`WINDOW`), a `LIMIT` without `ORDER BY` in a statement with a window function or a compound `SELECT`, a sum of integers inside a table of `WITH` or a part of a compound `SELECT`, and every other window function, such as `first_value` or `ntile`. Also on SQLite: a `min`, `max`, grouping, `DISTINCT`, `UNION`, `INTERSECT`, `EXCEPT`, or `ORDER BY` over a `REAL` whose result holds a zero `REAL`, when a `-0.0` may be there, since which of `0.0` and `-0.0` SQLite returns follows from the order of its scan. It may be there when the DuckDB copy has taken one (or a nonzero `REAL` below about 3e-151 in magnitude) since it was built, or when the statement uses `*` or `/` on a `REAL`, `round`, a written `-0.0`, or more than four `avg`s.

A text that holds a NUL character sends a `LIKE` or `substr` read of it to SQLite, and while `PRAGMA case_sensitive_like` is on every `LIKE` read of that handle runs on SQLite. While `PRAGMA reverse_unordered_selects` is on, every read of the handle runs on SQLite.

What it costs:

- Package size: the five wheels are 18.4 to 25.5 MB, against 3.7 to 4.4 MB for 0.5.2 (1 MB is 1,000,000 bytes). A build from source needs a C++ compiler and takes minutes longer.
- Memory: the peak of the benchmark process was 153 to 198 MiB at 1M rows, against 70 to 74 MiB on SQLite alone, and 298 to 487 MiB at 10M rows, against 146 to 176 MiB on SQLite alone. The copy's file, `<file>-duckdb` beside the database file, took 19 to 118 MiB where it was kept. The database file itself can grow too: in the trace of time series alone it was 193 MiB against 137 MiB on SQLite alone at 1M rows, and 1350 MiB against 1294 MiB at 10M.
- Small writes: in 5 of the 6 combinations of trace and size, the median write of 1 to 8 rows was 7 to 17 µs slower with routing than on SQLite alone.
- Lookups: the p99 of the slowest kind of lookup, in the held-out trace at 1,000,000 rows, was 165 µs against 117 µs on SQLite alone, 1.41 times, where the mark was 1.1.

To keep it off, open with [`duckdb=False`](#keeping-duckdb-off) (from 0.7.0). The environment variable `HUMEMDB_SHADOW=1` is for HumemDB's own tests: every SQL read that can run on both engines then does, and an answer that differs is an error. A database in memory has no copy, so its reads run on SQLite. The same holds for a database in a folder with a `?` in its name, and on Linux and macOS for one with a `\` anywhere in its path ([#856](https://github.com/humemai/humemdb/issues/856)).

### Keeping DuckDB off

`humemdb.connect("app.db", duckdb=False)`, or `Options::default().with_duckdb(false)` in Rust, from 0.7.0. Every read runs on SQLite, no copy is built, no trigger or log table is added, and DuckDB is never started (`HUMEMDB_SHADOW=1` then does nothing). A second `connect()` to a file that is open in the process must give the same value or leave it out.

With the Python package, or a Rust build with the `analytics` feature (one without it has no DuckDB and leaves the triggers alone), opening a file that has a copy from an earlier connection drops the copy's triggers and change log, so writes stop paying for it. The file `<file>-duckdb` is left where it is, since only DuckDB can check that it is HumemDB's: it is out of date from then on, it still holds the old rows, and you can delete it, with every other file whose name starts with that, once no program has the database open. Its permissions are not looked at either: if you narrow who can read the database, delete the copy yourself. A later open with DuckDB on builds it anew when a read pays for that.

This setting belongs to the connection, not to the file. A program that has the same file open with DuckDB on keeps giving right answers, but it may add the triggers and the log again when its reads pay for a copy, and writes through your connection then pay for them, and the log grows, until the next open with `duckdb=False` or until that program trims it. The open also leaves them in place, without an error, while another connection or program is building the copy, if the copy's lock file cannot be opened, or if SQLite's write lock cannot be taken within the busy timeout. It does not try again until the next such open.

## How HumemDB picks the engine

You never name an engine. For each read, HumemDB asks three questions, and SQLite answers whenever one of them says no.

1. **Is the answer sure to be SQLite's?** HumemDB reads the statement and sends it to DuckDB only when every part has a rule that keeps SQLite's meaning. A part without a rule costs speed, never a wrong answer. The order of the rows is part of the answer only where `ORDER BY` decides it: without one, or among ties, the two engines may return the rows in another order, and a `LIMIT` may then keep other rows. Reads inside a transaction block, of a database in memory, of a `WITHOUT ROWID` table, and with a JSON function always run on SQLite. So does every read on a connection while it has a temporary table, view, trigger, or index, or an attached database, reads of your ordinary tables too: after one `CREATE TEMP TABLE`, heavy reads stay on SQLite until you drop it. In 0.6.0, a temporary table with `AUTOINCREMENT` keeps them there even after it is dropped. A Cypher read is considered for DuckDB only when it aggregates or joins three tables or more. Even then some stay on SQLite, for example one that compares a node's one-column key with a value for equality (`{id: 1}`, `p.id = $id`), returns a whole node or relationship, or uses `collect()`, `UNWIND`, `LIMIT $n`, `shortestPath()`, a search call, a variable-length path of more than one possible length, or a pattern that can match in more than one way, such as an undirected relationship between two nodes of one label.
2. **Is DuckDB faster?** HumemDB estimates both times from SQLite's own query plan. DuckDB has a fixed cost of about 0.5 ms and then scans the whole table quickly. SQLite starts at once and pays more for each row. So a lookup that finds a few rows by a key or an index stays on SQLite, and a grouped read of a whole table goes to DuckDB from about a thousand rows, unless an index holds every column it needs, which SQLite reads quickly by itself. A read that may end after a few rows, such as the newest ten by an index, runs on SQLite first, for at most a quarter of the time that DuckDB is expected to take, or 0.1 ms if that is longer, and goes to DuckDB when it has not ended by then. The times that a statement really took correct the estimate. One slow run alone does not move a lookup away from SQLite.
3. **Is the copy ready?** With changes waiting, a read runs on DuckDB only when it saves more time than the copy needs to catch up. Otherwise SQLite answers, and HumemDB adds up the time that DuckDB would have saved. When the sum passes the price of building the copy or of catching it up, that work starts in the background. A read that alone saves more than a build costs waits for the build. When a build or a catch-up was not used enough to pay for itself, the next one has to earn more first. A plain read of one table (`*` or plain columns, with no `WHERE`, `GROUP BY`, `ORDER BY`, join, `DISTINCT`, or aggregate) has little to gain: it starts no build or catch-up and adds nothing to that sum. When it reads every column (`*`), it always runs on SQLite, which hands out whole rows 1.4 to 2.4 times as fast. When it leaves a column out, it uses the copy only when other reads have paid for one with nothing left to catch up (from 0.7.0, [#985](https://github.com/humemai/humemdb/issues/985)). After a read that the copy answered, HumemDB also keeps the copy current without being asked: each time 10,000 rows have changed (one row in a thousand of the copy, when that is more), the background thread applies them, so that the next read does not wait for them. One read pays for at most 64 such catch-ups, so with no read after them the work stops. It counts the writes of the same `Database` or connection only, and it leaves a backlog of more than 20 times that size to the read that needs it. The same thread then trims the change log, and no read waits for that. When another write holds the write lock for more than 100 ms, the rest of the trim is left for later, so the change log, and with it the database file, of a busy writer can be larger than before. A read that catches the copy up itself trims the log too, and waits 10 ms at most for that lock.

So a program that asks one grouped question about one table gets no copy, and one that asks it again and again gets one, when the table is large enough for DuckDB to win.

To see which engine answered, read `cursor.engine` after a SQL statement or `result.engine` after `conn.cypher()` (Python, from 0.7.0): `"sqlite"` or `"duckdb"`. It says what that run did, so the same statement can say one now and the other later. A write says `"sqlite"`, and so does a read that was tried on DuckDB and answered by SQLite. `cursor.engine` is `None` before the first statement. In Rust, `query_routed` says the engine and why.

## What a write costs while the DuckDB copy exists

This applies to the Python package and to a Rust build with the `analytics` feature. A Rust build without it makes no copy, and on a file that never had one a write costs what it costs in SQLite. A file that already has one keeps its triggers: see [below](#a-file-with-a-copy-written-without-duckdb).

The copy is the file `<file>-duckdb` beside the database file, and it holds a copy of the rows of your tables. A row that you delete can stay in it until the copy catches up or is built anew, and its bytes can stay in the file even after that, until the file is deleted. To erase data, close every program that has the database open, then delete the database, its `<file>-wal`, `<file>-shm`, and `<file>-journal` if they exist, and `<file>-duckdb` with every other file whose name starts with that. To remove only the copy, close every program that has the database open and delete those files; HumemDB builds a new copy when one pays.

While a DuckDB copy exists, every write to a table that the copy holds also records which rows it changed (the copy leaves out `WITHOUT ROWID` tables): three triggers per table (insert, update, delete) write the changed row's id to a log in the same transaction, so that the copy can catch up. This costs every write a few microseconds, whether or not any read uses the copy. A write that changes many rows pays for each row. When the copy is not used, HumemDB gives it up: after three background refreshes in a row that no read repaid, the next one drops the triggers and the log in one transaction and then deletes the copy's file, and writes cost what they cost on SQLite alone again. The triggers, the log, and the old copy also go when a read finds the copy so far behind that it must be built anew and does not pay for that yet, also when reads used the copy until then. After a build of the copy failed, the next read that would use the copy drops them and the old copy too; the build is not tried again until the schema changes or a forced read runs (a file at the path of the copy that is not HumemDB's is the exception: the triggers stay until it is moved). They stay while another program is building the copy. Apart from an open with [`duckdb=False`](#keeping-duckdb-off), only a read can decide this: when the reads stop, the triggers stay and every write keeps paying for them. The copy is made, the first time and again, only when the time that reads could have saved on it adds up to more than the predicted time to build it, so one grouped read of a small table makes no copy. A single read that saves more than building it waits for the build, and then DuckDB answers it. The wait has a limit: when the build takes much longer than predicted, or another thread holds the write lock, SQLite answers the read.

| Median time of one write transaction | SQLite alone | Copy present | Copy given up |
|---|---:|---:|---:|
| Reads use the copy | 22.2 µs | 32.0 µs | not reached |
| No read uses the copy | 44.2 µs | 54.8 µs | 47.8 µs |

Measured with `bench/route-scenario` at `fbd6ca72`, 1,000,000 rows, medians of 3 runs. The copy was given up at about 577,000 rows, and writes into a larger table cost a little more on SQLite too: over the same last part of the run, the median is 47.5 µs on SQLite alone and 47.7 µs after the give-up.

### A file with a copy, written without DuckDB

The triggers and the log are part of the database file. HumemDB 0.5.2 or earlier, a Rust build without the feature, and any other program that writes the file keep adding to the log, and those builds never trim it or drop the triggers, so the file grows and every write keeps paying. No change is lost: the next time HumemDB 0.6.0 or later catches the copy up, it applies the log and trims it, or it builds the copy anew. Only a read that uses the copy, or that finds it too far behind, does that; opening the file and writing to it does not, except an open with [`duckdb=False`](#keeping-duckdb-off), which drops the triggers and the log.

To go back to a build without DuckDB for good, stop every program that uses DuckDB on the file, then drop the triggers and the two tables through HumemDB, in one transaction (another SQLite program would [break the checksums](#writing-a-humemdb-file-with-another-sqlite-program)). With the Python package from 0.7.0, or a Rust build with the feature, opening with [`duckdb=False`](#keeping-duckdb-off) does this; the steps below are for the others.

```python
import humemdb

conn = humemdb.connect("app.db")
triggers = conn.execute("SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name GLOB 'humemdb_analytics_*'").fetchall()
with conn.transaction():
    for (name,) in triggers:
        conn.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
    conn.execute("DROP TABLE IF EXISTS humemdb_analytics_log")
    conn.execute("DROP TABLE IF EXISTS humemdb_analytics_state")
conn.close()
```

Then delete `<file>-duckdb` and the files whose names start with it.

## SQL

- HumemDB's SQL is SQLite's SQL, plus a few extras that SQLite does not have: [`vector_distance` and pgvector's operators and index statement](cypher.md#pgvector-operators). An extra never changes what an SQLite statement means.
- When PostgreSQL or DuckDB gives the same text another meaning, HumemDB gives SQLite's answer:

    | Statement | HumemDB | DuckDB |
    |---|---|---|
    | `SELECT 5 / 2` | `2` (write `5 / 2.0` for `2.5`) | `2.5` |
    | `SELECT 'Abc' LIKE 'abc'` | true, the case of ASCII letters is ignored | false |

- DuckDB's `ANTI JOIN`, `SEMI JOIN`, `ASOF JOIN`, and `POSITIONAL JOIN` are not supported. Release 0.4.0 can return wrong rows for them without an error, and 0.4.1 and later refuse them with an error that names the form to write: SQLite reads `trade ANTI JOIN price` as a plain join of a table named `anti` ([#696](https://github.com/humemai/humemdb/issues/696)). Write `NOT EXISTS`, `EXISTS`, the [as-of subquery](data-models.md#time-series), or a join on `row_number()`.

## Cypher

- Reads, search, schema commands, `CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`MERGE` of a node](cypher.md#merge-of-a-node) and [of a relationship](cypher.md#merge-of-a-relationship), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete). [Every other write is refused](cypher.md#what-is-refused): write with SQL.
- A variable-length pattern [without an upper bound](cypher.md#paths-without-an-upper-bound) lists every path that uses no relationship twice, so on a graph with many cycles give an upper bound. `shortestPath()`, and `min(length(path))` over a directed path between new ends, [search instead](cypher.md#path-length-and-shortestpath) and need none.
- A statement is at most 65,536 bytes, 128 clauses, and 64 relationship patterns (hops). A longer chain costs the compiler more than its length: 300 hops took 0.9 s and 290 MB, and 3,000 hops about 13 GB. The error names the limit (`Limits::max_hops`, `Limits::max_clauses`, `Limits::max_bytes`) and asks for several statements.
- SQL names a compared or computed value several times. A statement that nests comparisons, arithmetic, `IN`, `size()`, or `any()` over values of maps and JSON around each other multiplies its SQL at each level, and past a fixed size it is refused as `read.expression_size`. Compute the inner value in a `WITH` first.
- A `MATCH` is expanded into one branch for each way it can match: each length of a variable-length path with an upper bound and each combination of relationship types, directions, and tables. More than 64 branches are refused, so [a large upper bound](cypher.md#what-is-refused) is refused too. A path that needs more than SQLite's 64 joined tables is refused as well; 31 hops always fit.
- A node pattern that stands alone in a `MATCH`, with no name, no property, and no relationship, as `(:Genre)` in `MATCH (g:Genre), (:Genre) RETURN g.name`, only repeats every row once for each row of its table. Under `RETURN DISTINCT` or `WITH DISTINCT` with no aggregate, it is a test that its table has a row, and no product is built. Otherwise the rows are counted before the statement runs, over all the `MATCH` clauses of the statement together (`MATCH (:Genre) MATCH (:Genre) ...` counts as `MATCH (:Genre), (:Genre), ...`), and a statement whose such patterns would repeat each row more than 1,000,000 times (`MAX_UNREAD_PRODUCT`) is refused as `read.match.unread_product`: 19 of them over a table of 3 rows were 1.2 billion repeats and over a minute of work. The error asks you to delete the patterns, to write `DISTINCT`, or to name a pattern and connect it. A pattern that is named, has a property, or is read keeps its product, as in Neo4j.
- Point values are not supported.

- A label, relationship type, or property must be declared before a write uses it ([declare a graph](mapping.md)). In the plain cases the refusal gives the statements to run, and otherwise it says what is missing ([names nobody declared](cypher.md#names-nobody-declared)). A node has one label in a table that such a statement declares, the pairs of labels that a relationship type joins are all named when it is declared ([several pairs](mapping.md#a-relationship-type-that-joins-several-pairs-of-labels)), and a graph table has no list or map type.

## Loading files

- `LOAD CSV` is refused: a statement never reads a file. `conn.import_file` reads a CSV, JSON Lines, or JSON array file into a table, documents, nodes, or relationships ([example](data-models.md#load-a-csv-or-json-file)); use [`humemdb.bulk`](data-models.md#parquet-and-numpy) for local Parquet files or `conn.import_arrow` for streams ([Arrow data](data-models.md#load-arrow-data-pyarrow-polars-pandas-parquet)) ([#751](https://github.com/humemai/humemdb/issues/751), [#943](https://github.com/humemai/humemdb/issues/943)).

## Mapping

- A table without a primary key or a unique constraint is not mapped.
- A table made with `CREATE TABLE` is mapped by its keys and foreign keys only. No statement renames its label or type, or reads a column of it as a date ([mapping](mapping.md#the-inferred-mapping)).
- A vector index holds float32, [float16](cypher.md#half-size-vectors-float16), [`int8`, `uint8`, or bit](cypher.md#int8-uint8-and-bit-vectors) numbers, or [8, 4, or 2-bit codes](cypher.md#sq8-sq4-and-sq2-vectors), and all the vectors of a column have one type. In Cypher, `n.embedding = $list`, `IN`, and `CASE` round the list to the precision of the vector in each row, even when `n` can match tables of both types. Two plain lists are compared at their own precision. NumPy `float16` arrays and pgvector's `::halfvec` cast are not read: pass a float32 array, and write it with `vector16(?)` in SQL.
- A search index covers one node table, or for a vector index one relationship type whose edge table has a key of one column. A relationship type is refused when another type shares its edge table, even if that table has a key of one column; the fix is to give the type a table of its own. A table with a text key gets a [key table](cypher.md#keyword-and-vector-search) beside the index. A composite key is refused, and so is a node label on several tables.

## Values

- Integers are 64-bit, as SQLite stores them.
- SQLite does not check what a column holds. For a column of numbers that holds text, `<` and the other orderings give null, `ORDER BY`, `min()`, and `max()` sort the text first, and `sum()` and `avg()` raise, as Neo4j does ([the table](mapping.md#a-column-of-numbers-that-holds-text)); other mismatches of a stored value and its declared type are not checked.
- A `NaN` parameter, and a list or dict parameter that holds `NaN` or an infinity, are refused, since they would arrive as null.
- A result that is `NaN`, such as `0.0 / 0.0`, `Infinity - Infinity`, or the sum of both infinities, is refused, since SQLite stores `NaN` as null. So is an `avg()` that is not finite, and a division by a literal zero that Neo4j answers with an infinity or `NaN`. Test the operands first, as in `CASE WHEN d = 0 THEN null ELSE x / d END`. An infinite result stays one, in a list or a map too.
- `DISTINCT` over maps or lists that differ only in `1` against `1.0` keeps both (Neo4j keeps one). Parts of a date other than `.year`, `.month`, and `.day` (from 0.7.0) are refused. See [reads that differ from Neo4j](cypher.md#reads-that-differ-from-neo4j-821).
- Dates and datetimes follow [one stored form](dates.md), with at most microseconds.
- A value that the statement gives no type (a key of a map, an element of a list, a `CASE` over two types) is compared by its own type, as [Neo4j does](cypher.md#values-of-unknown-type-lists-and-nodes-in-lists). A node or relationship held in a list is compared with a matched one by its label and key properties; where the key is not a property, or the node spans several tables, the statement is refused.

## Files and processes

- A file is opened in WAL mode.
- SQLite can empty its log (the `-wal` file) only up to what the oldest open read still needs. A long read of your own, such as a read-only transaction that stays open, keeps everything written after it began in the log until it ends. That is how SQLite works.
- A build or a catch-up of the DuckDB copy is such a read. When the log grows during it by more than the size of the database file (1 GiB when the file is smaller), it gives up, so that the log can be emptied, and SQLite answers the reads. It is tried again later, waiting longer each time it goes unused. The `-wal` file can keep the size it reached while the copy is set up; SQLite writes it again from the start.
- A file that HumemDB creates keeps an 8-byte checksum on each page and verifies every page it reads, so a flipped bit is an error and not an answer. A program that writes the file without the checksums breaks them, and HumemDB then refuses the file as damaged ([page checksums](transactions.md#page-checksums)). A file made before the checksums keeps none until `enable_checksums()` is run on it.
- A checksum cannot tell a page that is old from a page that is new: a page put back from an older state, with nothing newer in the log, opens without an error, and in 105 of 300 test cases with a clean `integrity_check` and wrong rows. Restore a database as a whole, never single pages ([what to do](transactions.md#a-page-from-an-older-state)).
- Open one file in one process through one library: [a second SQLite library in the same process can lose commits](transactions.md#other-sqlite-programs).
- A block that holds the writer makes other writes wait, and fail after 5 seconds.

## Writing a HumemDB file with another SQLite program

A file that HumemDB creates keeps a checksum on each page ([page checksums](transactions.md#page-checksums)). Another SQLite program can read such a file, but one that writes it (the `sqlite3` shell, Python's `sqlite3`, DB Browser, any SQLite built without the checksum VFS) changes pages without updating their checksums. HumemDB then refuses the file as damaged on the first page it reads, although the data is fine, since a bad disk gives the same error. The refusal says what to do. If the other program wrote the file, close it and call `repair_checksums` (`humemdb::repair_checksums(path)` in Rust, `humemdb.repair_checksums(path)` in Python, `humemdb FILE --repair-checksums` on the command line). It opens the file without the page check, so it works even when the first page fails, refuses a file that fails `PRAGMA integrity_check`, and then writes every page again with its checksum. It needs room for a second copy of the file, and no connection may use the file meanwhile.

```python
import subprocess
import sys

import humemdb

conn = humemdb.connect("shared.db")
conn.execute("CREATE TABLE fact(id INTEGER PRIMARY KEY, text TEXT)")
with conn.transaction():
    conn.executemany("INSERT INTO fact VALUES (?, ?)", [(i, "x" * 60) for i in range(400)])
conn.close()

# another program writes the file (a separate process, since two SQLite libraries must not
# share one process)
subprocess.run(
    [sys.executable, "-c", "import sqlite3; c = sqlite3.connect('shared.db'); "
     "c.execute(\"UPDATE fact SET text = 'written by sqlite3'\"); c.commit(); c.close()"],
    check=True,
)

conn = humemdb.connect("shared.db")
try:
    conn.execute("SELECT count(*) FROM fact WHERE text LIKE 'written%'").fetchall()
    conn.execute("PRAGMA integrity_check").fetchall()
except humemdb.DatabaseError as error:
    print(error)

conn.close()
humemdb.repair_checksums("shared.db")
conn = humemdb.connect("shared.db")
print(conn.execute("SELECT count(*) FROM fact WHERE text = 'written by sqlite3'").fetchone())
print(conn.execute("PRAGMA integrity_check").fetchone())
```

```text
damaged file: a page of the database file failed its checksum, so the file was changed by something other than HumemDB. Restore a backup. If another SQLite program wrote the file (the data is then fine), run humemdb::repair_checksums(path) in Rust or humemdb.repair_checksums(path) in Python on the closed file to write the checksums again
(400,)
('ok',)
```

Do this only when you know that the other program wrote the file. A file that was damaged by a disk gives the same error, and `repair_checksums` then writes new checksums over pages that may hold damage that SQLite's own check does not see (it refuses only what `PRAGMA integrity_check` finds): restore a backup instead. To write a file with another program and keep the checksums, load SQLite's `cksumvfs` in that program.

Litestream replicating a HumemDB file does no harm to it: the file keeps every commit. A file that `litestream restore` writes has pages without checksums, the first page too, and `Database::open` refuses it as damaged. The data in it is whole, and a plain SQLite program reads it. Run `repair_checksums` on the restored file (closed), as above, and then open it: the test `litestream.rs` restores a replica, repairs it, and finds all 40 commits.

## Platforms

CI builds the Python wheel for Linux (manylinux_2_28 on x86-64 and arm64, and musllinux_1_2 on x86-64), macOS (arm64), and Windows x86-64. The wheels of a release are built the same way, from its tag, and are on PyPI. The Python binding needs CPython 3.11 or later, and the Rust crates need Rust 1.94 or later.
