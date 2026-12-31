# humemdb-conformance

The test side of milestone M1: Cypher cases over small SQLite fixtures, with the answer Neo4j gave on the same graph, and a runner that gives each case one of four outcomes. A compiler plugs in through one trait: `src/cypher.rs` is the adapter for the compiler of `humemdb-cypher`, and `tests/compiler.rs` holds every case to its outcome in `tests/compiler-outcomes.tsv`. A stub that refuses everything (`src/stub.rs`) stays as the test of the runner. Not published. The rules come from [the conformance note](../../docs/research/cypher-conformance-and-testing.md) (issues [#38](https://github.com/humemai/humemdb/issues/38) and [#43](https://github.com/humemai/humemdb/issues/43)).

| path | what |
|---|---|
| `fixtures/agent-corpus/` | the 158 statements of the [agent Cypher corpus](../../docs/research/experiments/agent-cypher/README.md) that version 0 runs, over that note's 8 fixtures |
| `fixtures/graph-ab/` | the 35 read cases of the [graph engines A/B](../../docs/research/graph-engines-ab.md) (awkward and own), over that experiment's application tables, and the cases written by hand in `hand-written.jsonl` (group `hunt`: statements where SQLite's meaning differs from Cypher's), on the same tables |
| `fixtures/search/` | the 98 search cases (#85, #298, #296, #304, #160): 15 of the `SEARCH` subclause with a filter inside it, 9 of `duration.inDays(date(a), date(b)).days`, 21 of `any`, `all`, `none`, and `single`, 27 of the functions `vector.similarity.cosine` and `euclidean`, and of the rest 9 on indexes that a Cypher command created, on one fixture with an FTS5 table, a `trigram` FTS5 table, and a vector index; written with Neo4j's answers by `tools/record_search.sh` |
| `fixtures/paths/` | the 123 cases of `length(path)` and `shortestPath()` (#668), and of malformed arrows that must be syntax errors (#679), on three small graphs (cycles, self loops, parallel relationships, an isolated node, labels over two tables, composite keys), with Neo4j's answers from `tools/record_paths.sh`; also the starts that are ends, which Neo4j refuses |
| `fixtures/schema/` | the 84 schema commands: the 55 that the corpus sends on the fixtures above (`CREATE`, `DROP`, and `SHOW` for indexes and constraints), and 29 written by hand in `tools/record_neo4j.py`; they run on the fixtures of `agent-corpus` |
| `fixtures/<suite>/cases.jsonl` | one case per line: statement, parameters, fixture, whether order counts, Neo4j's answer; in `schema` also the statements that run first (`setup`) and the notifications Neo4j sent |
| `fixtures/<suite>/<fixture>/` | `schema.sql`, `data.sql`, and `mapping.json` |
| `fixtures/neo4j.json` | the Neo4j image (by digest), version, and driver the answers came from |
| `tck/scope.jsonl`, `tck/summary.json` | the openCypher TCK scenarios in the version 0 subset, and which of them a table per label set cannot hold |
| `tck/cases.jsonl`, `tck/fixtures.jsonl` | the other TCK scenarios as cases: each scenario's graph as tables and a mapping, and its own expected rows or error |
| `tck/exported-not-representable.txt` | scenarios whose graph, once built, turned out not representable after all |
| `src/tck.rs` | the TCK runner: the listing, the cases, the TCK's comparison, the counts per group |
| `--tck-report FILE`, `--tck-baseline FILE` | options of `cargo run -p humemdb-conformance`: the first writes every scenario as JSON (`status` `PASS`, `FAIL`, or `SKIP`, its `outcome`, and its `reason`: for a `SKIP` the refusal or the graph that a table cannot hold), the second fails the run on a scenario that is `passed` in the given `tests/tck-outcomes.tsv` and does not pass now (#107). `ci.yml` runs both on every pull request and uploads the report as the artifact `tck-report`; `conformance-nightly.yml` does the same on the schedule |
| `src/lib.rs` | loading, the `Subject` trait, the judge, the runner, and the tables |
| `src/cypher.rs` | the adapter for `humemdb-cypher`: `mapping.json` to its mapping, `compile`, run, decode |
| `src/stub.rs` | the stub compiler, `RefuseAll` |
| `tests/compiler-outcomes.tsv` | the outcome each case must keep on the compiler (`HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test compiler` writes it again) |
| `tests/tck-outcomes.tsv` | the outcome each TCK scenario must keep on the compiler (`HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test tck` writes it again) |
| `tests/golden-sql/<suite>.sql` | the SQL compiled for every case, so that a change of the planner or the renderer shows as a diff to review (`HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test golden_sql` writes them again) |
| `tools/record.sh`, `tools/record_neo4j.py` | record the fixtures and answers once from a throwaway Neo4j, or check both (`--check`). Change a fixture in the recorder, never by hand: the next recording undoes a hand edit, and `--check` reports it |
| `tools/record_paths.sh`, `tools/record_paths.py` | write the paths fixtures and record their answers once from a throwaway Neo4j (no `--check`) |
| `tests/paths_work.rs` | counts the rows and the SQLite VM steps of a path length on a graph with a hub (not timed), and asserts that the search stays within the bound times the nodes (#668) |
| `tools/record_search.sh`, `tools/record_search.py` | write the search fixture and record its answers once from a throwaway Neo4j; `--check` records into a temporary folder and exits 1 on a difference (scores by the order they sort), and the nightly job runs it (#244) |
| `tests/mutations.rs` | fuzzing without a fuzzer (#107): every statement of the suites and the TCK mutated in seeded ways (about 25 per statement; `HUMEMDB_MUTATIONS` and `HUMEMDB_SEED` look further), and statements of a hostile shape (nesting 10 to 20,000 deep, 20,000 terms, hops, clauses); the compiler may refuse any of them but must not panic, overflow the stack, or take 2 s |
| `tests/random_differential.rs` | random graphs and random queries (#107): from a seed, a graph with parallel relationships, self loops, nulls, and text with non-ASCII characters, `%`, and `_`, and 15 families of read statements of the supported grammar (filters in three-valued logic, `ORDER BY` with nulls, `SKIP`, `LIMIT`, hops in three directions, two hops in one pattern, aggregates, `OPTIONAL MATCH`, foreign key relationships, `WITH` groups, expressions); each is built as Cypher text and, from the same description, as an answer computed by a naive evaluator in memory, and the compiler's answer on SQLite must be the same rows. A second test there, with the clauses of `random_differential/call.rs`, checks `CALL` subqueries that run once for each row before them: up to three imports of nodes, relationships, and values, the three scope forms and the older importing `WITH`, bodies with walks, patterns in `EXISTS` and `COUNT`, aggregates, `DISTINCT`, `ORDER BY` with `SKIP` and `LIMIT`, and `UNION`, several calls in a row, and clauses after them. Its evaluator runs the body once for each row, and a refusal of more than one statement in ten fails it. Every pull request runs 12 fixed seeds; `conformance-nightly.yml` runs fresh ones and prints them. `HUMEMDB_DIFF_SEEDS`, `HUMEMDB_DIFF_FRESH`, and `HUMEMDB_DIFF_QUERIES` look further, and a failure prints the seed to repeat it with |
| `tests/search.rs` | Chinese, Japanese, and Korean text, a search inside an open transaction, and the errors that name the fix |
| `tools/tck_scope.py` | write the TCK listing from an openCypher checkout |
| `tools/tck_record.sh`, `tools/tck_cases.py` | build the TCK cases from an openCypher checkout, with a throwaway Neo4j that only builds each scenario's graph |
| `../../.github/workflows/conformance-neo4j.yml` | the nightly comparison with the pinned Neo4j, scheduled in `humemai/humemdb` only (forks skip it), and by hand |

Run `cargo run -p humemdb-conformance` for the tables below and `cargo test -p humemdb-conformance` for the checks.

## Outcomes

Every case gets exactly one outcome, and nothing leaves the count.

| outcome | when |
|---|---|
| same answer | Neo4j answered, and the subject returned the same column names and the same rows: as a multiset, or in order when the statement ends with `ORDER BY`. Values are typed: `1` is not `1.0`, `true` is not `1`. Floats compare to 12 significant digits. |
| same error | both raised, with the same Neo4j error class (the last part of the code, for example `ParameterMissing`) |
| refused with a named fix | the subject refused with a support matrix id and the fix (the table, mapping entry, or option that would make it work). A refusal without a fix is wrong. |
| wrong | anything else: other rows or columns, an error where Neo4j answered, an answer where Neo4j raised, another error class, or a panic |

The TCK listing uses the four outcomes of the note: passed (same answer or same error), failed (wrong), unsupported (refused with a named fix), and not representable (a table per label set, built from the scenario's setup, cannot hold the graph: a node without a label, a property with two types on one label set, a list or map property, or a setup computed with `UNWIND` or `FOREACH`). It reports four counts per TCK group and no single percentage.

## Write cases

`fixtures/writes` holds 344 statements that write ([#48](https://github.com/humemai/humemdb/issues/48)), kept apart from the read suites: a case also records the counters and the whole graph after it. `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and `DETACH DELETE` are built ([cypher.md](../../docs/cypher.md#creating-nodes)). Today the compiler gives Neo4j's answer on 146 of them, raises Neo4j's error on 29, refuses 169 with a named fix, and is wrong on none. The 16 statements that use `CALL (x) { ... }` are refused like `CALL { ... }` ([#246](https://github.com/humemai/humemdb/issues/246)); Neo4j answered 13 of them and raised an error on 3.

| group | what | cases |
|---|---|---:|
| framework, agent-written, prompt-example | writing statements of the agent corpus, on the graph of their corpus fixture | 143 + 10 + 1 |
| `semantics` | the hand-written writes of the [semantics note](../../docs/research/cypher-semantics-and-writes.md#writes), from its experiment | 16 |
| `report` | the open reports on other engines ([survey](../../docs/research/cypher-writes-survey.md#reports-that-become-test-cases)) | 7 |
| `record` | edge cases to record before the code that depends on them | 40 |
| `atomic` | statements that fail on a later row or clause | 4 |
| `set` | forms of `SET` and `REMOVE`: maps and their counters, rows whose order would decide, keys | 28 |
| `map` | values read under a key of a parameter's map, with the types a column cannot take | 14 |
| `form` | forms the write design accepts or refuses | 25 |
| `hostile` | tables that can change or drop a write: conflict clauses, triggers, `NOCASE` and nullable keys, cascades, deferred foreign keys, a float column | 21 |
| `merge` | `MERGE` of a node: keys that the table generates, `ON CREATE SET` reading the new node, rows that repeat a key, a `SET` after it, other unique constraints, triggers | 20 |
| `merge_rel` | `MERGE` of a relationship: an edge table and a foreign key, found by its properties, rows that repeat a pair, keys that the table generates, a null in the pattern | 15 |

| path | what |
|---|---|
| `fixtures/writes/cases.jsonl` | one case per line: `statements` (more than one only in a `block`, which runs in one transaction), Neo4j's `answers` (columns, rows, and the counters nodes and relationships created and deleted and properties set, or the error), the error of a block's `commit`, and the `graph` after the case (`null`: unchanged) |
| `fixtures/writes/graphs.json` | the graph Neo4j held for each fixture before a case |
| `fixtures/writes/hand-written.jsonl` | the cases that are not from the corpus: `id`, `fixture`, `title`, `params`, and `statement` or `block` |
| `fixtures/writes/toy`, `fixtures/writes/hostile` | hand-written fixtures; `setup.cypher` builds Neo4j's copy, with a uniqueness constraint for each key and unique column |
| `fixtures/writes/<other>` | the tables of a corpus fixture, written by the recorder |
| `tools/record_writes.py` | records the cases; `record.sh` calls it with the other suites, and the nightly `--check` covers it |
| `src/writes.rs`, `tests/writes.rs`, `tests/writes-outcomes.tsv` | the judge and runner, the checks, and the outcome each case must keep (`HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test writes`) |

A write path plugs in through `writes::WriteSubject`, one statement at a time. For `humemdb-cypher`, `src/cypher.rs` runs the program on the case's connection as a runner does, and `crates/humemdb/tests/writes.rs` runs the same cases through `humemdb`'s `Database` and holds it to the same outcomes. The outcomes are the four above, with these additions:

- **same answer** needs the same columns, rows, counters, and graph. The graph is exported from the tables through `mapping.json` and compared without ids: each node by its labels, properties, and the relationships around it. A test holds that each fixture exports to the graph Neo4j held.
- A key that the table generates (`INTEGER PRIMARY KEY` or a default) and that is also a property shows on the node or relationship that a write creates without it, where Neo4j's has no such property. The judge leaves that property out of the graph and of a returned node or relationship, and only there: on an entity that the graph did not hold before, with a key that no entity of Neo4j's answer has (`writes::GeneratedKeys`). A key that Neo4j's node holds is compared as it is, and `RETURN n.id` of such a node still differs. The other known difference of `MERGE` needs no allowance: where a unique constraint takes two values for one that Cypher tells apart (`COLLATE NOCASE`), the statement is refused.
- A case where nothing ran (refused or failed) must leave every row of every table, mapped or not, as it was. After every case `foreign_key_check` and `integrity_check` must pass, and no transaction stays open outside a block.
- A block stops after its first refused statement, and after the first statement Neo4j failed. Neo4j then fails the whole transaction, where HumemDB undoes that statement only ([transactions](../../docs/transactions.md)), so the commit and the graph of such a block are not compared.
- A value that differs from run to run is recorded as `{"$now": kind}` or `{"$random": "uuid"}`, and the lists of a `collect()` without `ORDER BY` compare sorted. The judge reads `$now` (`writes::Clock`): a datetime, a local datetime, or a timestamp in milliseconds within 5 seconds of the case, or a text that reads as one, unless the fixture or a parameter held that value, is marked the same way before the rows and the graph are compared. It does not read `$random` yet.

What Neo4j 2026.10.2 answered to the edge cases of the design (the `record` group):

| case | answer |
|---|---|
| `RETURN` after several writes to one entity | every row shows the final state; a value projected before the write keeps the old one |
| a deleted entity in `RETURN` | `count()`, `id()`, `IS NULL`, and `type()` of a relationship answer; a deleted node returned whole has no labels and no properties; reading a property, `labels()`, or `properties()` raises `EntityNotFound` |
| `DELETE` of null | nothing happens, with no error |
| a relationship `CREATE` or `MERGE` with a null end | `ArgumentError`, and the statement changes nothing |
| a delete that leaves relationships | `Neo.ClientError.Schema.ConstraintValidationFailed` at commit; deleting the relationships in a later clause, or a later statement of the same transaction, is allowed |
| a failed statement inside an explicit transaction | the later statements and the commit fail, and nothing is written |

Not in these cases yet: the write scenarios of the openCypher TCK, and each corpus statement with a failure forced on its last row (the runner tests in `crates/humemdb/tests/writes.rs` force failures on chosen writes).

## The TCK runner

The scenarios come from [openCypher](https://github.com/opencypher/openCypher) at commit `677cbafabb8c3c5eed458fd3b1ec0daec8d67d23` (`tck/summary.json`), which is licensed under Apache 2.0 like this repository; `tck/cases.jsonl` and `tck/fixtures.jsonl` hold their queries, graphs, and expected results in a form of our own.

`src/tck.rs` runs every scenario of the listing that a table per label set can hold through the subject, on SQLite, and judges it against the scenario's own expected rows or error, never against Neo4j's answer. `tools/tck_record.sh` built the cases once: a throwaway Neo4j runs each scenario's setup (the named graph, then every `having executed` block, as `CYPHER 5`, since Cypher 25 refuses some of the TCK's older setups) on an empty database, and the graph is exported into tables by the rules of the agent corpus (one table per label set, one per relationship type and pair of end tables, a hidden key `_key`). Scenarios with the same setup share one fixture. The scenario's parameters and result table are read from the feature file, in the README's tagged JSON. A table cell is read as Gherkin reads it (`\\` is one backslash, `\|` a bar), and comment lines outside a query block are skipped (the census parser of `tools/tck_scope.py` skips them too, since #124, so the commented-out [15] of `Literals3.feature` and `Literals7.feature` no longer hides their [16]). Before any step, the runner applies the parameter checks of the program, as the crate docs of `humemdb-cypher` ask of every runner: a `SKIP` or `LIMIT` parameter that is negative or not an integer raises `ArgumentError` (`TypeError` for null), as Neo4j 2026.10.2 does, and its message starts with the TCK's detail (`NegativeIntegerArgument`, `InvalidArgumentType`).

The comparison is the TCK's: rows as a multiset, or in order for `in order`; every list as a multiset for `ignoring element order for lists`; only the rows for `the result should be empty`, which names no columns. An expected error is the same error when the subject's message names the TCK's detail (for example `NegativeIntegerArgument`), whatever its class, or when the subject raises the error type the TCK names (for example `SyntaxError`), whatever the phase (`compile time`, `runtime`) and the detail. The detail is what counts where Neo4j raises another class than the TCK names: a negative `SKIP` or `LIMIT` parameter is an `ArgumentError` in Neo4j 2026.10.2 and a `SyntaxError` in the TCK. `tests/tck.rs` holds every scenario to its outcome in `tests/tck-outcomes.tsv` and fails on a failed scenario whatever the file says.

## Answers

Rows are lists of values in the order of `columns`, in JSON with tags for what JSON has no type for:

| Cypher value | JSON |
|---|---|
| null, boolean, integer, float, string | the JSON value (`1` and `1.0` stay apart) |
| list, map | array, object |
| node | `{"$node": {"labels": [...sorted], "properties": {...}}}` |
| relationship | `{"$relationship": {"type": "T", "properties": {...}}}` |
| path | `{"$path": {"nodes": [...], "relationships": [...]}}` |
| date, datetime, localdatetime, time, localtime, duration | `{"$date": "2026-01-01"}` and so on, ISO text |
| point | `{"$point": {"srid": 4326, "coordinates": [x, y]}}` |
| `elementId()`, and `id()` in a column `id(x) AS name` | `{"$id": "<table>:<key>"}`, the fixture row it names |

`labels()` has no defined order, so a list of strings that is the label set of a node table is sorted on both sides. Parameters use the same form.

## Mapping

`mapping.json` describes how the fixture's tables are a graph, in the harness's own form; an adapter turns it into the compiler's mapping. A `date`, `datetime`, or `localdatetime` column holds the standard form of `humemdb_cypher::temporal` (the recorder writes it), and opening a fixture creates the index that a comparison of the column asks for. Answers compare datetimes by value and offset, whatever the number of zero fraction digits.

```json
{"nodes": [{"table": "person", "labels": ["Person"], "key": ["id"],
            "properties": [{"name": "age", "column": "age", "type": "integer"}]}],
 "relationships": [
   {"type": "KNOWS", "kind": "junction", "table": "knows", "key": ["id"],
    "from": {"table": "person", "columns": ["a"]}, "to": {"table": "person", "columns": ["b"]}, "properties": []},
   {"type": "LIVES_IN", "kind": "foreign_key", "table": "person", "key": ["id"],
    "from": {"table": "person", "columns": ["id"]}, "to": {"table": "city", "columns": ["city_id"]}, "properties": []}],
 "needs": []}
```

`from.columns` and `to.columns` are columns of the relationship's `table` that hold the key of the end table. `needs` lists what a fixture uses beyond one label per table and one table per label: several labels on one table, a label or a relationship type on several tables, and list, point, or temporal properties (stored as JSON or ISO text). The graph A/B fixtures are the application's own tables and need nothing. The agent corpus fixtures are built from the Neo4j graph (one table per label set, one per relationship type and pair of end tables, a hidden key `_key`), 6 of the 8 spread a label or a relationship type over several tables, and 5 of them also put several labels on one table; the compiler reads both since #102. 149 of the 158 cases are on those 6 fixtures.

## Plugging in the compiler

Implement `Subject` in an adapter: turn `fixture.mapping` into the compiler's mapping, call `compile(statement, mapping, Dialect::Sqlite, options)`, run the steps on the connection the runner passes (a fresh in-memory database holding the fixture), and decode the rows into the values above. A syntax error becomes `Response::Error` with class `SyntaxError`, a semantic error the Neo4j class it stands for, and `Error::Unsupported { feature }` becomes `Response::Refused` with the matrix id and its fix. `src/cypher.rs` is that adapter for `humemdb-cypher`: `src/main.rs` runs it, and `tests/compiler.rs` holds the outcome each case must keep, so that a new wrong answer fails CI. Every node table comes along with all its labels, and a label or relationship type may be on several tables (#102). A table with a property type that the mapping model has no value type for would be left out, and the statements that touch it refused with that fix; no fixture has one now. Point properties come along, and the compiler refuses a statement that reads one (`read.values.point`). An `id()` column comes back as `["table", key]` and the adapter writes it as `{"$id": "table:key"}`. Inside a map (`properties()`, a map projection, a map literal) the compiler itself tags dates and datetimes in the form above (#104).

`tests/hand_sql.rs` shows a subject that runs SQL: the hand-written SQLite of the graph A/B, on the same fixtures.

`tests/compiler.rs` fails on any wrong answer, whatever `compiler-outcomes.tsv` says. `tests/golden_sql.rs` fails when the SQL compiled for a case changes (each step with its parameters, or the refusal or error), until the files are written again and the diff reviewed. Beside the recorded cases, `tests/var_length_property.rs` checks bounded paths on a graph with a cycle, a self loop, and parallel relationships: the rows of `*m..n` equal the sum of the rows of `*k..k`, and directed rows equal the trails a search in Rust counts. `tests/scalar_functions.rs` holds what Neo4j answered for `floor`, `round`, `substring`, `replace`, `split`, and `keys` at their edges.

The original recording of `len.returns_path` preserved only each result's type. The nine expected paths use the ordered relationship IDs recorded for `len.rels` and the matching nodes from the `cyc` graph. Their node counts match `len.nodes`. The recorder now writes both lists from the returned path.

## Schema commands

`compile` builds `CREATE INDEX ... IF NOT EXISTS` and `CREATE CONSTRAINT ... IF NOT EXISTS ... IS UNIQUE` (#106), `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX` (#119), and `DROP INDEX` and `DROP CONSTRAINT` (#112) into `Execute` steps after `Check` steps whose row stops them. The adapter reads the record (below) into the mapping before it compiles, runs the steps in one savepoint, reports SQLite's `UNIQUE constraint failed` as `ConstraintCreationFailed`, a check's row as the code it names, and a row whose code starts with `HumemDB.Unsupported.` as a refusal. Neo4j sent notifications for 10 of the 84 cases, and the compiler sends none, since SQLite's `IF NOT EXISTS` is silent. The outcome does not look at notifications.

| Neo4j notification | cases | here |
|---|---|---|
| `Neo.ClientNotification.Schema.IndexOrConstraintAlreadyExists` | `schema.index_twice`, `schema.constraint_twice`, `schema.constraint_then_index`, `schema.fulltext_twice`, `schema.vector_twice` | same answer, no notice |
| `Neo.ClientNotification.Schema.IndexOrConstraintDoesNotExist` | `schema.drop_if_exists`, `schema.drop_constraint_if_exists`, and the two `DROP ... IF EXISTS` of agent-memory | same answer, no notice |
| `Neo.ClientNotification.Schema.VectorIndexDimensionsNotSpecified` | `llama-index.__init__.212` | refused, `schema.index.vector_fulltext` (its label is on several tables) |

**The record.** Every object a schema command creates is a row of `humemdb_objects` in the caller's database, written in the same savepoint as the object: the Cypher name, the kind (`RANGE`, `UNIQUENESS`, `FULLTEXT`, `VECTOR`), the label, the table and its columns, the similarity and dimensions of a vector index, the tokenizer of a full-text one, the object's type and name in `sqlite_schema`, and the SQL that created it. A range index or constraint is recorded only when no object of its name exists yet, so a user's own index of the same name never becomes HumemDB's. A caller runs `mapping::RECORD_READ` and passes the rows to `Mapping::record` before it compiles. `DROP` drops exactly the objects the record holds under the name and their rows; a name the record does not hold is refused as `schema.drop.user` (with the fix: drop it in SQL) when the database has an index or table of that name, and otherwise fails as Neo4j does, or does nothing with `IF EXISTS`. `DROP INDEX` of a constraint and `DROP CONSTRAINT` of an index fail with Neo4j's errors.

**Full-text and vector indexes.** `CREATE FULLTEXT INDEX name ... ON EACH [n.a, n.b]` creates `humemdb_fts_<name>`, an FTS5 table with `content=` the mapped table (the text is not copied), the `porter unicode61` tokenizer (`unicode61` with Porter stemming, so `run` finds `running`; the catalog column `tokenizer` names the tokenizer of each index, and an index created before keeps its own), or `trigram` when `OPTIONS` asks for the `cjk` analyzer. `CREATE VECTOR INDEX name ... ON n.v` is one step of the program, `CreateVectorIndex`, which `humemdb-vector` runs: it makes the tables `humemdb_vector_<name>_...` from the column (blobs of 32-bit floats) with the distance of `vector.similarity_function`; a vector of another length than `vector.dimensions` is refused with the fix. Each gets an insert, a delete, and an update trigger on the mapped table (the update one fires only when the key or an indexed column changes), and all four objects are recorded. A second `CREATE` does not fill the table again. The search procedures find these indexes through the record, with no `search` entry in the mapping. A vector index needs `humemdb_vector::register` on every connection that writes the table afterwards, since its triggers call its functions; without it the `CREATE` is refused with the fix. A key that is not an integer (text, say) goes through a key table, `humemdb_key_<name>` (`rid INTEGER PRIMARY KEY AUTOINCREMENT`, `key` unique, with the collation of the key column), which is also recorded and dropped with the index: the FTS5 table or the vector index then holds `rid`, the FTS5 table keeps its own copy of the text, the triggers retire a key (its entries and its key row) before they add it, and a search maps `rid` back to the key, skipping an entry whose node row is gone. A row with a NULL key is not indexed. A label on several tables, a composite key, and a relationship type are refused with the fix.

Trigger cost on inserts, from `tests/created_indexes.rs` on the laptop (in memory, one transaction, one run, indicative; CI writes its own table to the job summary):

| indexes | inserts per second | time per insert (µs) | against none |
|---|---:|---:|---:|
| none | 1937542 | 0.5 | 1.0x |
| full-text | 84079 | 11.9 | 23.0x |
| vector | 70269 | 14.2 | 27.6x |
| full-text and vector | 37665 | 26.5 | 51.4x |

Known differences that no case shows yet: SQLite's `IF NOT EXISTS` looks at the name only, so an index of another name on the same keys is created beside it (Neo4j does nothing), and a constraint whose name is taken by an index on other keys does nothing here. Answers do not change in either case. The check before a constraint looks at every plain index of the table, the user's own too.

## Search procedures

`db.index.fulltext.queryNodes` and `db.index.vector.queryNodes` (#85) read the indexes that the mapping declares under `search`: the index name, `kind` (`fulltext` or `vector`), `similarity` (`cosine` or `euclidean`), the node `table`, and the FTS5 table or the vector index of `humemdb-vector` (`search_table`, whose `rowid` is the node's key, or its `rid` in the `key_table` when the key is not an integer) with its `columns`. The search runs once, joined to its node table, and `YIELD`, its `WHERE`, and the clauses after it work on the rows as they do on a `MATCH`. A standalone `CALL` returns what it yields. Before the query, `Check` steps raise `ProcedureCallFailed` with the fix when the FTS5 table, the vector index, or its search function is missing on the connection, since `compile` cannot see the database. Inside the savepoint that the runner opens, a vector search sees the rows of the caller's open transaction.

| | Neo4j | here |
|---|---|---|
| full-text score | Lucene BM25 over the analyzer's tokens | `-bm25()` of FTS5, so higher is better; the values differ, since the IDF and the length norms differ |
| full-text query | Lucene query syntax | FTS5 query syntax (`AND`, `OR`, `NOT`, phrases, prefixes); `field:value` is not understood |
| Chinese, Japanese, Korean | the `cjk` analyzer, bigrams | a `trigram` table finds substrings of three characters or more; a shorter query reads the columns with `LIKE`, score 0. On the fixture both find the same rows; they differ where a bigram of the query stands without the whole word |
| vector score | `(1 + cos) / 2` (cosine), `1 / (1 + d²)` (euclidean) | the same formulas, from the stored float32 vector |
| vector candidates | HNSW | a DiskANN graph |

So a case lists its score columns under `scores`: their values are not compared, only the order of the rows they sort.

The `created` group of the search suite runs the same searches on indexes that its setup creates with `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX`, and a search of a dropped index.

Not built yet: the full-text relationship forms (refused, `read.call.search`; the vector relationship forms are tested in `tests/created_indexes.rs` on an edge table that the test adds to the fixture, not recorded from Neo4j), an index name passed as a parameter, a search whose arguments read a variable of an earlier clause, the `skip` option, and a search index over a label on several tables. No check reads the distance of a vector index that the mapping declares, so it must match the declared similarity; an index that `CREATE VECTOR INDEX` built has the distance of its record.

## Today

<!-- counts:start -->
Generated by `cargo run -p humemdb-conformance` (the full tables, per group, are in the CI job summary).

Subject: `humemdb-cypher`. Cases: 711.

| suite | group | cases | same answer | same error | refused with a named fix | wrong |
|---|---|---:|---:|---:|---:|---:|
| **agent-corpus** | all | 158 | 149 | 0 | 9 | 0 |
| **graph-ab** | all | 248 | 199 | 31 | 18 | 0 |
| **paths** | all | 123 | 100 | 19 | 4 | 0 |
| **schema** | all | 84 | 52 | 9 | 23 | 0 |
| **search** | all | 98 | 76 | 17 | 5 | 0 |

openCypher at `677cbafabb8c`: 1780 of 3880 scenarios are in the version 0 subset (reads without a feature kept out of version 0).

| group | scenarios | with a graph | passed | failed | unsupported | not representable |
|---|---:|---:|---:|---:|---:|---:|
| **all** | 1780 | 640 | 927 | 0 | 540 | 313 |
<!-- counts:end -->

## Recording again

`tools/record.sh` starts the Neo4j image of `fixtures/neo4j.json` (2 CPUs on cores 4 to 15, 4 GB), loads each fixture, exports its graph into tables, runs every case in a transaction that is rolled back (a schema case in auto-commit transactions after its `setup`, undone by dropping every index and constraint, since a constraint checks the rows when it commits), and removes the container. With `--check` it writes nothing, prints Neo4j's answer for each case whose answer differs from the committed one, and exits 1; the nightly job runs that, and then `cargo run -p humemdb-conformance`, which fails on a wrong answer. The check covers the suites of `record.sh`, not the search cases (`record_search.sh` has no `--check`). A new hand-written graph-ab case is a line of `fixtures/graph-ab/hand-written.jsonl` (`id`, `fixture`, `statement`, `params`, `ordered`, `title`); a run of the `conformance-neo4j` workflow on its branch (`gh workflow run conformance-neo4j.yml --ref <branch>`) prints Neo4j's answer for it without a local container. `tools/tck_scope.py <openCypher checkout>` writes the TCK listing at the commit it pins.

## Limits

- Under `ORDER BY`, rows that tie may come in another order and then count as wrong.
- `id()` is mapped to a fixture row only in a result column of the form `id(x) AS name` or `id(x)`, and only for nodes.
- The agent corpus answers come from that note's parameters and fixtures, so many reads return few rows (61 of 158 return none).
- Neo4j answered in its default language, `CYPHER 25`.
- TCK scenarios that write, and those that use a feature kept out of version 0, are not in the listing. Side effects are not compared there, since every listed scenario is a read.
