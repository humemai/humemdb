# humemdb-cypher architecture: parser, plan, renderers and API

Research note, 2026-11-30, for issue #40. Nothing here is implemented yet.

**Decided, 2026-11-30 (the current decision, open to change):** `decypher`, pinned, with `rust-version` raised to 1.94 and `open-cypher` as fallback, and `compile` returning a program of steps. The parser choice is provisional until the credibility audit ([#67](https://github.com/humemai/humemdb/issues/67)) and the A/B test are in. See the [state of the research](../README.md#decided-on-2026-11-30). Both are in, and the parser was [checked on the agent corpus](#parser-checked-on-the-agent-corpus) on 2026-11-30: `decypher` stays, behind a trait, current and open to change.

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- [Engine prior work](engine-prior-work.md) recommends an explicit binding stage between parser and plan (each name resolved once against its clause, `OPTIONAL MATCH` as one operator, no pass that edits SQL after it is assembled), keeping `decypher`, and running the harness once on the `opencypher` crate, published in July 2026 and not in the table below.
- "`humemdb` runs it" assumes the database layer exists. The [landscape note](landscape.md) recommends a library over plain SQLite first ([#58](https://github.com/humemai/humemdb/issues/58)).

## Parser checked on the agent corpus

Added 2026-11-30 for [#40](https://github.com/humemai/humemdb/issues/40) and [#46](https://github.com/humemai/humemdb/issues/46), after the [credibility check](credibility.md) flagged `decypher` as `one-person` and `young`. The four standalone candidates parsed the 468 classified statements of the [agent Cypher corpus](experiments/agent-cypher/README.md), 158 of them version 0, and three broken copies of each version 0 statement with a known fault position: the first `RETURN` spelled `RETRUN`, a `)` inserted after the first `MATCH`, and the first `]` deleted. `relate-parser` (the parser of the Relate database) came from a crates.io search for "cypher"; `opencypher` is the crate the engine note asked to run. The harness is `experiments/cypher/parser-corpus/` with `parser_corpus.py`, and the table is printed by `parser_corpus.py table` from `results/parser-corpus*.json` and `results/parser-corpus-limits.tsv`. Commits are counted from GitHub (as of 2026-12-14) without bots and Copilot; for `relate-parser` they are the commits of the whole database repository.

| crate | version 0 statements parsed | other statements parsed | broken copies rejected | fault position exact | `]` deleted: exact | 20,000 nested parentheses | `OR` chain of 500 / 5,000 | crates pulled in | top author's share of commits |
|---|---|---|---|---|---|---|---|---|---|
| `decypher` | 158 of 158 | 299 of 310 | 412 of 412 | 412 of 412 | 96 of 96 | reject | reject / reject | 8 | 294 of 319 |
| `open-cypher` | 158 of 158 | 221 of 310 | 412 of 412 | 316 of 412 | 0 of 96 | accept | accept / accept | 16 | 44 of 44 |
| `opencypher` | 158 of 158 | 220 of 310 | 412 of 412 | 411 of 412 | 95 of 96 | crash (exit 134) | accept / accept | 14 | ? |
| `relate-parser` | 158 of 158 | 306 of 310 | 412 of 412 | 412 of 412 | 96 of 96 | reject | accept / accept | 26 | 1196 of 1690 |

The rule is the one this note already used: the subset must parse, then the tree must carry spans and errors must point at the fault, then few dependencies and a nesting limit that does not crash. By that rule `decypher` stays:

- **Coverage ties.** All four parse all 158 version 0 statements, so the corpus does not separate them.
- **Errors.** `decypher` and `relate-parser` report the exact fault offset on all 412 broken copies. `open-cypher` misses on every deleted `]`.
- **Spans.** `relate-parser` reports a line and a column on errors, but its syntax tree has no spans, so the resolver could not point at a name in the query. That ruled out `uni-cypher` above.
- **Crashes.** `opencypher` ended the process on 20,000 nested parentheses (a stack overflow, which a library cannot catch). `decypher` rejects at 256 levels, and in this harness it rejected `OR` chains of 500 and 5,000 terms without a panic. The byte limit in `syntax::Limits` stays.
- **Dependencies.** `decypher` pulls in 8 crates, the fewest.

The risk the credibility check named stays: one author wrote 294 of the 319 commits by people (as of 2026-12-14). It is bounded in code: `humemdb-cypher` names `decypher` in one module, behind the `syntax::Frontend` trait, so a replacement is one more implementation of that trait, and the licence (MIT or Apache-2.0) allows a fork. The pin is `=0.6.0`; Dependabot proposes each new release, and the harness runs on that pull request (see [parser coverage](#parser-coverage-on-decypher-060)).

What `decypher` does not parse: 11 of the 310 statements outside version 0, none of which Neo4j ran (13 on 0.5.0, 2 of which Neo4j ran, the map projection on `node` and the string literal with a line break, both fixed in 0.6.0). On 0.4.1 it was 32 of 310, 21 of which Neo4j ran: `CALL () { ... }` subqueries, `IN TRANSACTIONS`, `CREATE VECTOR INDEX` and `SHOW VECTOR INDEXES` parse since 0.5.0. Of the 11, all are statements Neo4j also rejects (fragments cut out of a framework's source, the legacy `ON ... ASSERT` constraint syntax, `Python format placeholders such as `{metadata_clause}`). The 2 that Neo4j ran on 0.5.0 were a map projection on a variable named `node` (`node{.*, embedding: null}`, [sunsided/decypher#254](https://github.com/sunsided/decypher/pull/254)) and a string literal with a line break inside it ([sunsided/decypher#255](https://github.com/sunsided/decypher/pull/255)); `decypher` 0.6.0 parses both. `relate-parser` parsed 306 of the 310, and the 4 it rejects are 4 that Neo4j rejected too, so it is the one to watch, but its repository was created on 2026-11-04. `open-cypher` stays the fallback: it parses none of the 58 schema statements, which a fallback has to learn.

Not built for this check: a hand-written parser for the version 0 subset. It would parse the subset, but a parser of the subset alone cannot tell a feature outside the subset from a typo, so it could not give the decided refusal that names the matrix id and the fix. This is an argument, not a measurement. The option of the openCypher grammar with a parser generator is `open-cypher`, which is built with `lalrpop` and `logos`.

**Changed 2026-12-08 ([#40](https://github.com/humemai/humemdb/issues/40)):** the harness ran again on `decypher` 0.5.0, the release the pin now names. The row above and the paragraphs below carry the new figures; every other row is unchanged and was measured on its release of 2026-11-30.

## Parser coverage on `decypher` 0.6.1

Added 2026-12-08 on 0.5.0, run again on 0.6.0 and on 0.6.1 on 2026-12-15. `experiments/cypher/coverage_cases.py` takes every query, setup query and control query of the openCypher TCK (commit `677cbafabb8c3c5eed458fd3b1ec0daec8d67d23`, the commit `crates/humemdb-conformance` pins) and every `cypher` listing of the `ROOT` module of the Neo4j Cypher manual (`neo4j/docs-cypher` at `68fd4e7260d77a6d666a8975a89e814b8cfdbc0a`, version 25, listings with a placeholder left out). `parser-corpus corpus` parses them and `coverage_report.py` sorts each failure into a feature; the tables below are its output (`results/coverage.md`, `results/coverage.json`). A statement the parser must reject (a TCK scenario with a compile time error, a manual listing marked `test-fail`) counts as rejected when `parse` rejects it. Most of those TCK scenarios are name and type errors that only `analyze` finds, so that column is not a gap of the parser. The agent corpus columns count its 468 statements as sent, 11 of which `decypher` does not parse.

| source | statements the parser must accept | accepted | statements it must reject | rejected |
|---|---|---|---|---|
| openCypher TCK | 3518 | 3518 | 597 | 29 |
| Neo4j Cypher manual | 1650 | 1631 | 80 | 7 |

On 0.5.0 the manual row accepted 1597 of 1650, and nine features accounted for the gap: `CREATE VECTOR INDEX ... WITH [properties]`, query annotations, chronological predicates, `SHOW ... EXECUTABLE BY` and `SHOW ... WHERE`, `SHOW ... YIELD` as a query part, `count(ALL x)`, `SHORTEST` with a parenthesised path pattern, and `order` as a variable. The minimal example of each parses on 0.6.0, so `coverage_report.py` has no feature left to name (its `FEATURES` list is empty) and stops with an error if a listed example parses. The 19 manual listings still rejected are in `unclassified` (`failing_ids` of `results/coverage.json` names them). None of them is valid syntax that the parser lacks: a listing the manual itself marks as an error, a list of function names without a call, and a listing with a non-breaking space or a shell command (`:begin`). On 0.6.0 the manual row accepted 1630 and the 20th refusal was `deprecations-additions-removals-compatibility.adoc#93`, `RETURN $0hello`, a parameter name that starts with a digit ([#587](https://github.com/humemai/humemdb/issues/587)): 0.6.0 lexed `0hello` as the integer `0` followed by the identifier `hello`. `decypher` 0.6.1 parses it ([sunsided/decypher#286](https://github.com/sunsided/decypher/issues/286)), and `crates/humemdb/tests/digit_params.rs` holds the tests. 0.6.1 also turns two forms that 0.6.0 accepted into errors, as Neo4j does: `$0x1F` and `$1AS x` without a space before `AS`; no statement of the corpora uses either. The agent corpus columns count its 468 statements as sent, 11 of which `decypher` does not parse.

| source | statements the parser must accept | accepted | statements it must reject | rejected |
|---|---|---|---|---|
| openCypher TCK | 3518 | 3518 | 597 | 29 |
| Neo4j Cypher manual | 1650 | 1631 | 80 | 7 |

On 0.5.0 the manual row accepted 1597 of 1650, and nine features accounted for the gap: `CREATE VECTOR INDEX ... WITH [properties]`, query annotations, chronological predicates, `SHOW ... EXECUTABLE BY` and `SHOW ... WHERE`, `SHOW ... YIELD` as a query part, `count(ALL x)`, `SHORTEST` with a parenthesised path pattern, and `order` as a variable. The minimal example of each parses on 0.6.0, so `coverage_report.py` has no feature left to name (its `FEATURES` list is empty) and stops with an error if a listed example parses. The 20 manual listings still rejected are in `unclassified` (`failing_ids` of `results/coverage.json` names them). One of them is valid syntax that the parser does not yet support: `deprecations-additions-removals-compatibility.adoc#93`, `RETURN $0hello`, a parameter name that starts with a digit ([#587](https://github.com/humemai/humemdb/issues/587)). `decypher` 0.6.0 lexes `0hello` as the integer `0` followed by the identifier `hello` (`$0` alone parses), so the refusal is upstream; `crates/humemdb/tests/digit_params.rs` holds the test, ignored until a release takes it. The other 19 are not gaps of the parser: a listing the manual itself marks as an error, a list of function names without a call, and a listing with a non-breaking space or a shell command (`:begin`). The agent corpus columns count its 468 statements as sent: 11 are not parsed on 0.6.0 (13 on 0.5.0), all 11 rejected by Neo4j too.

## Recommendation

- **Parser:** use [`decypher`](https://crates.io/crates/decypher) pinned to `=0.6.1`, used by one module only (`syntax`), which lowers its tree into our own. Replacing the parser then changes one module.
- **Our own limits come first:** refuse a query over a length and token limit before the parser sees it.
- **Intermediate form:** a small relational algebra over the mapping, not SQL text.
- **Output:** a program of one or more steps, not one SQL string.
- **No database dependency** in `humemdb-cypher`. It takes a mapping and returns a program; `humemdb` runs it.

## Parser candidates

Every query of the openCypher TCK and the LDBC SNB interactive Cypher queries was parsed with each crate's public entry point. "Valid accepted" counts the TCK queries that are not expected to raise a compile-time syntax error. The harness is `experiments/cypher/parser-eval/`.

| crate | valid accepted | SNB accepted | expected syntax errors rejected | crates it pulls in | MSRV | licence | releases | last release |
|---|---|---|---|---|---|---|---|---|
| `decypher` 0.4.1 | 3294 of 3295 | 29 of 29 | 29 of 585 | 13 | 1.94 | EUPL-1.2 OR MIT OR Apache-2.0 | 11 | 2026-11-27 |
| `open-cypher` 0.5.0 | 3294 of 3295 | 27 of 29 | 23 of 585 | 13 | 1.88 | Apache-2.0 | 9 | 2026-10-17 |
| `uni-cypher` 6.0.0 | 3294 of 3295 | 29 of 29 | 27 of 585 | 166 | not declared | Apache-2.0 | 42 | 2026-11-24 |
| `cyrs-syntax` 0.1.0 | 3073 of 3295 | 25 of 29 | 45 of 585 | 27 | 1.94 | Apache-2.0 OR MIT | 1 | 2026-05-11 |
| `kyu-parser` 0.4.0 | 2450 of 3295 | 20 of 29 | 84 of 585 | not counted | not declared | MIT | 4 | 2026-10-13 |
| `drasi-query-cypher` 0.3.7 | 2015 of 3295 | 0 of 29 | 362 of 585 | not counted | not declared | Apache-2.0 | 15 | 2026-11-11 |
| `cypher-parser` 0.8.1 | 450 of 3295 | 0 of 29 | 423 of 585 | not counted | 1.89.0 | MIT | 10 | 2026-07-09 |

How to read it:

- Three crates accept all but one valid TCK query: `decypher`, `open-cypher`, and `uni-cypher`. The others are out.
- The strong parsers reject few of the "syntax error" scenarios because most of those are errors of meaning (an undefined variable, an aggregation where none is allowed). Those belong to our resolver, whichever parser we take.
- `open-cypher` fails SNB complex queries 3 and 14.
- `uni-cypher` is the parser of a whole database (Uni): it pulls in 166 crates, and its syntax tree file mentions no source spans, which a resolver needs for good errors.

Hostile input, default stack of the main thread:

| input | `decypher` | `open-cypher` | `uni-cypher` |
|---|---|---|---|
| 200 nested parentheses | reject | accept | accept |
| 20,000 nested parentheses | reject | accept | reject |
| OR chain of 100 terms | accept | accept | accept |
| OR chain of 500 terms | reject | accept | accept |
| OR chain of 5,000 terms | panic | accept | accept |

`decypher` stops at 256 levels of nesting with a clear error, and a long `OR` chain counts as nesting. A very long chain makes it panic. A library must not panic on input, so the token limit above is required, and a panic should be reported to the crate's author before we depend on it.

Why `decypher`: typed tree with spans, error messages that point at the line and column with the expected token, few dependencies, and a nesting limit. The risk is real: a young crate with one main author. Its minimum Rust version is 1.94, so the workspace `rust-version` (1.85 today) would rise to it. The fallback is `open-cypher`. Writing our own parser is not worth it now: the grammar is large and none of our open questions are about parsing.

## Layout

| module | job |
|---|---|
| `syntax` | text to our syntax tree (wraps the parser; limits on size) |
| `mapping` | the mapping model, its validation, inference from a catalog description |
| `resolve` | names to mapping elements, variable scope, types, every "not supported" error |
| `plan` | logical operators: scan, expand, join, left join of a sub-plan, filter, project, aggregate, sort, limit, unwind, recursive expand; write operators: guard, insert, update, delete |
| `render` | plan to SQL, one `Dialect` implementation each for SQLite, DuckDB and PostgreSQL |
| `value` | the result value type and the decoding of rows |

The renderer builds a small SQL tree of its own and prints it through one function that quotes identifiers. I did not evaluate SQL builder crates: the list of dialect differences is short and known ([dialect study](cypher-dialects-and-paths.md)), and one quoting function is easier to audit.

## Why a program and not a string

Four things measured in the other notes need more than one statement: several `SET` items (applied left to right), `DETACH DELETE` (edges first), the guard before `DELETE`, and a shortest path search driven by the host. So `compile` returns steps:

```rust
pub fn compile(query: &str, mapping: &Mapping, dialect: Dialect, options: &Options) -> Result<Program, Error>;

pub struct Program {
    pub steps: Vec<Step>,          // run in order, writes inside one transaction
    pub parameters: Vec<Parameter>,// name and expected type
    pub columns: Vec<Column>,      // result names, Cypher types, how to build them from SQL columns
    pub access: Access,            // ReadOnly or ReadWrite
    pub notes: Vec<Note>,          // for example an inferred edge direction
}

pub enum Step {
    Query { sql: String, binds: Vec<Bind> },
    Execute { sql: String, binds: Vec<Bind> },
    Refuse { sql: String, binds: Vec<Bind>, reason: RefusalCode }, // any row aborts
    Search(ShortestPathSearch),    // later
}

pub enum Error {
    Syntax { span: Span, message: String },
    Semantic { span: Span, code: SemanticCode },
    Unsupported { span: Span, feature: &'static str }, // an id of the support matrix
    Mapping(MappingError),
}
```

## One worked example

`MATCH (p:person) OPTIONAL MATCH (p)-[r:knows]->(f) WHERE r.since > 2020 RETURN p.id, f.id` over tables `person(id, ...)` and `knows(id, a, b, since)`:

```sql
SELECT p.id, r.b FROM person p LEFT JOIN knows r ON r.a = p.id AND r.since > 2020
```

The plan is `LeftJoin(NodeScan(p), Filter(Expand(p, knows, out), r.since > 2020))` followed by a projection. The renderer may drop the join to `person f` because only the key of `f` is used and the foreign key guarantees the row; it may do that only when the mapping says the reference is enforced. This statement is the same on all three databases and returned the same rows as Neo4j in the differential test.

## What the earlier Python CypherGlot did

The Python version on the `legacy/main` branch of the archived `humemai/cypherglot` repository parsed with a vendored openCypher ANTLR grammar, validated an admitted subset, normalized it into a graph-relational form, and lowered it through SQLGlot to SQL over tables it generated itself (`cg_node_*`, `cg_edge_*`), one stored label per node. Five queries compiled with it:

| Cypher | SQLite output or refusal |
|---|---|
| `MATCH (a:Person)-[r1:KNOWS]->(b:Person)<-[r2:KNOWS]-(c:Person) RETURN a.name, c.name` | refused: Type-aware lowering currently supports only outgoing fixed-length multi-hop MATCH reads. |
| `MATCH (a:Person)-[:KNOWS*2..2]->(b:Person) RETURN b.name` | `SELECT * FROM (SELECT b.name AS "b.name" FROM cg_edge_knows AS __cg_edge_0 JOIN cg_node_person AS a ON a.id = __cg_edge_0.from_id JOIN cg_node_person AS __cg_variable_hop_2_node_1 ON __cg_variable_hop_2_node_1.id = __cg_edge_0.to_id JOIN cg_edge_knows AS __cg_edge_1 ON __cg_variable_hop_2_node_1.id = __cg_edge_1.from_id JOIN cg_node_person AS b ON b.id = __cg_edge_1.to_id) AS variable_length_q` |
| `MATCH (a:Person)-[:KNOWS]-(b:Person) RETURN b.name` | refused: HumemCypher v0 only supports a single node pattern or one directed edge. |
| `MATCH (a:Person) WHERE a.name STARTS WITH 'a' RETURN a.name` | `SELECT a.name AS "a.name" FROM cg_node_person AS a WHERE SUBSTRING(a.name, 1, LENGTH('a')) = 'a'` |
| `MATCH (a:Person) RETURN a.name AS name ORDER BY name` | `SELECT a.name AS "name" FROM cg_node_person AS a ORDER BY a.name ASC` |

What carries over: the phases, the explicit admitted subset, lowering short bounded paths to fixed joins, and comparing against Neo4j. What does not: the generated schema (this version maps the user's tables), and two behaviors visible above that differ from Cypher. The two-hop path has no condition that the two relationships differ, and `ORDER BY` has no null placement, so SQLite puts nulls first where Cypher puts them last.

## Open for decision

Accept `decypher` as a dependency (with the version pin, the raised `rust-version`, and the fallback), and the API shape above? Recommendation: yes. The API is not published, so it can still change while #46 and #47 are built.
