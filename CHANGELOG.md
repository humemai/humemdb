# Unreleased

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

# Changes in 0.4.1

The 39 pull requests merged from 2026-12-18T16:24:33+02:00 to `676829e1c968fa11a2fbcea57e5a69d1a5850f43`, from `git log --first-parent`, grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in [the milestones](https://github.com/humemai/humemdb/milestones) and [the state of the research](docs/README.md).

## Language (Cypher and SQL)

- A read returns the columns the table has now, also the first time after ALTER TABLE ([#740](https://github.com/humemai/humemdb/pull/740)), 2026-12-19
- SQL: refuse ANTI, SEMI, ASOF and POSITIONAL JOIN with the SQLite form to write (#696) ([#700](https://github.com/humemai/humemdb/pull/700)), 2026-12-18
- Cypher: a relationship without a dash on both sides is a syntax error (#679) ([#682](https://github.com/humemai/humemdb/pull/682)), 2026-12-18

## DuckDB copy and routing (behind the analytics feature, not in the wheel)

- Analytical copy: a token shared with SQLite, so a restored older file is not taken for current ([#735](https://github.com/humemai/humemdb/pull/735)), 2026-12-19
- routing: build the key of a read that gave up only when one is remembered (Part of #719) ([#734](https://github.com/humemai/humemdb/pull/734)), 2026-12-19
- Routing: a read that the exact aggregate gave up on goes straight to SQLite until the data changes ([#732](https://github.com/humemai/humemdb/pull/732)), 2026-12-19
- Routing: rebuild a copy that is far behind in the background, do not catch it up ([#726](https://github.com/humemai/humemdb/pull/726)), 2026-12-19
- Routing: lookups with the value written into the SQL share one remembered choice ([#722](https://github.com/humemai/humemdb/pull/722)), 2026-12-19
- Exact sum: a second proof, so fewer REAL sums run twice ([#721](https://github.com/humemai/humemdb/pull/721)), 2026-12-19
- fix(routing): keep IN (SELECT ...) between an INTEGER and a REAL on SQLite ([#716](https://github.com/humemai/humemdb/pull/716)), 2026-12-19
- Routing: integer sum, integer division, decimal literals, aliases of a derived table and integers beside a REAL on the copy, each written to give SQLite's answer (Part of #627, Closes #709) ([#714](https://github.com/humemai/humemdb/pull/714)), 2026-12-19
- Route sum and avg of REAL columns and avg of INTEGER columns to the copy through exact aggregates that return SQLite's bits or raise ([#712](https://github.com/humemai/humemdb/pull/712)), 2026-12-19
- Routing: the catch-up costs a base, a price for each row and 5 µs a change, refitted from the catch-up kit ([#711](https://github.com/humemai/humemdb/pull/711)), 2026-12-19
- Routing: a text that stays on SQLite is remembered, so a small lookup is nearly free ([#708](https://github.com/humemai/humemdb/pull/708)), 2026-12-19
- Routing: sum and avg of a REAL column stay on SQLite, avg of an INTEGER column is an exact sum behind a guard ([#705](https://github.com/humemai/humemdb/pull/705)), 2026-12-18
- Cypher reads that could be heavy run on the DuckDB copy through the SQL router ([#704](https://github.com/humemai/humemdb/pull/704)), 2026-12-18
- Routing: a computed INTEGER beside a REAL stays on SQLite (Closes #690) ([#699](https://github.com/humemai/humemdb/pull/699)), 2026-12-18
- analytics: count the rows of guarded tables only when the log has moved (#695) ([#701](https://github.com/humemai/humemdb/pull/701)), 2026-12-18
- Routing: the savings missed while the copy was behind add up, and pay for the catch-up (Part of #688) ([#692](https://github.com/humemai/humemdb/pull/692)), 2026-12-18
- Routing: one function classes a whole operand as number, text or unsure (Closes #689) ([#691](https://github.com/humemai/humemdb/pull/691)), 2026-12-18
- Routing: one function decides whether an operand may be a REAL; the || guard reads the whole operand ([#687](https://github.com/humemai/humemdb/pull/687)), 2026-12-18
- Routing: arithmetic on a REAL column, a REAL column against integers, and integers near 2^53 stay on SQLite; remove the doubled sqlite_ refusals (Closes #680) ([#683](https://github.com/humemai/humemdb/pull/683)), 2026-12-18
- Routing: differential tests and shadow mode for the DuckDB path (Part of #651) ([#681](https://github.com/humemai/humemdb/pull/681)), 2026-12-18

## Safety

- Crash tests for the DuckDB copy: kills at nine named points, damaged and older side files ([#729](https://github.com/humemai/humemdb/pull/729)), 2026-12-19

## Speed

- Pool: reads on the writer's warm cache while one thread uses the handle (part of #713) ([#718](https://github.com/humemai/humemdb/pull/718)), 2026-12-19

## Research and benchmark kits

- diff-soak: a run that found a wrong answer fails ([#736](https://github.com/humemai/humemdb/pull/736)), 2026-12-19
- route-cost: time the engine choice inside the router (Part of #616) ([#733](https://github.com/humemai/humemdb/pull/733)), 2026-12-19
- Kit for the Cypher and large-read overhead marks of #616 ([#717](https://github.com/humemai/humemdb/pull/717)), 2026-12-19
- test(differential): the random queries write IN (SELECT ...), EXISTS, correlated subqueries, and LEFT JOIN ([#720](https://github.com/humemai/humemdb/pull/720)), 2026-12-19
- SQL extras: agents write SQLite syntax, no DuckDB or PostgreSQL piece is common (count of 1,200 statements) ([#707](https://github.com/humemai/humemdb/pull/707)), 2026-12-18
- Study kit: the price of a large catch-up of the DuckDB copy ([#706](https://github.com/humemai/humemdb/pull/706)), 2026-12-18
- route-scenario kit: one root folder per harness commit ([#694](https://github.com/humemai/humemdb/pull/694)), 2026-12-18
- Differential soak: hours of the seeded fuzz and a study kit (Part of #651) ([#685](https://github.com/humemai/humemdb/pull/685)), 2026-12-18
- Bench: scenario kit for the DuckDB copy per data model (Part of #651) ([#684](https://github.com/humemai/humemdb/pull/684)), 2026-12-18

## CI and dependencies

- Workflows: adding another label does not cancel the slow checks that run-slow started ([#731](https://github.com/humemai/humemdb/pull/731)), 2026-12-19
- Tests: correct the stale DuckDB expectations, and run every DuckDB test file in the checks ([#725](https://github.com/humemai/humemdb/pull/725)), 2026-12-19
- test_interrupt: the rate of the other thread is measured up to three times, one second on a shared runner can miss by chance ([#728](https://github.com/humemai/humemdb/pull/728)), 2026-12-19
- CI: build the shadow job of differential-soak without debug information, so it fits on the runner's disk ([#703](https://github.com/humemai/humemdb/pull/703)), 2026-12-18

## Docs and notes

- Docs: SQLite's SQL plus extras that do not collide, and the joins that return wrong rows (Refs #696, #697) ([#698](https://github.com/humemai/humemdb/pull/698)), 2026-12-18

