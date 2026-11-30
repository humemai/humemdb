# The first Cypher subset and the support matrix

Research note, 2026-11-30, for issue #39. The matrix is `cypher-support-matrix.csv`, one row per feature. Nothing here is implemented yet.

**Decided, 2026-11-30 (the current decision, open to change):** version 0 stays as listed, and unbounded paths, `shortestPath`, and the `Message` label alias come next. The grammar stays standard openCypher with no extensions of its own, and search is exposed as `CALL` procedures named as in Neo4j. The matrix lists search procedures as later, with the search scope, and keeps refusing other `CALL` procedures. From the [agent Cypher corpus](experiments/agent-cypher/README.md): `elementId()` is the same opaque id as `id()`; `CREATE INDEX ... IF NOT EXISTS` on a property of a mapped label creates the SQLite index, and `CREATE CONSTRAINT` for uniqueness creates a unique index, while the vector and full-text index forms wait for the search scope; `vector.similarity.cosine()` and the `SEARCH` clause are refused, and the refusal names `db.index.vector.queryNodes`. `SHOW INDEXES` and `SHOW CONSTRAINTS` are answered from the SQLite catalog in Neo4j's column shape, later, since no framework in the corpus sends them before `CREATE`; `DROP INDEX` and `DROP CONSTRAINT` work only on what HumemDB created through `CREATE INDEX` or `CREATE CONSTRAINT`, recorded in the mapping table, and are refused with the fix for the user's own SQLite indexes. Writes wait until three schemas or users from outside the project want the Cypher path, so the write rows marked `v0` are the rules for when writes are built. See the [state of the research](../README.md#decided-on-2026-11-30).

## Recommendation

1. Support openCypher syntax as the TCK tests it, in two steps. The **first slice** is what the parser and planner issues (#46, #47) build. **Version 0** adds the rest of the read core and writes on SQLite (#48).
2. Everything else is `later` or `refused`. An unsupported query fails at compile time with the matrix id of the feature, so the error and the matrix cannot disagree.
3. When the first parser code lands, CI checks that every row marked supported names at least one test, and that every `Unsupported` error uses an id from the file. That check cannot exist yet.

## First slice

- MATCH of a node pattern with one label (`read.match.node`)
- directed relationship patterns and fixed-length chains (`read.match.rel`)
- undirected relationship patterns (`read.match.undirected`)
- several patterns in one MATCH (`read.match.comma`)
- node pattern without a label (`read.match.unlabeled`)
- WHERE with comparisons, AND, OR, XOR, NOT, IS NULL, IN (`read.where`)
- STARTS WITH, ENDS WITH, CONTAINS (`read.where.string`)
- RETURN of properties, aliases, DISTINCT (`read.return`)
- ORDER BY, SKIP, LIMIT (`read.order`)
- count, sum, avg, min, max, collect (`read.aggregation`)
- parameters $name (`read.params`)

## Added in version 0

- relationship type alternation [:A|B] (`read.match.type_alternation`)
- OPTIONAL MATCH (`read.optional`)
- pattern predicates in WHERE (`read.where.pattern`)
- whole node and relationship values (`read.return.entity`)
- WITH, with aggregation, WHERE, ORDER BY, LIMIT (`read.with`)
- UNWIND (`read.unwind`)
- CASE (`read.case`)
- coalesce, toInteger, toFloat, toString, size, head, abs, floor, round, substring, toUpper, toLower, trim, replace, split (`read.functions.scalar`)
- id, labels, type, keys, properties, startNode, endNode (`read.functions.graph`)
- elementId (`read.functions.element_id`)
- list and map literals, indexing, map projection in RETURN (`read.map_list`)
- variable length with an upper bound *m..n (`read.var_length.bounded`)
- CREATE of a node (`write.create.node`)
- CREATE of a relationship between bound or new nodes (`write.create.rel`)
- SET n.p = value, SET n += map (`write.set.property`)
- REMOVE n.p (`write.remove.property`)
- DELETE (`write.delete`)
- DETACH DELETE (`write.detach_delete`)
- MERGE of one node on a unique key, ON CREATE, ON MATCH (`write.merge.node`)
- CREATE INDEX ... IF NOT EXISTS on a property of a mapped label (`schema.index.create`)
- CREATE CONSTRAINT for uniqueness on a property of a mapped label (`schema.constraint.unique`)
- DROP INDEX and DROP CONSTRAINT on what HumemDB created (`schema.drop.own`)

## Later

- one label over several tables (for example Message) (`read.match.label_alias`), built on 2026-11-30 ([#102](https://github.com/humemai/humemdb/issues/102)); the counts below still use the older status
- multi-label patterns (n:A:B) (`read.match.multi_label`), built on 2026-11-30 for tables whose every row carries all the labels ([#102](https://github.com/humemai/humemdb/issues/102)); the counts below still use the older status
- EXISTS { } subqueries (`read.where.exists_subquery`)
- regular expressions =~ (`read.where.regex`)
- variable length without an upper bound (`read.var_length.unbounded`)
- shortestPath (`read.shortest_path`)
- allShortestPaths (`read.all_shortest`)
- named paths and length, nodes, relationships (`read.named_path`)
- list comprehensions (`read.list_comprehension`)
- pattern comprehensions (`read.pattern_comprehension`)
- all, any, none, single (`read.quantifier`)
- reduce (`read.reduce`)
- temporal values and functions (`read.temporal`)
- UNION, UNION ALL (`read.union`)
- search procedures named as in Neo4j (`read.call.search`)
- SET n = map (`write.set.replace`)
- MERGE of relationships and longer patterns (`write.merge.rel`)
- several writing parts joined by WITH (`write.multipart`)
- vector and full-text index forms of CREATE INDEX (`schema.index.vector_fulltext`)
- SHOW INDEXES and SHOW CONSTRAINTS (`schema.show`)

## Refused

- CALL procedures (`read.call`)
- vector.similarity.cosine() (`read.functions.vector_similarity`)
- the SEARCH clause (`read.search_clause`)
- SET n:Label, REMOVE n:Label (`write.set.label`)
- writes on DuckDB or PostgreSQL (`write.duckdb_postgres`)
- DROP INDEX and DROP CONSTRAINT on the user's own SQLite indexes (`schema.drop.user`)

## LDBC SNB interactive reads

Version 0 as listed expresses **7 of 21** read queries of the Cypher implementation ([ldbc_snb_interactive_v1_impls](https://github.com/ldbc/ldbc_snb_interactive_v1_impls) at 11db98c (2026-03-26)). Adding unbounded paths, `shortestPath` and a declared `Message` label gives 17 of 21. A query counts when no feature it uses is `later` or `refused`. The features are found by pattern matching on the query text, so this is a census and not a run.

| query | needs beyond version 0 |
|---|---|
| short-1 | nothing |
| short-2 | `read.var_length.unbounded` |
| short-3 | nothing |
| short-4 | `read.match.label_alias` |
| short-5 | `read.match.label_alias` |
| short-6 | `read.match.label_alias`, `read.var_length.unbounded` |
| short-7 | `read.match.label_alias` |
| complex-1 | `read.named_path`, `read.shortest_path` |
| complex-2 | `read.match.label_alias` |
| complex-3 | nothing |
| complex-4 | nothing |
| complex-5 | nothing |
| complex-6 | nothing |
| complex-7 | `read.match.label_alias` |
| complex-8 | `read.match.label_alias` |
| complex-9 | `read.match.label_alias` |
| complex-10 | `read.list_comprehension`, `read.temporal` |
| complex-11 | nothing |
| complex-12 | `read.var_length.unbounded` |
| complex-13 | `read.named_path`, `read.shortest_path`, `read.var_length.unbounded` |
| complex-14 | `read.all_shortest`, `read.list_comprehension`, `read.named_path`, `read.reduce`, `read.shortest_path`, `read.var_length.unbounded` |

The smallest set that expresses all of them is much larger than a first version: it includes `reduce`, list comprehensions, temporal values, and all shortest paths.

## openCypher TCK

The TCK at 677cbaf (2026-03-20) has 3878 scenarios after expanding scenario outlines. The five largest groups are `expressions/temporal` (1004), `expressions/quantifier` (604), `clauses/match` (381), `clauses/with-orderBy` (292), `expressions/list` (185).

The table gives an **upper bound**: scenarios whose query uses no excluded feature and whose setup fits one table per label. Passing them still has to be shown ([conformance note](cypher-conformance-and-testing.md)).

| step | scenarios at most | with graph data | without graph data | of them expecting an error |
|---|---|---|---|---|
| first slice (reads) | 810 | 185 | 625 | 295 |
| version 0, reads | 1491 | 514 | 977 | 439 |
| version 0, writes | 277 | 165 | 112 | 38 |

A large share of these scenarios builds no graph, so they test expression meaning and not the mapping. This is why counts are published per group and never as one percentage.

## GQL

The issue asks for a subset of both openCypher and GQL (ISO/IEC 39075:2024). I did not read the ISO text. Neo4j's page on [Cypher features outside GQL](https://neo4j.com/docs/cypher-manual/current/appendix/gql-conformance/additional-cypher/) lists `MERGE`, the string comparison operators, list comprehensions, and `reduce()` among them, and the matrix marks those rows. So "a subset of both" does not hold exactly: `STARTS WITH`, `ENDS WITH`, `CONTAINS` and `MERGE` are too useful to drop. Recommendation: follow openCypher, mark the Cypher-only rows, and add GQL spellings later where they are pure syntax.

## Open for decision

Is version 0 the set above (7 of 21 SNB reads), or should unbounded paths, `shortestPath` and the label alias move into it (17 of 21)? Recommendation: keep version 0 as listed and take those three next. Each of them needs its own design (a depth cap that raises, a host-driven search, and a mapping declaration), and none blocks the first slice.

## Reproduce

`experiments/cypher/tck_census.py` and `experiments/cypher/render_subset.py` (the run commands are in their docstrings).
