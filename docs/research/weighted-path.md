# Minimum total cost along a weighted path

Design note, 2026-12-31, for [#1179](https://github.com/humemai/humemdb/issues/1179). The query form is accepted (2026-12-31, the owner). `YIELD weight` is built; `YIELD path` is not yet.

## Proposal

```cypher
MATCH (a:person {id: 1}), (b:person {id: 2})
CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD path, weight
RETURN weight, length(path) AS hops
```

On the [example of the issue](https://github.com/humemai/humemdb/issues/1179) this is to give `weight` 2.0 and `hops` 2, where `shortestPath` gives 1 hop. HumemDB 0.10.0 refuses the statement today with `read.call`: the parser reads it, the compiler does not build it.

The search is a Dijkstra loop in Rust with a prepared neighbour lookup, offered to the compiled SQL as a table-valued function. It is not a recursive CTE.

## The query forms others accept

| system | form | standard openCypher syntax | weights, from the documentation or source |
|---|---|---|---|
| Neo4j, APOC Core | [`apoc.algo.dijkstra(start, end, relTypesAndDirections, weightProperty, defaultWeight, numberOfWantedPaths) YIELD path, weight`](https://neo4j.com/docs/apoc/current/overview/apoc.algo/apoc.algo.dijkstra/) | yes, a procedure call | float; a missing property is `NaN` unless a default is given; [the source](https://github.com/neo4j/apoc/blob/dev/core/src/main/java/apoc/algo/PathFinding.java) has no check for a negative weight |
| Neo4j, Graph Data Science | [`gds.shortestPath.dijkstra.stream(graphName, config) YIELD totalCost, nodeIds, costs, path, ...`](https://neo4j.com/docs/graph-data-science/current/algorithms/dijkstra-source-target/) | yes, but it runs on a named in-memory projection made before | documented for positive weights |
| Neo4j Cypher | [no weighted selector](https://neo4j.com/docs/cypher-manual/current/patterns/shortest-paths/): `SHORTEST` counts hops, and the manual sends weighted paths to GDS | | |
| Memgraph | [`-[*WSHORTEST (r, n \| r.weight) total]->`](https://memgraph.com/docs/advanced-algorithms/deep-path-traversal) | no | [the source](https://github.com/memgraph/memgraph/blob/master/src/query/plan/operator.cpp) refuses a negative weight and a type other than a number or a duration |
| Kuzu and LadybugDB | [`-[e:Label* WSHORTEST(prop) 1..n]->` and `cost(e)`](https://docs.ladybugdb.com/cypher/query-clauses/match/) | no | the page does not say |
| Spanner Graph (GQL) | [`ANY CHEAPEST` with `COST expr` on the edge](https://docs.cloud.google.com/spanner/docs/reference/standard-sql/graph-patterns) | no | finite and positive; null, zero, negative, `Inf`, and `NaN` are errors |
| GQL and SQL/PGQ standards | [the authors list cheapest path search](https://arxiv.org/pdf/2112.06217) as a later language opportunity | | not defined |

The [agent corpus](experiments/agent-cypher/README.md) holds no weighted path in any form: no `dijkstra`, no `WSHORTEST`, no `CHEAPEST`, and one `shortestPath` (agent-written). cognee calls `gds.graph.project` and `gds.graph.list`. The evidence for a form is therefore not frequency in the corpus. It is the three BI queries the issue names, which use GDS, and what the two Neo4j forms need.

## Why `apoc.algo.dijkstra`

- It is standard openCypher syntax, so the grammar stays as decided: no extension of its own.
- It follows the rule for search: [`CALL` procedures that use Neo4j's names for the same operations](../README.md#decided-on-2026-11-30). The meaning is Neo4j's.
- It needs no projection. GDS would need `gds.graph.project` and a graph catalog, a second data model that HumemDB does not have. Its queries stay refused.
- `*WSHORTEST`, `WSHORTEST()`, and `ANY CHEAPEST` need a grammar of their own.
- `reduce()` over `relationships(p)` with `ORDER BY cost LIMIT 1` is standard Cypher and needs no procedure, but it asks for every path. It runs fast only if the compiler recognises the shape, and the listing has a meaning for negative weights that a minimum-cost search does not give. `reduce()` is also not built.

The cost of the choice: it is an APOC name, and HumemDB refuses every other APOC procedure and function.

## What is accepted

| argument or result | accepted | refused, with the fix |
|---|---|---|
| start, end | node variables of an earlier `MATCH` | anything else |
| `relTypesAndDirections` | a string literal: `'T>'`, `'<T'`, `'T'` (both directions), joined by `\|` | a parameter, an empty string, a string of another form |
| `weightPropertyName` | a string literal that names a property of every listed type, declared as a number or without a type | a property that a listed type lacks, or one declared as text, boolean, date, JSON, or blob |
| `defaultWeight`, `numberOfWantedPaths` | left out | given: give every relationship a weight, or ask for one path |
| `YIELD` | `path`, `weight`, with aliases | |

As for the other search procedures, a type that the mapping does not have matches nothing and gets a notice. The relationships must be ones that `shortestPath` can follow (the whole key under an enforced reference, each reference column of the type of its key).

## Execution

`shortestPath` today is [one recursive statement](cypher-dialects-and-paths.md#length-and-shortestpath-built-2026-12-18): `UNION` over rows whose depth is carried under a collation that finds all depths equal, ordered by the depth, so a node is expanded once. That works because rows are made in depth order, so the first row made for a node is its best one. Rows are not made in cost order. `UNION` drops a repeated row when it is made, not when it leaves the queue, so the same trick on the cost keeps the first cost found.

[`experiments/weighted-path/probe.py`](experiments/weighted-path/probe.py) runs four recursive forms and a loop on SQLite 3.55.0 and counts VM instructions:

- `walks`: `UNION ALL`, ordered by cost.
- `node_cost`: `UNION` on the node and the cost.
- `any_cost`: the trick of `shortestPath`, on the cost.
- `settle`: `node_cost`, and a function with state that lets a node expand only at the first cost it leaves the queue with.
- `loop`: Dijkstra with its queue outside SQLite and one prepared `SELECT` of the neighbours.

VM instructions, layered graph, equal weights:

| k | edges | paths | walks | node_cost | any_cost | settle | loop |
|---|---|---|---|---|---|---|---|
| 5 | 20 | 32 | 2,118 | 424 | 469 | 469 | 198 |
| 10 | 40 | 1,024 | 68,086 | 794 | 879 | 879 | 388 |
| 15 | 60 | 32,768 | 2,179,062 | 1,164 | 1,289 | 1,289 | 578 |

VM instructions, layered graph, every path its own cost:

| k | edges | paths | walks | node_cost | any_cost | settle | loop |
|---|---|---|---|---|---|---|---|
| 5 | 20 | 32 | 2,118 | 2,309 | 469 | 659 | 198 |
| 10 | 40 | 1,024 | 68,086 | 74,229 | 879 | 1,299 | 388 |
| 15 | 60 | 32,768 | 2,179,062 | 2,375,669 | 1,289 | 1,939 | 578 |

VM instructions, layered graph, every path its own cost, no path to the end:

| k | edges | paths | walks | node_cost | any_cost | settle | loop |
|---|---|---|---|---|---|---|---|
| 5 | 20 | 32 | 2,653 | 2,844 | 477 | 688 | 207 |
| 10 | 40 | 1,024 | 85,485 | 91,628 | 887 | 1,328 | 397 |
| 15 | 60 | 32,768 | 2,736,109 | 2,932,716 | 1,297 | 1,968 | 587 |

Cycles (1 -> 2 -> 1, cost 1 each) and an end that nothing reaches:

| answer, instructions | walks | node_cost | any_cost | settle | loop |
|---|---|---|---|---|---|
| positive cycle | stopped, >5,000,000 | stopped, >5,000,000 | no row, 85 | no row, 108 | no row, 27 |
| zero-cost cycle | stopped, >5,000,000 | no row, 76 | no row, 85 | no row, 85 | no row, 27 |

The example of the issue (direct 9, through node 3 2):

| walks | node_cost | any_cost | settle | loop |
|---|---|---|---|---|
| 2 | 2 | 9 | 2 | 2 |

400 random graphs, 1783 pairs, against Bellman-Ford (walks and node_cost on reachable pairs only):

|  | walks | node_cost | any_cost | settle | loop |
|---|---|---|---|---|---|
| wrong | 0 | 0 | 11 | 0 | 0 |
| stopped | 42 | 0 | 0 | 0 | 0 |

- `walks` lists paths. Ten more layers cost a thousand times more, and with a cycle it can run without end: it was stopped on both cycles above, and on 42 reachable pairs of the random graphs.
- `node_cost` is bounded only while paths share costs. With real weights they seldom do.
- `any_cost` is bounded and wrong, also on the example of the issue.
- `settle` is bounded and right here. It depends on a function that is not a function (its answer depends on what it was asked before), on the order in which SQLite calls it, and on state per search, and it gives no path without a second pass. Not taken.
- `loop` is bounded and right. Its count is the neighbour lookups only, the lowest here; the work of its queue is not in it.

A recursive term cannot read the rows already settled (SQLite allows one reference to the recursive table and no aggregate in it), which is what Dijkstra needs.

### The build

- `humemdb-cypher`: the loop as plain Rust that takes the neighbours from a closure, as its other functions are plain Rust that the host registers. The plan reuses what `shortestPath` uses to turn the mapping into relationship sources (`reach_edges`) and its refusals, and renders one neighbour `SELECT` (a `UNION ALL` over the sources) that the traversal indexes serve. The program is that statement after the check step of [the weights](#meaning).
- The host: a table-valued function `humemdb_cheapest(neighbour_sql, start key, end key)`, as `humemdb_vector_search` is one. It prepares the lookup on the connection that runs the statement, so it sees the open transaction, and the result composes with the clauses after it. It takes only a read-only statement and is refused in views and triggers. The conformance runner registers it too.
- The statement stays on SQLite, as a walk does.
- The queue and the settled nodes live in Rust memory. The best cost and the previous step are one entry for each node reached. The queue is a plain binary heap that gets an entry each time a node's cost improves and drops stale ones when they leave it, so it holds at most one entry for each relationship read. The loop must poll the interrupt of the statement.

Two pull requests: `weight` first (compiler, function, refusals, tests, docs, support matrix), then `path`, which has to read the nodes and relationships of the path into the same value that a bounded named path returns. Until the second, `YIELD path` is refused.

## Meaning

| case | result |
|---|---|
| zero weight, cycles, self loops, parallel relationships | allowed; the search ends, since a node is settled once |
| negative, null or missing (SQLite stores `NaN` as null), infinite, text, or blob weight, anywhere in a listed type | error, before the search |
| the cheapest cost is infinite, as a sum of very large weights | error |
| equal costs | one of the cheapest paths; which one is not promised |
| no path | no row (`OPTIONAL CALL` is not built) |
| start equals end | one row, `weight` 0.0, a path of no relationships, as the APOC source gives it |
| start or end null | no row |
| direction | `'T>'` follows, `'<T'` goes against, `'T'` both; types joined by `\|` |
| hop limit | none: the procedure has no argument for it |
| type of `weight` | always a float, as in APOC; integers are added as doubles, exact up to 2^53, so there is no integer overflow |

Every relationship of a listed type that has both ends must have a finite, nonnegative number as its weight. The program tests this before the search, in a check step, as searches already do, in the savepoint of the statement. For each listed type:

```sql
SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', '<what is wrong and how to find the rows>'
FROM <table>
WHERE (<weight> IS NULL OR <weight> < 0 OR <weight> >= 9e999 OR <weight> >= '') AND <the columns of both ends> IS NOT NULL
LIMIT 1
```

Every text and blob is at least `''`, also in a column of text that a property graph reads with a `CAST`, where the other bounds are compared as text. A check while the search reads would not do. The search stops when it reaches the end, so it can miss a negative relationship further on and return a cost that is not the minimum: with `s→t` 1, `s→x` 2, and `x→t` -5 the loop gives 1, and the minimum is -3. And among nodes of equal cost, which one is expanded first would decide whether a statement fails. So one bad weight anywhere in a listed type fails the statement, also where no path goes. Without an index on the weight this reads the table once for each statement; with one it is three lookups. HumemDB does not make that index by itself.

The check step over 100,000 relationships:

|  | VM instructions | plan | bad weights |
|---|---|---|---|
| no index on the weight | 700,011 | SEARCH e USING COVERING INDEX e_src (src>?) | none |
| index on the weight | 20 | MULTI-INDEX OR; INDEX 1; SEARCH e USING INDEX e_w (w=?); INDEX 2; SEARCH e USING INDEX e_w (w<?); INDEX 3; SEARCH e USING INDEX e_w (w>?) | none |

What the check step stops:

| weight | stopped |
|---|---|
| null | yes |
| negative | yes |
| infinite | yes |
| text | yes |
| blob | yes |
| zero | no |
| negative, a row with no start | no |

Where this differs from Neo4j: APOC lets a negative or `NaN` weight into the sum, and HumemDB raises instead, because the answer would not be a minimum, and for one that no path reaches, too.

## Not covered

- Weights computed in the query. BI15, BI19, and BI20 build a weighted graph first: here that is a relationship table that the program fills.
- Many ends from one start, and many starts: one search for each row.
- `apoc.algo.aStar`, several paths, and a hop limit.

## Tests

- The loop against a Bellman-Ford reference on random graphs of up to 7 nodes, with zero weights, self loops, parallel relationships, cycles, all three directions, and two types: same cost, or no row for both. The returned path exists, follows the directions, and its weights add up to the cost. The probe's graphs already do this for one direction.
- Work, counted: on the layered graph (2^k paths) the VM instructions of the whole statement, counted by the progress handler so that the lookups inside the function count, grow linearly from k = 5 to 15; no node is expanded twice; a zero-cost cycle with an unreachable end finishes.
- One test for each row of the meaning table and each refusal, among them a negative weight past the end, a null weight behind a node of the same cost as the end, a bad weight on a row without an end, and an interrupt during a long search.
- A node whose cost improves many times: the answer holds, and the queue stays within the relationships read.
- The same small cases run once on Neo4j with APOC Core, with the answers recorded.
