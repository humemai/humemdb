# Changes in 0.3.0

The 104 pull requests merged from 2026-12-03T20:37:21+09:00 to `458090f`, from `git log --first-parent`, grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in [the milestones](https://github.com/humemai/humemdb/milestones) and [the state of the research](docs/README.md).

## Language (Cypher and SQL)

- Cypher: read a vector column as a typed vector (float32 NumPy array in Python) (#539) ([#555](https://github.com/humemai/humemdb/pull/555)), 2026-12-15
- SQL: refuse a list bound to a ? placeholder, with the fix named (#544) ([#549](https://github.com/humemai/humemdb/pull/549)), 2026-12-14
- repair2: render the whole composite key group in node_def ([#550](https://github.com/humemai/humemdb/pull/550)), 2026-12-14
- Cypher: vector(value, dimension, FLOAT32) and vector_dimension_count(), as in Neo4j 2025.10 (#488) ([#536](https://github.com/humemai/humemdb/pull/536)), 2026-12-12
- Cypher vector values note: time tolist() without freeing, repo-relative commands, word the binding figure as binding plus engine (#492) ([#534](https://github.com/humemai/humemdb/pull/534)), 2026-12-12
- A key constraint that leaves its column untyped says so ([#531](https://github.com/humemai/humemdb/pull/531)), 2026-12-12
- Traversal indexes: collation from main, notice state kept with the held mapping ([#530](https://github.com/humemai/humemdb/pull/530)), 2026-12-12
- Filtered vector search: score from the node row, not from vec1 by rowid ([#529](https://github.com/humemai/humemdb/pull/529)), 2026-12-12
- Filtered vector search: parse the query vector once, not per row ([#526](https://github.com/humemai/humemdb/pull/526)), 2026-12-11
- Resolve each property of a node constraint through the mapping ([#522](https://github.com/humemai/humemdb/pull/522)), 2026-12-11
- Declare the graph schema in graph terms (CREATE NODE/REL TABLE, constraints) ([#519](https://github.com/humemai/humemdb/pull/519)), 2026-12-11
- Make the traversal indexes from the schema (#510) ([#517](https://github.com/humemai/humemdb/pull/517)), 2026-12-11
- Keep the held table between Cypher writes so no call changes the schema (#490) ([#513](https://github.com/humemai/humemdb/pull/513)), 2026-12-11
- Relationship search: document the unindexed-key cost, name the node index in the overlap error (#504) ([#509](https://github.com/humemai/humemdb/pull/509)), 2026-12-11
- Send a list of numbers to a vector property as the float32 blob (#490) ([#507](https://github.com/humemai/humemdb/pull/507)), 2026-12-10
- Write the JSON text of a list of numbers straight into one buffer (#490) ([#506](https://github.com/humemai/humemdb/pull/506)), 2026-12-10
- Relationship vector search: only edges that MATCH binds; refuse an edge index on a node table ([#501](https://github.com/humemai/humemdb/pull/501)), 2026-12-10
- Check a legacy vector index per row in a MERGE's ON MATCH SET ([#500](https://github.com/humemai/humemdb/pull/500)), 2026-12-10
- Refuse legacy vector indexes and bad BLOBs, keep vector equality through WITH ([#497](https://github.com/humemai/humemdb/pull/497)), 2026-12-10
- Store vectors as float32 blobs instead of JSON text ([#484](https://github.com/humemai/humemdb/pull/484)), 2026-12-10
- Vector indexes on relationships (edge tables) ([#483](https://github.com/humemai/humemdb/pull/483)), 2026-12-09
- Test the stored type with one comparison, and in a WHERE after the comparison (Refs #432) ([#478](https://github.com/humemai/humemdb/pull/478)), 2026-12-09
- Cypher writes on DYNAMIC PROPERTIES tables: SET += with unlisted keys and MERGE ON CREATE SET (#475) ([#476](https://github.com/humemai/humemdb/pull/476)), 2026-12-09
- Cypher writes on DYNAMIC LABEL and DYNAMIC PROPERTIES tables ([#469](https://github.com/humemai/humemdb/pull/469)), 2026-12-09
- Parser note: decypher 0.5.0 figures, TCK and manual coverage by feature, and a ratchet on the parser outside version 0 ([#458](https://github.com/humemai/humemdb/pull/458)), 2026-12-08
- Mapping: DYNAMIC LABEL and DYNAMIC PROPERTIES on a node table ([#451](https://github.com/humemai/humemdb/pull/451)), 2026-12-08
- Mapping overrides use the standard CREATE PROPERTY GRAPH (closes #444) ([#449](https://github.com/humemai/humemdb/pull/449)), 2026-12-08
- Cypher: a column that cannot hold text (INTEGER or REAL in a STRICT table, the rowid) is compared and ordered without the test of its stored type (part of #432) ([#433](https://github.com/humemai/humemdb/pull/433)), 2026-12-08
- type_of: compute the type of a subscript's base once (#406) ([#407](https://github.com/humemai/humemdb/pull/407)), 2026-12-07
- Cypher: the unread, unconnected node patterns of all the MATCH clauses of a statement are counted together against MAX_UNREAD_PRODUCT (Closes #404) ([#405](https://github.com/humemai/humemdb/pull/405)), 2026-12-07
- Cypher: a state with no way to match is keyed by the labels the later steps use, so a chain of anonymous hops ending in a labelled node is walked once per step (Closes #402) ([#403](https://github.com/humemai/humemdb/pull/403)), 2026-12-07
- Cypher: a state of the match enumeration with no way is walked once, so a chain of untyped hops whose last hop cannot match takes time linear in its hops (Closes #399) ([#400](https://github.com/humemai/humemdb/pull/400)), 2026-12-07
- Cypher: floor and round of the smallest integer answer the float of it (Closes #395) ([#398](https://github.com/humemai/humemdb/pull/398)), 2026-12-07
- Cypher: substring with a start of the largest integer answers an empty string (Closes #394) ([#397](https://github.com/humemai/humemdb/pull/397)), 2026-12-07
- Cypher: unread, unconnected node patterns are existence tests under DISTINCT, and a product over a million repeats is refused (Closes #389) ([#396](https://github.com/humemai/humemdb/pull/396)), 2026-12-07
- Cypher: render the base of a power once, so a chain of ^ compiles to SQL that grows with the chain (Closes #390) ([#393](https://github.com/humemai/humemdb/pull/393)), 2026-12-07
- Cypher: negating the smallest integer raises long overflow (Closes #391) ([#392](https://github.com/humemai/humemdb/pull/392)), 2026-12-07

## Safety

- Torn-write test: remove its temp folder before the assert (#493) ([#494](https://github.com/humemai/humemdb/pull/494)), 2026-12-10
- repair_checksums: make the checksum open error's fix runnable ([#477](https://github.com/humemai/humemdb/pull/477)), 2026-12-09
- Litestream beside the library in CI, and an outside INSERT OR REPLACE with recursive triggers off (#158) ([#473](https://github.com/humemai/humemdb/pull/473)), 2026-12-09
- Crash tests: timing of the second-process busy test on macOS (#446) ([#467](https://github.com/humemai/humemdb/pull/467)), 2026-12-09
- Crash tests: an outside writer in a process of its own (#158) ([#470](https://github.com/humemai/humemdb/pull/470)), 2026-12-09
- Crash tests on macOS and Windows beside Linux (part of #158) ([#436](https://github.com/humemai/humemdb/pull/436)), 2026-12-08
- Default durability: WAL with synchronous=NORMAL; strict stays explicit (#434) ([#437](https://github.com/humemai/humemdb/pull/437)), 2026-12-08
- Crash test: a backup put back beside the log of a newer state (part of #158) ([#426](https://github.com/humemai/humemdb/pull/426)), 2026-12-08
- Remove the page map; keep the checksums and document the stale-page limit (Closes #422) ([#423](https://github.com/humemai/humemdb/pull/423)), 2026-12-07
- Page map: a file keeps the checksum each page must have in FILE-pages, so a page put back from an older state is refused (Closes #418, #415) ([#421](https://github.com/humemai/humemdb/pull/421)), 2026-12-07
- Coverage-guided fuzzing of the Cypher path with libFuzzer, nightly, with each crash minimized and kept (Part of #107) ([#412](https://github.com/humemai/humemdb/pull/412)), 2026-12-07
- Torn, lost, and stale writes at random places: seeded damage to the log and the database file, and an expected failure for a stale page (Part of #158, #415) ([#416](https://github.com/humemai/humemdb/pull/416)), 2026-12-07
- I/O errors: a failed fsync that loses its pages (fsyncgate) never loses an acknowledged commit (Part of #158) ([#414](https://github.com/humemai/humemdb/pull/414)), 2026-12-07
- Named points inside the crate: the feature failpoints aborts the process or fails a call at nine points of the write path, and a test runs each hit with both actions (Part of #158) ([#413](https://github.com/humemai/humemdb/pull/413)), 2026-12-07
- Random graphs and random queries, each answer checked against a naive evaluator; fixed seeds on every PR, fresh seeds nightly (Part of #107) ([#411](https://github.com/humemai/humemdb/pull/411)), 2026-12-07
- TCK: a JSON report of every scenario (PASS, FAIL, SKIP with its reason), a regression check against the committed outcomes, and the nightly workflow (Part of #107) ([#409](https://github.com/humemai/humemdb/pull/409)), 2026-12-07
- crash-soak: the crash tests of #18 and #158 at many times the size of crash.yml, as parallel shards of rounds with new seeds, by hand or with run-slow ([#387](https://github.com/humemai/humemdb/pull/387)), 2026-12-07
- Fuzz soak: bench/fuzz and a slow-tier workflow that runs it as parallel shards (Refs #107) ([#386](https://github.com/humemai/humemdb/pull/386)), 2026-12-07

## Python and install

- Python: bind an unaligned float32 buffer, list buffers in the stubs ([#508](https://github.com/humemai/humemdb/pull/508)), 2026-12-10
- Python: accept a float32 buffer (NumPy array) as a vector parameter ([#502](https://github.com/humemai/humemdb/pull/502)), 2026-12-10
- A free-threaded cp314t wheel job and the Ctrl-C timing script (#468) ([#474](https://github.com/humemai/humemdb/pull/474)), 2026-12-09
- install-from-index: run the docs of the installed release's tag ([#455](https://github.com/humemai/humemdb/pull/455)), 2026-12-08
- Python Cypher results: the collector is paused only for results of plain columns, not for nodes, maps or lists (#380) ([#381](https://github.com/humemai/humemdb/pull/381)), 2026-12-03

## Research and benchmark kits

- graph-scale kit: make_fixtures.sh smoke sizes, data-dir lock, complete manifest ([#554](https://github.com/humemai/humemdb/pull/554)), 2026-12-14
- graph-scale: fixed kit starting point (flock, fresh output, end counters, A/A) and a V2 that compares start with end ([#552](https://github.com/humemai/humemdb/pull/552)), 2026-12-14
- Vector values note: re-run the make rows without freeing (#492) ([#551](https://github.com/humemai/humemdb/pull/551)), 2026-12-14
- Research: the graph storage scale study (#429), six kits, raw results, note, and the generic tables row ([#540](https://github.com/humemai/humemdb/pull/540)), 2026-12-12
- graph-scale: V5 compares the answer checksums again (the check was skipped since #445) and a mismatch is reported wrong and not timed ([#538](https://github.com/humemai/humemdb/pull/538)), 2026-12-12
- filtered-vector-timing: host line names limits, not a lane (part of #160) ([#535](https://github.com/humemai/humemdb/pull/535)), 2026-12-12
- Graph-schema study scripts: close the five gaps and score types against the data (#515) ([#532](https://github.com/humemai/humemdb/pull/532)), 2026-12-12
- Edge search timing tests: one command per test, endpoint keys drawn across the whole vertex range (#516) ([#533](https://github.com/humemai/humemdb/pull/533)), 2026-12-12
- Filtered-vector tests: store the vector as a float32 blob; run their workflows on library changes ([#524](https://github.com/humemai/humemdb/pull/524)), 2026-12-11
- Research: graph schema DDL syntax (#511) ([#514](https://github.com/humemai/humemdb/pull/514)), 2026-12-11
- Research: vector values in Cypher (Neo4j VECTOR, other engines, list cost) ([#489](https://github.com/humemai/humemdb/pull/489)), 2026-12-09
- bench/storage-models: pre-registered rules and script for the timed storage screenings (#430) ([#471](https://github.com/humemai/humemdb/pull/471)), 2026-12-09
- Mixed edge prototype: registry against table-and-key pair, measured (#427) ([#466](https://github.com/humemai/humemdb/pull/466)), 2026-12-09
- filtered-vector-timing: host line is laptop lane compare4 beside other lanes (part of #160) ([#447](https://github.com/humemai/humemdb/pull/447)), 2026-12-08
- graph-scale: the designs of the prior art survey, shortest path, and the type-count arm (part of #429) ([#445](https://github.com/humemai/humemdb/pull/445)), 2026-12-08
- Kit for the timing of the two plans of a filtered vector search, pre-registration first (part of #160) ([#442](https://github.com/humemai/humemdb/pull/442)), 2026-12-08
- Research notes: remove Kuzu, name LadybugDB where it is the subject (closes #440) ([#441](https://github.com/humemai/humemdb/pull/441)), 2026-12-08
- Add the harness of the graph storage designs at scale: A, B in five property storages, C, C2 on SQLite, with a schema-growth arm (part of #429) ([#435](https://github.com/humemai/humemdb/pull/435)), 2026-12-08
- Add the cold-rebuild harness of the DuckDB copy: SQLite through humemdb into a fresh DuckDB file, timed to the first answer (part of #22) ([#431](https://github.com/humemai/humemdb/pull/431)), 2026-12-08
- test: recall of a filtered vector search on 20,000 generated 768-dimension vectors: exact scan and SEARCH ... WHERE find every row, a vec1 IVF search with the filter in a join after it finds about a tenth; dispatch workflow reads recall only (Part of #160) ([#419](https://github.com/humemai/humemdb/pull/419)), 2026-12-07
- Research note: agent-task measurement for #383 (SQL convention against a kv handle), tasks, checkers, 60 solutions, raw results ([#408](https://github.com/humemai/humemdb/pull/408)), 2026-12-07
- Pre-register the fifth timed run of the overhead study, on main at a8ddfed7e9 (Refs #96) ([#382](https://github.com/humemai/humemdb/pull/382)), 2026-12-06

## CI and dependencies

- Bump taiki-e/install-action from 2.90.14 to 2.90.18 ([#547](https://github.com/humemai/humemdb/pull/547)), 2026-12-15
- CI: runners on ubuntu-26.04 (GA, what ubuntu-latest points to); actionlint 1.7.12 ([#548](https://github.com/humemai/humemdb/pull/548)), 2026-12-13
- Add the house code-style gate: ruff, shellcheck, actionlint, pre-commit hygiene ([#546](https://github.com/humemai/humemdb/pull/546)), 2026-12-13
- test_interrupt: compare the other thread's rate with a GIL-free burner, not with idle (#527) ([#528](https://github.com/humemai/humemdb/pull/528)), 2026-12-11
- Move serde off the yanked 1.0.229 ([#503](https://github.com/humemai/humemdb/pull/503)), 2026-12-10
- Bump cc from 1.12.0 to 1.13.0 ([#460](https://github.com/humemai/humemdb/pull/460)), 2026-12-09
- conformance-neo4j: do not record the row value in two error messages ([#465](https://github.com/humemai/humemdb/pull/465)), 2026-12-09
- Bump taiki-e/install-action from 2.90.12 to 2.90.14 ([#459](https://github.com/humemai/humemdb/pull/459)), 2026-12-08
- Keep CodeRabbit reviewing every push ([#464](https://github.com/humemai/humemdb/pull/464)), 2026-12-08
- Add CodeRabbit review settings ([#463](https://github.com/humemai/humemdb/pull/463)), 2026-12-08
- CI: run the DuckPGQ check of docs/mapping.md as a slow job ([#453](https://github.com/humemai/humemdb/pull/453)), 2026-12-08
- CI: drop the 20-slot caps, cancel only superseded PR runs, run bench workflows on main ([#448](https://github.com/humemai/humemdb/pull/448)), 2026-12-08
- Move serde_json to 1.0.157 for RUSTSEC-2026-0649 and RUSTSEC-2026-0650 ([#425](https://github.com/humemai/humemdb/pull/425)), 2026-12-08
- CI: run the scheduled checks and every wheel platform more often ([#385](https://github.com/humemai/humemdb/pull/385)), 2026-12-06

## Docs and notes

- Docs: record the 2026-12-10 decisions on traversal indexes and a graph schema in graph terms ([#512](https://github.com/humemai/humemdb/pull/512)), 2026-12-11
- Docs sweep 2026-12-09: vector backend decisions ([#491](https://github.com/humemai/humemdb/pull/491)), 2026-12-09
- Docs: storage prior art, graph in established database products (SQL Server, Spanner, Oracle, HANA, Cosmos DB) and DuckPGQ in depth, with answers on CREATE PROPERTY GRAPH and per-query CSR (part of #430) ([#443](https://github.com/humemai/humemdb/pull/443)), 2026-12-08
- docs: record the other connection settings of #437 in the decisions table ([#439](https://github.com/humemai/humemdb/pull/439)), 2026-12-08
- Docs: storage prior art, an outside survey of how other systems store each data model on relational and embedded engines (part of #430) ([#438](https://github.com/humemai/humemdb/pull/438)), 2026-12-08
- Docs: M4 and M5 no longer wait for outside users (owner, 2026-12-08) ([#428](https://github.com/humemai/humemdb/pull/428)), 2026-12-08
- Docs: a page checksum cannot see a page that is whole but old; the measured cases and what to do (Refs #415) ([#417](https://github.com/humemai/humemdb/pull/417)), 2026-12-07
- README: document the key-value SQL convention (decision on #383) ([#410](https://github.com/humemai/humemdb/pull/410)), 2026-12-07

