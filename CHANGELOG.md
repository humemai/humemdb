# Changes in 0.4.0

The 59 pull requests merged from 2026-12-15T06:02:56+09:00 to `b5d78627da740e55c433104422a5414a6b0be945`, from `git log --first-parent`, grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in [the milestones](https://github.com/humemai/humemdb/milestones) and [the state of the research](docs/README.md).

## Language (Cypher and SQL)

- Cypher: refuse a property map on a variable-length relationship with a fix (#671) ([#676](https://github.com/humemai/humemdb/pull/676)), 2026-12-18
- Cypher: read the node's own key when a reference column has another type than its key (#670) ([#675](https://github.com/humemai/humemdb/pull/675)), 2026-12-18
- Cypher: length(path) and shortestPath with an upper bound ([#669](https://github.com/humemai/humemdb/pull/669)), 2026-12-18
- pgvector casts: charge every scan of cast peeling to one work budget (#638) ([#644](https://github.com/humemai/humemdb/pull/644)), 2026-12-16
- EXPLAIN of a full-text search names the index and its tokenizer (#624) ([#639](https://github.com/humemai/humemdb/pull/639)), 2026-12-16
- pgvector forms: normalize casts inside parentheses and nested casts ([#637](https://github.com/humemai/humemdb/pull/637)), 2026-12-16
- pgvector alias: a second unnamed CREATE INDEX takes the next free name ([#635](https://github.com/humemai/humemdb/pull/635)), 2026-12-16
- SQL: read pgvector's CREATE INDEX ... USING hnsw|ivfflat as CREATE VECTOR INDEX (#617) ([#626](https://github.com/humemai/humemdb/pull/626)), 2026-12-16
- SQL: a ::type cast of a non-vector value names the SQLite form (#618) ([#628](https://github.com/humemai/humemdb/pull/628)), 2026-12-15
- CREATE FULLTEXT INDEX: porter unicode61 is the default tokenizer (#620) ([#621](https://github.com/humemai/humemdb/pull/621)), 2026-12-15
- SQL: pgvector distance operators <=>, <->, <#> as a rewrite to vector_distance ([#611](https://github.com/humemai/humemdb/pull/611)), 2026-12-15
- Cypher writes: fewer SQL steps per statement (CREATE 12 to 7, UNWIND CREATE 13 to 8) ([#609](https://github.com/humemai/humemdb/pull/609)), 2026-12-15
- decypher 0.6.1: parameter names that start with a digit parse ([#612](https://github.com/humemai/humemdb/pull/612)), 2026-12-15
- Filtered vector search: pin the node-row score of the index plan, correct the plan doc (#525, #160) ([#610](https://github.com/humemai/humemdb/pull/610)), 2026-12-15
- Cypher: over a UNION ALL subquery, write the stored-type test before the comparison (Refs #432) ([#613](https://github.com/humemai/humemdb/pull/613)), 2026-12-15
- vec1: two tiny vectors whose squared norms multiply to an underflow keep their cosine distance (#606) ([#607](https://github.com/humemai/humemdb/pull/607)), 2026-12-15
- vec1: sum a tiny vector's norm in double so cosine ranks it by direction (#601) ([#604](https://github.com/humemai/humemdb/pull/604)), 2026-12-15
- vector_distance: an indexed top-k no longer misses a row in a float32 near-tie ([#598](https://github.com/humemai/humemdb/pull/598)), 2026-12-15
- CREATE batch: row by row on tables with triggers, flags read in pages ([#599](https://github.com/humemai/humemdb/pull/599)), 2026-12-15
- Schema tokenizer: skip only the white space SQLite's tokenizer skips ([#596](https://github.com/humemai/humemdb/pull/596)), 2026-12-15
- Vector follow-ups: temp-shadowed target, shared labels, BOM in the PRAGMA fence, fit after rollback ([#592](https://github.com/humemai/humemdb/pull/592)), 2026-12-15
- Cypher CREATE: insert the held rows of one node in runs, keep Execute statements prepared (part of #575) ([#589](https://github.com/humemai/humemdb/pull/589)), 2026-12-15
- Digit-first parameter names: record the decypher refusal, test $0, ignored test for $0hello (#587) ([#590](https://github.com/humemai/humemdb/pull/590)), 2026-12-15
- Parser: move decypher from 0.5.0 to 0.6.0 ([#560](https://github.com/humemai/humemdb/pull/560)), 2026-12-15
- Cypher writes: schema facts once per schema version, keep the DELETE temp table (#575, #577) ([#584](https://github.com/humemai/humemdb/pull/584)), 2026-12-15
- SQL vector search: vector_distance() in ORDER BY answered from the index, and CREATE VECTOR INDEX (#480 form B) ([#568](https://github.com/humemai/humemdb/pull/568)), 2026-12-15

## DuckDB copy and routing (behind the analytics feature, not in the wheel)

- Routing: a name the statement defines takes no type from a schema column of that name (#648, #649) ([#666](https://github.com/humemai/humemdb/pull/666)), 2026-12-18
- Routing tests from #634: detect a removed invalidation, no wait on a slow runner ([#642](https://github.com/humemai/humemdb/pull/642)), 2026-12-16
- Take the rebuild lock before removing a copy of another format, and read the format again under it (#629) ([#641](https://github.com/humemai/humemdb/pull/641)), 2026-12-16
- Routing follow-ups of #622: break-even on the catch-up snapshot, sizing, calibration bench ([#634](https://github.com/humemai/humemdb/pull/634)), 2026-12-16
- analytics: lint and test in parallel with a Cargo cache ([#633](https://github.com/humemai/humemdb/pull/633)), 2026-12-16
- Database::query chooses SQLite or the DuckDB copy per read, with a calibration kit (#616) ([#622](https://github.com/humemai/humemdb/pull/622)), 2026-12-16
- DuckDB copy: route a read to it when SQLite's answer is certain, else SQLite with the reason (#22) ([#614](https://github.com/humemai/humemdb/pull/614)), 2026-12-15
- DuckDB copy: change-log triggers and sidecar file, groundwork for routing (first slice of #22) ([#567](https://github.com/humemai/humemdb/pull/567)), 2026-12-15

## Speed

- Vector search: AVX2 vec1 beside the baseline, and a page cache that fits the index ([#586](https://github.com/humemai/humemdb/pull/586)), 2026-12-15
- executemany: prepare and check once per batch, not once per row (#579) ([#582](https://github.com/humemai/humemdb/pull/582)), 2026-12-15

## Python and install

- python -m humemdb: run each statement as its own transaction so VACUUM works (#660) ([#663](https://github.com/humemai/humemdb/pull/663)), 2026-12-17
- python: keep a cursor's rows when the Arrow stream fails; poll signals on the main thread only ([#662](https://github.com/humemai/humemdb/pull/662)), 2026-12-17

## Research and benchmark kits

- Kit for the rerun of the Python overhead audit (#575) ([#652](https://github.com/humemai/humemdb/pull/652)), 2026-12-17
- Study: FTS5 unicode61 vs porter on five BEIR sets (#615) ([#619](https://github.com/humemai/humemdb/pull/619)), 2026-12-15
- Fence test: template-database statements as DO blocks that reach the permission check (#602) ([#603](https://github.com/humemai/humemdb/pull/603)), 2026-12-15
- SQL forms kit (#480): score each answer in its own database, keep the time limit on the role ([#600](https://github.com/humemai/humemdb/pull/600)), 2026-12-15
- bench(96): file-backed audit of the Python binding against plain sqlite3 ([#580](https://github.com/humemai/humemdb/pull/580)), 2026-12-15

## CI and dependencies

- Bump taiki-e/install-action from 2.91.1 to 2.91.2 ([#664](https://github.com/humemai/humemdb/pull/664)), 2026-12-18
- ci: assign every new issue and pull request to the maintainer ([#667](https://github.com/humemai/humemdb/pull/667)), 2026-12-18
- Vendor design system 0.3.2 ([#665](https://github.com/humemai/humemdb/pull/665)), 2026-12-18
- Vendor design-system 0.3.1 (hint bubble clamp, formatting) ([#661](https://github.com/humemai/humemdb/pull/661)), 2026-12-17
- CodeRabbit: no auto-review on the owner's PRs (reviewed with the CLI before push) ([#659](https://github.com/humemai/humemdb/pull/659)), 2026-12-17
- CI: cache the duckdb-rebuild Cargo build and run lint beside smoke ([#647](https://github.com/humemai/humemdb/pull/647)), 2026-12-16
- Bump chrono from 0.4.45 to 0.4.46 ([#563](https://github.com/humemai/humemdb/pull/563)), 2026-12-15
- Bump cc from 1.13.0 to 1.14.0 ([#562](https://github.com/humemai/humemdb/pull/562)), 2026-12-15
- Bump taiki-e/install-action from 2.90.18 to 2.91.1 ([#561](https://github.com/humemai/humemdb/pull/561)), 2026-12-15

## Docs and notes

- Docs: one page that shows how to use each data model ([#673](https://github.com/humemai/humemdb/pull/673)), 2026-12-18
- docs: tiervec is Rust only (Java removed 2026-12-17, humemai/tiervec#651); past Java-era status marked ([#657](https://github.com/humemai/humemdb/pull/657)), 2026-12-18
- Docs: storage per data model, the timed confirmation and the decision of each row (#430) ([#655](https://github.com/humemai/humemdb/pull/655)), 2026-12-17
- Docs: DuckDB copy and routing exist behind the analytics feature, not in the wheel ([#654](https://github.com/humemai/humemdb/pull/654)), 2026-12-17
- Docs: routing is not built yet, and the full-text default tokenizer ([#625](https://github.com/humemai/humemdb/pull/625)), 2026-12-15
- STRICT migration recipe: run it as one transaction ([#597](https://github.com/humemai/humemdb/pull/597)), 2026-12-15
- docs: STRICT migration recipe drops and recreates uniqueness constraints ([#591](https://github.com/humemai/humemdb/pull/591)), 2026-12-15

