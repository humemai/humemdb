# Latency at scale of the graph storage designs (humemdb#429, part of #430)

Measures the four designs of the [graph storage designs note](../../docs/research/graph-storage-designs.md) on SQLite, at 100k and 1M nodes (relationships about three times the nodes), with an agent memory workload. The timed study is a kit under the benchmark notes; its figures go to #429.

| design | what it is | where it runs |
|---|---|---|
| `a` | a table per label and per relationship type, the junction tables HumemDB maps today | hand-written SQL (`sql` arm; `sqla` is the same after `ANALYZE`, untimed) and HumemDB's Cypher (`hdb` arm) |
| `b-json`, `b-jsonb`, `b-genstored`, `b-genvirtual`, `b-typed` | generic tables `node`, `node_label`, `edge`; properties as JSON text, JSONB, JSON plus a `STORED` or `VIRTUAL` generated column with an index, or typed columns | hand-written SQL |
| `c` | typed tables behind a registry `_node`, a table per relationship type | hand-written SQL |
| `c2` | typed node tables behind `_node`, one `_edge` table, a property table per type | hand-written SQL |

Added after the [prior art survey](../../docs/research/storage-prior-art.md) (#438), each a variant in `src/variants.rs`:

| design | what it is |
|---|---|
| `b-eav` | B with the properties as rows `(node_id, key, value)` (the JSON is gone), a partial index on the `name` rows |
| `b-intern` | B with labels, types, and property keys as integers, and a `dict` table to read them back |
| `b-relprop` | B without a type column: the relation name is a property, as in Graphiti's single `RELATES_TO` type; indexes on `(src, name, dst)` and `(dst, name, src)` |
| `b-first` | B with the first label as a column of `node`, and the second (`entity`, on every node) in `node_label` |
| `b-ml` | B with both labels (the label and `entity`) in `node_label`: the baseline of `b-first` |
| `b-adj`, `c2-adj` | B and C2 with a persistent adjacency table (`WITHOUT ROWID`, out and in) in place of the covering indexes on `(src, type, dst)` and `(dst, type, src)` |
| `c-gid` | C with the table of a node inside its id (the table number in the upper 24 bits, the key in the lower 40), no registry |
| `b-sup-<P>-<full\|partial>` | B with `valid_at` and `invalid_at` on the relationships, P percent of them superseded, and an index on `(src, type, dst)` that is full or partial (`WHERE invalid_at IS NULL`); the index is built by `run` before the timed queries, not in the fixture. Queries: `hop1` and `hop2` and `anyhop` with `invalid_at IS NULL`, and `hop1_all` without it |

The type-count arm (`make-growth`, `growth`): A, B, C, and C2 over 100k nodes and 300k relationships spread over 10, 100, or 1,000 types (half as many labels), with one hop, two hops, an untyped hop from a node of known label, an untyped hop from an unknown label (every type), the delete of a node, the schema objects, and the first query on a new connection.

Only `a` exists in HumemDB, so only `a` has the `hdb` arm (the same questions as Cypher through `Database::cypher`, answers checked against the SQL). The others are plain SQL, as written for the note. Triggers of C and C2 are not in the 100k and 1M fixtures; the schema-growth fixtures (`make-growth`) have them.

| file | what it is |
|---|---|
| `src/main.rs` | `make <design> <nodes> <out.db>` (deterministic fixture, byte for byte), `run <db> <design> <nodes> <sql\|sqla\|hdb> <rep> <out.jsonl> [--k-scale F]` (one repetition: first query after open, then every query, the samples in nanoseconds, VM steps, checksum, file size, peak RSS), `make-growth` and `growth` (many labels and types: schema objects, first query on a new connection, an untyped hop, a node delete) |
| `references.py` | the reference engines outside HumemDB, version-pinned: LadybugDB and DuckDB with DuckPGQ (its CSR stands in for the per-query CSR candidate), loaded from the `a` fixture and asked the same questions with the same samples and checksums |
| `report.py` | the tables, the bootstrap intervals and the validity checks |
| `kit/` | the starting point of the next timed kit: `run_ab.sh` and `pin.sh` with the defects of #542 fixed (a `flock` for the whole run, a refusal to reuse an output folder, end counters before the report, a kit-private work folder, an A/A arm over every design and the `sqla` arm) and `kit.env.example`; the kits of #429 under `docs/research/experiments/graph-scale-429/` are the record of what ran and stay as they are |
| `test_make_fixtures.sh` | scripted check of `kit/make_fixtures.sh` with a fake binary: smoke fixtures built, a second preparation refused by the lock, a manifest that omits a fixture refused (#553) |
| `smoke.sh` | the smallest scale, as CI runs it (`.github/workflows/graph-scale.yml`) |

Queries (every design returns the same answer, by checksum): `point` (one message by id), `label_count`, `filter_idx` and `filter_noidx` (a property filter with and without an index: `name` is indexed, `alias` never), `filter_jx` (B with JSON: `json_extract` against an index made on `->>`), `hop1` (a person's messages), `hop2` (their sessions), `anyhop` (every relationship out of a person, whatever its type), `path13` (`KNOWS*1..3`), `shortest` (the fewest hops between two people at most three apart, the same recursion; not in the `hdb` arm), `insert` (a message and its `in_session` edge, one transaction) and `update` (one property of one message). The first query after open is the first `point`, timed from the open of the file (page cache warm: not a disk read).

A new design is a variant of `D` in `src/main.rs`: its schema in `make`, its statements in `read_sql` and `write_stmts`. Nothing else knows the designs.

## Validity (written before any timed run)

A repetition counts only when: V1 it ran on the cores of its lane (`Cpus_allowed_list` equals the lane's cpus); V2 the throttle counters of those cpus did not grow during the run; V3 no other lane or job ran at its start; V4 in the A/A arm (the same designs and fixtures again, as separate repetitions), the medians of the p50 of every cell with a p50 of at least 100 microseconds differ by less than 10 percent from the main arm, else the cell is marked noisy and not read; V5 every design gives the same answer to every read query (the `b-sup` designs: within one share superseded), else the query is reported wrong for that design and not timed. Figures are the median over repetitions of the per-repetition p50 and p99, with a bootstrap 95 percent interval of the repetitions. Smoke and dry runs make no timing claim. Each repetition runs on a fresh copy of the fixture (the file is written by the run), the designs in turn within a repetition so drift is spread.
