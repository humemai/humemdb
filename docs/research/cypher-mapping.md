# How tables become a graph, how the mapping is declared, and where it lives

Research note, 2026-11-30, for issues #32, #33, #34, and #15. Nothing here is implemented yet.

**Decided, 2026-11-30 (the current decision, open to change):** inference proposes and a format of `humemdb-cypher` overrides it, with no SQL/PGQ front end yet. Junction tables become relationships, and the mapping is stored in one table inside the SQLite file. See the [state of the research](../README.md#decided-on-2026-11-30).

**Changed 2026-12-08 (#444):** overrides use the standard SQL/PGQ `CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH`, parsed by HumemDB, in place of the format of our own that this note recommends. The reasons are in the [storage prior art](storage-prior-art.md#graph-in-established-database-products); `docs/mapping.md` has the grammar. The note below is unchanged, so its "override" means the DDL now.

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- [Graph storage designs](graph-storage-designs.md) ran this mapping (its design A) on SQLite, with plain SQL writes and foreign keys off. Deleting a person left 10 relationships pointing nowhere, a reused id inherited the old label, and the text `'0.95'` written to a `REAL` column became a number, which changed a later filter. Today's plan adds no triggers on the user's tables.
- That note and [graph first use](graph-first-use.md) recommend generic tables, on request, as a second source of the same mapping for names the schema does not have. Graph first use would then move a relationship type column, labels from a second table, and a JSON property column into the first mapping work ([#62](https://github.com/humemai/humemdb/issues/62)).
- The [landscape note](landscape.md) recommends a library over plain SQLite first. This note gives catalog reading, the metadata table, and the fingerprint check to `humemdb`, so a library-only release needs another owner for them ([#58](https://github.com/humemai/humemdb/issues/58)).

**Changed on 2026-11-30 ([#102](https://github.com/humemai/humemdb/issues/102)):** a node table may carry several labels, and every row carries all of them; one label may be on several tables, and matching it reads each of them as `UNION ALL`. A node is still one row of one table, so a relationship end names its table, not a label. The cost of the `UNION ALL` is measured in [#96](https://github.com/humemai/humemdb/issues/96).

## Recommendation

- The mapping is **data**: a list of node sources and relationship sources over the user's tables. No special tables.
- **Inference proposes, a declaration decides.** Inference reads the catalog once and returns a mapping in the same format a user writes. Queries never infer anything by themselves.
- The declaration is a small format of our own. SQL/PGQ can be a second front end later.
- `humemdb-cypher` takes a mapping value and does no I/O. `humemdb` reads the SQLite catalog, stores the mapping in one metadata table, and checks it when the file is opened.

## The model

| element | source | label or type | identity | properties |
|---|---|---|---|---|
| node | a table or view with a declared key | table name (or declared label) | label and key values | every column |
| relationship from an edge table | a table with a source reference and a destination reference | table name (or declared type) | type and key values | the other columns |
| relationship from a foreign key | one foreign key of a node table, from the row to the referenced row | the column name without a trailing `_id` (or declared) | type and the key of the source row | none |

Rules for inference, applied to each table in this order:

1. **No primary key and no unique constraint:** not mapped. A declaration can name a key.
2. **Junction table:** a key made of exactly the columns of two foreign keys. It becomes a relationship. The first key column is the source. This direction is a guess, so it is reported and can be changed. **Changed on 2026-11-30:** a junction table that another table references (TPC-H `PARTSUPP`, referenced by `LINEITEM`) stays a node, with a note that names the tables that reference it. A relationship cannot be the end of another relationship, so the older rule lost the reference from `LINEITEM`; as a node, every reference stays a relationship. An `AsRelationship` override can still make it a relationship, and then the references to it are dropped from the mapping.
3. **Two foreign keys but a key of its own, and nothing references it:** ambiguous. It stays a node (the safe choice, nothing is lost) and the report says it could be a relationship.
4. **Everything else with a key:** a node table.
5. Every foreign key of a node table becomes a relationship type. A composite foreign key is one relationship. A self reference is a relationship from a label to itself. Two keys to the same table give two types, named by their columns.

Further rules:

- Names keep the catalog spelling and are matched case-sensitively, as Cypher does. SQLite and DuckDB cannot hold two columns that differ only in case.
- The same relationship type may appear between several label pairs. A pattern that cannot be resolved to a unique set of sources is refused, or becomes a `UNION ALL` when every candidate has the properties the query uses.
- Key columns and columns that carry a foreign key relationship are readable properties, but `SET` and `REMOVE` on them are refused: changing them would change identity or move a relationship.
- Each property has a declared type in the mapping. SQLite stores booleans as integers and does not enforce column types unless the table is `STRICT`, so decoding follows the mapping and not the stored value.
- Foreign keys that the database does not enforce (SQLite by default) can still define relationships. The mapping records whether the reference is enforced, because only then may the planner skip a join.

Declared only, not inferred:

| need | declaration | version |
|---|---|---|
| a key or a reference the schema does not state | key, source reference, destination reference | 0 |
| rename a label, type, or property (LDBC columns are `m_creationdate` and so on) | alias | 0 |
| turn an ambiguous table into a relationship, or flip a direction | override | 0 |
| one label over several tables (`Message` is `post` and `comment`) | the same label on each table, a `UNION ALL` | 0 (2026-11-30, [#102](https://github.com/humemai/humemdb/issues/102)) |
| several labels on every row of one table (`entity_person` is `Entity:Person`) | the labels of the table | 0 (2026-11-30, [#102](https://github.com/humemai/humemdb/issues/102)) |
| several labels in one table, by row (`organisation.o_type`) | label with a filter | later |
| tables that share a key as multi-label nodes | shared key group | later |
| a JSON column of extra properties | dynamic property column | later |

Known gaps: polymorphic references (a type column plus an id column), lists stored in an array column used as relationships, relationships with three or more ends, and tables without any key.

## What inference finds on public schemas

Script: `experiments/cypher/infer.py`, on SQLite, DuckDB 2.0.1, and PostgreSQL 19. "Relationships missed" compares declared foreign keys with a reference list for the same logical schema (the richest declared variant, and the specification for TPC-H). "Name guesses" is a heuristic that matches column names against key names; it is only a suggestion and never applied.

| schema and source | tables | vertex tables | edge tables | foreign key edges | ambiguous | no key | relationships missed | name guesses |
|---|---|---|---|---|---|---|---|---|
| chinook/sqlite | 11 | 10 | 1 | 9 | 1 | 0 | 0 of 11 | 0 right, 0 other |
| sakila/sqlite | 16 | 14 | 2 | 18 | 0 | 0 | 0 of 22 | 0 right, 0 other |
| tpch/sqlite | 8 | 7 | 1 | 6 | 1 | 0 | 2 of 10 | 2 right, 0 other |
| northwind/sqlite | 13 | 10 | 3 | 7 | 0 | 0 | 0 of 13 | 0 right, 0 other |
| tpch/duckdb-dbgen | 8 | 0 | 0 | 0 | 0 | 8 | 10 of 10 | 0 right, 0 other |
| chinook/duckdb-attached-sqlite | 11 | 11 | 0 | 0 | 0 | 0 | 11 of 11 | 9 right, 0 other |
| chinook/postgres | 11 | 10 | 1 | 9 | 1 | 0 | 0 of 11 | 0 right, 0 other |
| northwind/postgres | 14 | 11 | 3 | 7 | 0 | 0 | 0 of 13 | 0 right, 0 other |
| pagila/postgres | 15 | 13 | 2 | 14 | 0 | 0 | 4 of 22 | 3 right, 0 other |
| ldbc-snb/postgres | 19 | 9 | 8 | 12 | 0 | 2 | 0 of 28 | 0 right, 2 other |
| ldbc-snb/postgres-no-fk-file | 19 | 17 | 0 | 0 | 0 | 2 | 28 of 28 | 19 right, 2 other |

What this shows:

- **Declared keys decide everything.** DuckDB's TPC-H generator creates 8 tables with no keys, so 8 of them cannot be mapped at all.
- **Read the catalog of the database that owns the tables.** Chinook has 11 relationships in SQLite. Seen through DuckDB's `sqlite` extension it shows no foreign key. In HumemDB the mapping must come from SQLite.
- **Name guessing is useful as a hint and unsafe as a rule.** Across all runs it recovered 33 missed relationships and made 4 guesses that the reference does not list (on LDBC, `post` and `comment` against `message`, counted once per variant). On the LDBC schema without its foreign key file it found 19 of 28. These schemas are consistently named, which flatters the guesser.
- **Partitioned tables hide keys.** Pagila declares the foreign keys of `payment` on its partitions only, and misses 4 relationships in total.
- **Ambiguous tables are real:** chinook/sqlite: InvoiceLine; tpch/sqlite: LINEITEM; chinook/postgres: invoice_line.
- Composite keys, composite foreign keys (TPC-H `lineitem` to `partsupp`), self references, and two references to one table all occur.
- The figures above are from `infer.py`, which applies the older rule 2. With the rule of 2026-11-30, the Rust inference (`crates/humemdb-cypher/src/mapping.rs`, test `tpch_keeps_partsupp_a_node_because_lineitem_references_it`) maps TPC-H on SQLite as 8 node tables, no edge table, and 8 foreign key relationships, with `PARTSUPP` reported as a referenced junction.

Rule changes these runs caused: compare and report names rather than guess them (one SQLite file calls a table `Regions` where PostgreSQL calls it `region`); read foreign keys from partitions or ask for a declaration; keep rule 3 as a report and not an automatic relationship.

## Declaration: the options

| option | verdict |
|---|---|
| infer only | rejected: fails on tables without keys, on schemas without foreign keys, and cannot name a label alias |
| declare only | rejected: most schemas above are mapped almost completely by inference, so writing it all by hand is waste |
| apply name guesses automatically | rejected: it misses relationships (19 of 28 found on LDBC without foreign keys) and proposed some that are not there (`post` and `comment` to `message`, which share a key as subtypes); a wrong relationship gives wrong answers silently |
| SQL/PGQ `CREATE PROPERTY GRAPH` as the language | rejected for now: PostgreSQL 19.0, SQLite 3.54.1, and DuckDB 2.0.1 all answer it with a syntax error (PostgreSQL: `syntax error at or near "PROPERTY"`), so we would parse it ourselves, and it describes reads |
| **infer, then override, in our own format** | **recommended** |

The format is the serialized form of the Rust `Mapping` value. A sketch (the names are not final):

```toml
version = 1

[[node]]
label = "person"
table = "person"
key = ["id"]

[[relationship]]
type = "city"            # from the foreign key person.city_id
from = { node = "person", columns = ["id"] }
to = { node = "city", columns = ["city_id"] }

[[relationship]]
type = "knows"
table = "knows"
key = ["id"]
from = { node = "person", columns = ["a"] }
to = { node = "person", columns = ["b"] }
```

## Where the mapping lives, and the contract between the crates

| step | owner |
|---|---|
| read the catalog (tables, columns, types, keys, foreign keys) into a plain `Catalog` value | `humemdb`, from SQLite |
| `Mapping::infer(&Catalog)`, overrides, validation against the catalog | `humemdb-cypher` |
| store the mapping and a fingerprint of the columns it uses, in one table inside the SQLite file | `humemdb` |
| refuse to run Cypher when the fingerprint no longer matches, and say which column changed | `humemdb` |
| `compile(query, &mapping, dialect, &options) -> Program` | `humemdb-cypher` |
| run the program, bind parameters, decode values | `humemdb` |

One metadata table keeps "one database file" true and travels with a copy of the file. It is not a graph table: dropping it loses the mapping and no data.

Routing of Cypher statements:

| statement | engine in version 0 | why |
|---|---|---|
| any write | SQLite, one transaction | the source of truth; DuckDB's foreign key behavior breaks graph writes (see the writes note) |
| read | SQLite | always fresh; no routing rule exists yet (#11) |
| read, later | the router of #11 may pick DuckDB for aggregations and long paths | measured in the paths note; the mapping still comes from SQLite |
| `explain` | none | compile only |

## Open for decision

1. Format and behavior: our own format with inference as a proposal (recommended), or SQL/PGQ syntax from the start?
2. Junction tables: infer them as relationships (recommended, with the guessed direction reported), or require a declaration?
3. Storing the mapping inside the SQLite file in one table (recommended), or in a file beside it?
