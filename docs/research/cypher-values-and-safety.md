# Result values, explain, and safety

Research note, 2026-11-30, for issues #42 and #44. Nothing here is implemented yet.

**Decided, 2026-11-30 (the current decision, open to change):** result values carry an opaque `id()`, `explain` is an API call and not a query prefix, read-only mode comes per connection first, and refusals name the fix. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- If the open graph of [graph first use](graph-first-use.md) is accepted, an open node can have several labels, so its element id would name the open graph and the node id. Whether moving a name into a typed table may change ids has to be decided before ids are public. Unknown names, refused below, would be allowed there.
- [Engine prior work](engine-prior-work.md) recommends that `humemdb-cypher` also raise errors by making the SQL fail on purpose, for connections without registered functions.

## The value type

```rust
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    Node(Node),
    Relationship(Relationship),
    Path(Path),            // later
}                          // temporal values: later

pub struct ElementId { pub source: SourceId, pub key: Vec<Value> }   // label or type in the mapping, plus key values
pub struct Node { pub id: ElementId, pub labels: Vec<String>, pub properties: BTreeMap<String, Value> }
pub struct Relationship { pub id: ElementId, pub type_name: String, pub start: ElementId, pub end: ElementId, pub properties: BTreeMap<String, Value> }
```

The caller declares nothing: the compiled program carries the Cypher type of every result column and which SQL columns build it. A property that is null is absent from `properties`, as in Cypher. `id()` returns an opaque value built from the source and the key, not the database row id.

## Decoding

The type always comes from the plan, never from the database. SQLite reports no declared type for expression columns, stores booleans as integers, and its types are per value.

| result | SQLite | DuckDB | PostgreSQL |
|---|---|---|---|
| a node or relationship as a column | one SQL column per key and property, assembled in Rust | the same | the same |
| inside a list or map (`collect(p)`) | `json_group_array(json_object(...))` | native list of struct | `jsonb_agg(jsonb_build_object(...))` |
| boolean | integer 0 or 1, converted by the plan | native | native |
| integer | 64-bit | cast `sum` from 128-bit back to 64-bit | cast `sum` from `numeric` back to `bigint` |
| float | double | cast decimal literals to double | cast `numeric` to double; a whole float prints as an integer in `jsonb` |
| bytes inside a list | encode as hex (SQLite JSON refuses blobs) | native | encode |
| NaN, infinity inside a list | infinity is written as `9.0e+999`; NaN is already null | native | text in JSON, converted by the plan |

Observed (`experiments/cypher/safety_values.py` and `dialect_probe.py`):

| check | observed |
|---|---|
| values.sqlite.json_nodes | `[('[{"k":9007199254740993,"score":1.0,"flag":1,"name":null,"text":"é\\""}]',)]` |
| values.sqlite.column_types | `[('integer', 'real', 'integer', 'blob', 'null', 'integer')]` |
| values.sqlite.declared_type_of_expression | `(('a', None, None, None, None), ('b', None, None, None, None), ('c', None, None, None, None))` |
| values.duckdb.list_of_struct | `[([{'k': 9007199254740993, 'score': 1.0, 'flag': True, 'name': None}],)]` |
| values.duckdb.description | `['STRUCT(k INTEGER, v DOUBLE[])', 'BIGINT', 'HUGEINT', 'DOUBLE', 'DOUBLE', 'DECIMAL(2,1)']` |
| values.postgres.jsonb_nodes | `[('[{"k": 9007199254740993, "flag": true, "name": null, "score": 1}]',)]` |
| values.postgres.sum_type | `[('numeric', 'numeric', 'bigint', 'numeric')]` |
| values.duckdb.sum_type | `[('HUGEINT', 'DOUBLE', 'BIGINT', 'DECIMAL(2,1)')]` |
| values.sqlite.sum_types | `[('integer', 'real', 'integer', 'real')]` |

## Explain

`compile` returns the program without running it, so `explain` needs no database change. It contains: the Cypher text, the mapping version and dialect, every step with its SQL, its kind (read, write, guard) and its parameter names and types, the result columns, and notes (an inferred direction, a foreign key action that will fire, a join skipped because a reference is enforced). Parameter values are not part of it. Recommendation: an API call, not an `EXPLAIN` prefix in the query text, because in Cypher engines that word means the database's plan.

## Safety rules

1. Values reach SQL only as bound parameters. No literal from the query is pasted into SQL.
2. Identifiers come only from the mapping. A name in the query is looked up there and never copied into SQL. One function quotes them; names with a zero byte, or too long for the target, are refused.
3. On SQLite use backticks and also switch the double-quoted string fallback off.
4. One statement per prepare. The three drivers tested (apsw, the DuckDB Python package, psycopg) run a hidden second statement through their plain execute call, so batch execution is never used. The Rust drivers were not tested.
5. Read-only mode is enforced twice: the compiler refuses write clauses, and the connection is read-only (read-only open, or an authorizer). A "is this statement read-only" call is a third check and not the only one.
6. Limits on query length, tokens, nesting, path depth, and run time (interrupt).
7. A write that depends on a unique key is refused without one.
8. Error messages carry spans and names, never parameter values.

| check | observed |
|---|---|
| SQLite: one upsert meets a key twice, rows after | `[(1, 2)]` |
| DuckDB: the same | `[(1, 1)]` |
| PostgreSQL: the same | `CardinalityViolation: ON CONFLICT DO UPDATE command cannot affect row a second time` |
| SQLite driver, `SELECT 1; DROP TABLE victim` | `'second statement ran: victim dropped'` |
| DuckDB driver | `'second statement ran: victim dropped'` |
| PostgreSQL driver, no parameters | `'second statement ran: victim dropped'` |
| PostgreSQL driver, with a parameter | `SyntaxError: cannot insert multiple commands into a prepared statement` |
| SQLite with the double-quote fallback off, unknown name | `SQLError: no such column: "nosuch" - should this be a string literal in single-quotes?` |
| SQLite says read-only: `SELECT` | `True` |
| SQLite says read-only: `INSERT ... RETURNING` | `False` |
| SQLite says read-only: a writing `PRAGMA` | `False` |
| SQLite authorizer allowing reads only | `([(3,)], 'delete denied: not authorized')` |
| SQLite parameter limit | `32766` |

## Refusal list

| refused | when |
|---|---|
| unknown label, relationship type, or property | compile |
| a relationship pattern that resolves to no source, or ambiguously | compile |
| any feature marked `later` or `refused` in the support matrix, with its id | compile |
| comparison or arithmetic that needs ordering mixed types; mixed-type lists on DuckDB and PostgreSQL | compile |
| a write in read-only mode, or on DuckDB or PostgreSQL | compile |
| a write to a view or a source without a key | compile |
| `SET` or `REMOVE` on a key column, a relationship column, or a label | compile |
| `MERGE` without a unique constraint over the pattern's properties | compile |
| a path bound above the cap | compile |
| `DELETE` of a node that still has relationships | run, guard step |
| `DETACH DELETE` where a referencing column is `NOT NULL`; creating a second foreign key relationship from one row | run, guard step |
| a constraint violation, a timeout | run |

## Open for decision

1. The public value type above, with `id()` opaque (recommended)?
2. `explain` as an API call and not a query prefix (recommended)?
3. Should a database opened by HumemDB offer read-only mode as an option per query, per connection, or both (recommended: per connection first)?
