"""Write the mapping, semantics and writes, dialects and paths, values and safety, and conformance pages.

Run: uv run python render_rest.py <repo checkout> [comments.json]
     uv run python render_rest.py <repo checkout> --check   # write nothing, fail when a page differs (#146)
Every number in the pages comes from a file in results/ next to this script, except the TPC-H counts of
the Rust inference on the mapping page, which name the test that asserts them.
The pages are written from the templates below: edit a template and run the script, never the page by hand.
"""

import difflib
import json
import sys
from pathlib import Path

CHECK = "--check" in sys.argv
args = [a for a in sys.argv[1:] if a != "--check"]
repo = Path(args[0])
here = Path(__file__).resolve().parent
res = here / "results"


def load(n):
    return json.loads((res / n).read_text())


docs = repo / "docs/research"


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(str(c).replace("|", "\\|") for c in r) + " |" for r in rows]
    return "\n".join(out)


def page(name, template, values):
    for k, v in values.items():
        template = template.replace("«" + k + "»", str(v))
    assert "«" not in template, (name, template[template.index("«") :][:60])
    if not CHECK:
        (docs / name).write_text(template, encoding="utf-8")
        return
    have = (docs / name).read_text(encoding="utf-8")
    if have != template:
        drift.append(name)
        sys.stdout.writelines(
            difflib.unified_diff(
                have.splitlines(True), template.splitlines(True), f"docs/research/{name}", "render_rest.py output"
            )
        )


drift = []


infer = load("infer.json")
diff = load("diff.json")
paths = load("paths.json")
safety = load("safety.json")["checks"]
census = load("census.json")
OK = ("match", "both error", "both error, graph unchanged")
ENG = ("sqlite", "duckdb", "postgres")
probe = {
    n: load(n + ".json")
    for n in (
        "sqlite-3.54.1.0",
        "duckdb-2.0.1",
        "postgres-19",
        "sqlite-3.38.5.post1",
        "sqlite-3.44.2.0",
        "duckdb-1.1.3",
        "duckdb-1.4.5",
        "postgres-14",
        "postgres-18",
    )
}


def score(part, e):
    rows = diff[part]
    ok = sum(r["engine"][e]["sql"] in OK for r in rows)
    nv = [r for r in rows if "naive" in r["engine"][e]]
    bad = sum(r["engine"][e]["naive"] not in OK for r in nv)
    return ok, len(rows), bad, len(nv)


score_rows = []
for part, label in (("reads", "reads"), ("writes", "writes")):
    for e in ENG:
        ok, n, bad, nv = score(part, e)
        score_rows.append((label, e, f"{ok} of {n}", f"{bad} of {nv}"))
SCORES = table(["cases", "database", "proposed SQL agrees with Neo4j", "simple translation differs"], score_rows)
mg = [r for p in ("reads", "writes") for r in diff[p] if not r["ref"].get("memgraph_agrees", True)]
mg_art = [r["id"] for r in mg if "Multiple results with the same name" in str(r["ref"].get("memgraph"))]
mg_real = [r["id"] for r in mg if r["id"] not in mg_art]
N_READ, N_WRITE = len(diff["reads"]), len(diff["writes"])

# ------------------------------------------------------------------ mapping
inf_rows = []
for name, r in infer.items():
    inf_rows.append(
        (
            name,
            r["tables"],
            len(r["vertex"]),
            len(r["edge_table"]),
            r["fk_edges"],
            len(r["ambiguous"]),
            len(r["no_key"]),
            f"{r['missed']} of {r['reference_edges']}",
            f"{r['suggestions_recovering_missed']} right, {r['suggestions_not_in_reference']} other",
        )
    )
INF = table(
    [
        "schema and source",
        "tables",
        "vertex tables",
        "edge tables",
        "foreign key edges",
        "ambiguous",
        "no key",
        "relationships missed",
        "name guesses",
    ],
    inf_rows,
)
amb = "; ".join(f"{n}: {', '.join(r['ambiguous'])}" for n, r in infer.items() if r["ambiguous"])
fk0 = infer["tpch/duckdb-dbgen"]
att = infer["chinook/duckdb-attached-sqlite"]
nofk = infer["ldbc-snb/postgres-no-fk-file"]
pag = infer["pagila/postgres"]
tot_guess = sum(r["suggestions_recovering_missed"] for r in infer.values())
tot_other = sum(r["suggestions_not_in_reference"] for r in infer.values())
pg_syntax = probe["postgres-19"]["probes"]["g.create_property_graph"]["error"]

MAPPING = """# How tables become a graph, how the mapping is declared, and where it lives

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

«INF»

What this shows:

- **Declared keys decide everything.** DuckDB's TPC-H generator creates «fk0_tables» tables with no keys, so «fk0_nokey» of them cannot be mapped at all.
- **Read the catalog of the database that owns the tables.** Chinook has «att_ref» relationships in SQLite. Seen through DuckDB's `sqlite` extension it shows no foreign key. In HumemDB the mapping must come from SQLite.
- **Name guessing is useful as a hint and unsafe as a rule.** Across all runs it recovered «tot_guess» missed relationships and made «tot_other» guesses that the reference does not list (on LDBC, `post` and `comment` against `message`, counted once per variant). On the LDBC schema without its foreign key file it found «nofk_right» of «nofk_ref». These schemas are consistently named, which flatters the guesser.
- **Partitioned tables hide keys.** Pagila declares the foreign keys of `payment` on its partitions only, and misses «pag_missed» relationships in total.
- **Ambiguous tables are real:** «amb».
- Composite keys, composite foreign keys (TPC-H `lineitem` to `partsupp`), self references, and two references to one table all occur.
- The figures above are from `infer.py`, which applies the older rule 2. With the rule of 2026-11-30, the Rust inference (`crates/humemdb-cypher/src/mapping.rs`, test `tpch_keeps_partsupp_a_node_because_lineitem_references_it`) maps TPC-H on SQLite as 8 node tables, no edge table, and 8 foreign key relationships, with `PARTSUPP` reported as a referenced junction.

Rule changes these runs caused: compare and report names rather than guess them (one SQLite file calls a table `Regions` where PostgreSQL calls it `region`); read foreign keys from partitions or ask for a declaration; keep rule 3 as a report and not an automatic relationship.

## Declaration: the options

| option | verdict |
|---|---|
| infer only | rejected: fails on tables without keys, on schemas without foreign keys, and cannot name a label alias |
| declare only | rejected: most schemas above are mapped almost completely by inference, so writing it all by hand is waste |
| apply name guesses automatically | rejected: it misses relationships («nofk_right» of «nofk_ref» found on LDBC without foreign keys) and proposed some that are not there (`post` and `comment` to `message`, which share a key as subtypes); a wrong relationship gives wrong answers silently |
| SQL/PGQ `CREATE PROPERTY GRAPH` as the language | rejected for now: PostgreSQL 19.0, SQLite 3.54.1, and DuckDB 2.0.1 all answer it with a syntax error (PostgreSQL: `«pg_syntax»`), so we would parse it ourselves, and it describes reads |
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
"""
page(
    "cypher-mapping.md",
    MAPPING,
    {
        "INF": INF,
        "fk0_tables": fk0["tables"],
        "fk0_nokey": len(fk0["no_key"]),
        "att_ref": att["reference_edges"],
        "tot_guess": tot_guess,
        "tot_other": tot_other,
        "nofk_right": nofk["suggestions_recovering_missed"],
        "nofk_ref": nofk["reference_edges"],
        "pag_missed": pag["missed"],
        "amb": amb,
        "pg_syntax": pg_syntax.split(": ", 1)[1],
    },
)
assert att["declared_fks"] == 0

# ------------------------------------------------------------------ semantics and writes
IDIOM = {
    "uniq.one_pattern": "`r2.id <> r1.id` for every pair of relationships that could be the same",
    "uniq.comma_patterns": "the same condition across comma patterns",
    "uniq.two_clauses": "no condition between two `MATCH` clauses",
    "uniq.nodes_repeat": "no condition on nodes",
    "dir.undirected": "`UNION ALL` of both directions",
    "dir.undirected_selfloop": "the reverse branch adds `a <> b`",
    "multi.parallel": "never `DISTINCT` or `EXISTS` to join a bound relationship",
    "opt.whole_pattern": "`LEFT JOIN (inner join of the whole optional pattern)`",
    "opt.where_inside": "the predicate goes into `ON`",
    "opt.count": "`count(key)` for `count(r)`",
    "null.neq": "plain `<>`",
    "null.in_list": "plain `IN`",
    "order.asc": "always write `NULLS LAST`",
    "order.desc": "always write `NULLS FIRST`",
    "agg.collect_nulls": "`FILTER (WHERE x IS NOT NULL)`",
    "agg.collect_empty": "`coalesce(list, empty)` (DuckDB, PostgreSQL)",
    "agg.sum_empty": "`coalesce(sum(x), 0)`",
    "agg.group_by_node": "group by the node key, not the printed columns",
    "agg.distinct": "`count(DISTINCT key)`",
    "num.int_div": "`//` on DuckDB, `/` elsewhere",
    "num.div_zero": "native error on PostgreSQL, `//` on DuckDB; SQLite needs a registered function that raises",
    "num.mod_power": "`power()` as a float; cast float literals to double",
    "num.round": "`floor(x + 0.5)` on a double (PostgreSQL rounds a double half to even)",
    "type.int_vs_string": "decide at compile time: different types compare as false",
    "type.to_integer": "`TRY_CAST` on DuckDB; a guarded cast elsewhere",
    "str.starts_with": "`substr` comparison or `starts_with`, never `LIKE`",
    "str.contains_wildcard": "`instr` or `strpos`, never `LIKE`",
    "str.upper": "database function; SQLite needs a Unicode function registered (see below)",
    "str.substring": "add 1 to the start",
    "str.concat_number": "`||` with an explicit cast",
    "list.unwind": "`json_each` / `unnest`",
    "list.unwind_null": "the same",
    "list.in_param": "one list parameter: `json_each($x)`, `list_contains($x, v)`, `v = ANY($x)`",
    "list.index": "shift the index; negative indexes per dialect",
    "var.trail": "recursive CTE that carries the used relationship keys",
    "var.zero_length": "the start node as its own branch",
    "path.exists": "`NOT EXISTS`",
    "with.limit": "`WITH` is a sub-query",
}
rule_rows = []
for r in diff["reads"]:
    nd = [e for e in ENG if r["engine"][e].get("naive") not in OK + (None,)]
    bad = [e for e in ENG if r["engine"][e]["sql"] not in OK]
    rule_rows.append(
        (
            r["rule"],
            IDIOM[r["id"]],
            ", ".join(nd) or ("none" if "naive" in r["engine"]["sqlite"] else ""),
            ", ".join(bad),
        )
    )
RULES = table(["Cypher rule", "SQL", "simple translation differs on", "proposed SQL still differs on"], rule_rows)
wr_rows = []
for r in diff["writes"]:
    nd = [e for e in ENG if r["engine"][e].get("naive") not in OK + (None,)]
    bad = [e for e in ENG if r["engine"][e]["sql"] not in OK]
    wr_rows.append(
        (f"`{r['cypher']}`", r["rule"], "all three agree" if not bad else "differs: " + ", ".join(bad), ", ".join(nd))
    )
WRITES = table(["statement run", "rule", "proposed SQL", "simple translation differs on"], wr_rows)
r_ok = {e: score("reads", e) for e in ENG}
w_ok = {e: score("writes", e) for e in ENG}

SEM = """# Cypher semantics over SQL, and how writes translate

Research note, 2026-11-30, for issues #36 and #35. The SQL here is written by hand: there is no translator yet. The tables, relationship kinds, and node keys that these reads and writes act on are those of the [mapping model](cypher-mapping.md) ([#32](https://github.com/humemai/humemdb/issues/32)).

**Decided, 2026-11-30 (the current decision, open to change):** version 0 writes are SQLite only, `MERGE` is for one node covered by a unique constraint, and division by zero and overflow raise an error. Refusals name the fix, and names that the schema does not have may be written into generic tables made on request. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- Deciding type mismatches at compile time is not enough on SQLite, where one column can hold values of several types. In [graph storage designs](graph-storage-designs.md), after one property held `0.9`, `'certain'`, and `'0.95'`, the plain filter `confidence > 0.5` returned facts [1, 2, 3] in all four designs, where Cypher returns [3]. A compiler has to add a type test (`typeof` or `json_type`).
- Version 0 refuses unknown names, `SET n:Label`, and `MERGE` without a unique constraint. [Graph first use](graph-first-use.md) proposes to allow all three inside generic tables that a database asks for, and to keep the refusals elsewhere ([#62](https://github.com/humemai/humemdb/issues/62)).
- The [landscape note](landscape.md) would build writes only after outside users want the Cypher path, while [engine prior work](engine-prior-work.md) counts writes as part of the narrow gap ([#58](https://github.com/humemai/humemdb/issues/58)).
- 2026-12-01: writes over mapped tables moved into the first release ([#226](https://github.com/humemai/humemdb/issues/226)). An [outside survey](cypher-writes-survey.md) adds how Neo4j, SQLite, other engines, and agent frameworks treat writes.
- Raising on division by zero relies on a registered function. For connections without one, engine prior work proposes SQL that fails on purpose.

## How this was checked

`experiments/cypher/diff.py` loads one small graph into Neo4j 2026.10.2 and, as mapped tables, into SQLite 3.54.1, DuckDB 2.0.1, and PostgreSQL 19. It runs «n_read» read rules and «n_write» write statements and compares rows, or the whole graph after a write. The toy data has parallel relationships, a self loop, nulls, a non-ASCII name, a name with `%` and `_`, and an isolated node.

«SCORES»

## Read rules

«RULES»

Rules that need care beyond the table:

| topic | rule for version 0 |
|---|---|
| `upper`, `lower` | SQLite changes ASCII letters only (`upper('é')` stays `é`), unless it is built with ICU. The test case passes only because the name's non-ASCII letter is already a capital, so `humemdb` registers its own functions on SQLite |
| division by zero | SQLite returns null from `1/0`; register a function that raises, or document the difference. Recommendation: raise |
| integer overflow | SQLite turns an overflowing `+` into a float, DuckDB and PostgreSQL raise. Recommendation: raise, through the same functions |
| mixed types | a comparison between known different types compiles to false (or null for `<`). A property stored with several types is refused unless declared |
| ordering across types, `NaN` | refused: no database orders mixed values as Cypher does, and each treats `NaN = NaN` as true or turns it into null |
| lists of mixed types | refused on DuckDB and PostgreSQL, which reject them |
| regular expressions, temporal values, quantifiers, comprehensions | not in version 0 |

## Writes

Recommendation: version 0 writes on **SQLite only**. One Cypher statement is one transaction. All matches are read before the first write (saved in a temporary table), then the write clauses run in order, one statement per `SET` item.

| Cypher | edge table relationship | foreign key relationship | node |
|---|---|---|---|
| `CREATE` | `INSERT ... SELECT` over the matched rows | `UPDATE` the empty column; refused if it is already set | `INSERT`; the key is given or generated by the table |
| `SET x.p = v`, `SET x += map` | `UPDATE` | refused: it has no properties | `UPDATE`; key and relationship columns refused |
| `REMOVE x.p`, `SET x.p = null` | `UPDATE ... = NULL` | refused | `UPDATE ... = NULL` |
| `DELETE x` | `DELETE` the row | `UPDATE` the column to null | guard (any relationship, including its own foreign keys, aborts), then `DELETE` |
| `DETACH DELETE n` | `DELETE` incident rows | set referencing columns to null; refused if `NOT NULL` | after the relationships, `DELETE` |
| `MERGE` node | | | needs a unique constraint over exactly the pattern's properties: update for `ON MATCH`, else insert |
| `MERGE` relationship | later | later | |
| `SET n:Label`, `REMOVE n:Label` | | | refused: the label is the table |

Tested:

«WRITES»

Facts behind the choices:

- **SQLite reads its own partial update.** A single `UPDATE` with sub-queries on the same table saw rows it had already changed. It happens to give Neo4j's left-to-right result in the test above, and it must not be relied on. One statement per item is correct on all three.
- **DuckDB cannot run graph writes on tables with foreign keys.** In DuckDB 1.1.3, 1.4.5, and 2.0.1, deleting the relationship rows and then the node in one transaction fails, and updating a plain column of a referenced row fails. It also has no `ON DELETE CASCADE` and no savepoints.
- **A hidden cascade changes the graph.** The user's `ON DELETE` actions still apply. `explain` must list the actions of every table a statement writes, and `DELETE` keeps its guard.
- **Upsert is not `MERGE`.** `ON CONFLICT DO NOTHING ... RETURNING` returns no row for an existing key. One upsert statement that meets a key twice updates twice on SQLite, once on DuckDB, and fails on PostgreSQL. For several input rows, run `MERGE` row by row in input order.
- **SQLite gives out the id of a deleted last row again** unless the table uses `AUTOINCREMENT`, so an element id is only stable while the element exists.
- Constraint errors (`NOT NULL`, `CHECK`, unique, foreign key) are passed through with the Cypher span that caused them.

## Open for decision

1. Writes on SQLite only in version 0 (recommended)?
2. `MERGE`: only for one node covered by a unique constraint (recommended), or also relationships between bound nodes, which is safe on SQLite because it has one writer?
3. Division by zero and overflow on SQLite: raise as Cypher does through registered functions (recommended), or accept SQLite's results?
"""
page(
    "cypher-semantics-and-writes.md",
    SEM,
    {"n_read": N_READ, "n_write": N_WRITE, "SCORES": SCORES, "RULES": RULES, "WRITES": WRITES},
)

# ------------------------------------------------------------------ dialects and paths
FEATS = [
    ("rec.basic", "recursive CTE"),
    ("rec.cycle_clause", "`CYCLE` clause"),
    ("rec.using_key", "`USING KEY`"),
    ("rec.queue_order", "`ORDER BY` inside recursion"),
    ("rec.agg_in_step", "aggregate inside recursion"),
    ("rec.two_refs", "two references to the recursive table"),
    ("w.returning_update", "`UPDATE ... RETURNING`"),
    ("w.writable_cte", "`INSERT` inside a CTE"),
    ("w.upsert_update", "`ON CONFLICT DO UPDATE`"),
    ("w.upsert_partial_unique", "partial unique index upsert"),
    ("w.merge_stmt", "SQL `MERGE`"),
    ("w.savepoint", "savepoints"),
    ("w.auto_id_plain", "integer key fills itself"),
    ("w.auto_id_identity", "identity column"),
    ("w.fk_default_enforced", "foreign keys enforced by default (an orphan insert)"),
    ("w.fk_cascade", "`ON DELETE CASCADE`"),
    ("w.fk_delete_same_txn", "delete referencing rows then target, one transaction"),
    ("v.int_div", "`7/2`"),
    ("v.div_zero_int", "`1/0`"),
    ("v.round_neg_half", "`round(-2.5)` on a double"),
    ("v.int_overflow_add", "int64 overflow"),
    ("v.upper_nonascii", "`upper('é')`"),
    ("v.like_case", "`'Alice' LIKE 'a%'`"),
    ("v.cast_bad_int", "`CAST('abc' AS INTEGER)`"),
    ("v.col_int_vs_text", "integer column = `'abc'`"),
    ("o.null_order_asc", "nulls in ascending order"),
    ("o.null_order_desc", "nulls in descending order"),
    ("a.agg_list_order", "`ORDER BY` in a list aggregate"),
    ("a.agg_list_empty", "list aggregate of nothing"),
    ("a.is_distinct", "`IS NOT DISTINCT FROM`"),
    ("j.lateral", "`LATERAL`"),
    ("j.values_alias", "`VALUES ... AS t(a,b)`"),
    ("j.right_join", "`RIGHT JOIN`"),
    ("j.nested_optional", "left join of a joined group"),
    ("l.json_obj_types", "JSON of boolean, float, int64"),
    ("l.json_get", "`->>` on an integer"),
    ("l.jsonb", "binary JSON"),
    ("l.mixed_list", "mixed-type list"),
    ("p.named_dollar", "`$name` parameter"),
    ("i.unknown_dq", "unknown name in double quotes"),
    ("i.unknown_backtick", "unknown name in backticks"),
    ("i.case_fold_quoted", "quoted names ignore case"),
    ("i.long_identifier", "two long names equal in 63 bytes"),
    ("r.query_only", "write refused in read-only mode"),
    ("g.create_property_graph", "`CREATE PROPERTY GRAPH`"),
]


def cell(e):
    if e.get("na"):
        return "not run"
    if "timeout" in e:
        return "ran until interrupted"
    if "error" in e:
        return "error"
    t = json.dumps(e["rows"], ensure_ascii=False)
    return "ok" if len(t) > 40 else f"`{t}`"


def kind(e):
    return ("e" if "error" in e else "t" if "timeout" in e else "r", json.dumps(e.get("rows")))


cur = ("sqlite-3.54.1.0", "duckdb-2.0.1", "postgres-19")
old = {
    "sqlite-3.38.5.post1": 0,
    "sqlite-3.44.2.0": 0,
    "duckdb-1.1.3": 1,
    "duckdb-1.4.5": 1,
    "postgres-14": 2,
    "postgres-18": 2,
}
feat_rows = []
for pid, label in FEATS:
    c = [probe[n]["probes"][pid] for n in cur]
    changed = [probe[n]["version"] for n, i in old.items() if kind(probe[n]["probes"][pid]) != kind(c[i])]
    names = [
        ("SQLite " if n.startswith("sqlite") else "DuckDB " if n.startswith("duckdb") else "PostgreSQL ")
        + probe[n]["version"]
        for n, i in old.items()
        if kind(probe[n]["probes"][pid]) != kind(c[i])
    ]
    feat_rows.append((label, *[cell(x) for x in c], ", ".join(names)))
FEAT = table(
    [
        "feature or expression",
        "SQLite 3.54.1",
        "DuckDB 2.0.1",
        "PostgreSQL 19",
        "older versions that behave differently",
    ],
    feat_rows,
)
N_PROBES = len(probe[cur[0]]["probes"])


def p_get(n, e, form, k):
    m = [r for r in paths if r["n"] == n and r["engine"] == e and r["form"] == form and r["k"] == k]
    return m[0] if m else None


def ms(r, both=False):
    if r is None:
        return ""
    if "error" in r:
        return "timeout" if r["error"] == "timeout" else "error"

    def f(x):
        return f"{x:.2f}" if x < 10 else f"{x:.0f}"

    return f"{f(r['median_ms'])} ({f(r['max_ms'])})" if both else f(r["median_ms"])


var_rows = []
for n in (1000, 10000, 100000):
    for k in (2, 3, 4, 5, 6):
        count = p_get(n, "sqlite", "trails", k)
        c = sorted(count["results"])[len(count["results"]) // 2] if count and "results" in count else ""
        var_rows.append(
            (
                f"{n:,}",
                f"1..{k}",
                f"{c:,}" if c != "" else "",
                *[" / ".join(ms(p_get(n, e, f, k)) for f in ("trails", "unroll", "reach")) for e in ENG],
            )
        )
VAR = table(
    ["persons", "hops", "paths (median start)", "SQLite: trails / unroll / reach", "DuckDB", "PostgreSQL"], var_rows
)
sp_rows = []
for n in (1000, 10000, 100000):
    for form, label in (
        ("sp_cte", "recursive CTE with `LIMIT 1`"),
        ("sp_key", "DuckDB `USING KEY`"),
        ("sp_loop", "host loop, one side"),
        ("sp_bidi", "host loop, both sides"),
    ):
        sp_rows.append((f"{n:,}", label, *[ms(p_get(n, e, form, 15), True) for e in ENG]))
SP = table(["persons", "form", "SQLite", "DuckDB", "PostgreSQL"], sp_rows)


def b(e, f, k):
    return ms(p_get(100000, e, f, k))


DIA = """# SQLite, DuckDB, and PostgreSQL for a Cypher translator, and the cost of paths

Research note, 2026-11-30, for issues #41 and #37.

**Decided, 2026-11-30 (the current decision, open to change):** bounded paths are capped at 6 by default, and unbounded paths come later with an error at the cap. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged. The path proposals are extended by [the paths check](cypher-paths-checked.md) ([#37](https://github.com/humemai/humemdb/issues/37)):

- A cap of 6 does not bound the work: from a leaf of a hub of degree 1,000, `*1..4` already builds 1,000,001 trails. The check recommends a budget of 10 million rows of the recursion per statement, with an error when it is exceeded.
- For undirected recursion it recommends two recursive terms on SQLite and `UNION ALL` on DuckDB.
- DuckDB `USING KEY` is good on short paths and slow on long ones: 2,002 ms on a chain of 4,000, against 68 for the plain recursion.

## Feature table

`experiments/cypher/dialect_probe.py` runs «n_probes» small probes against SQLite 3.38.5, 3.44.2, and 3.54.1, DuckDB 1.1.3, 1.4.5, and 2.0.1, and PostgreSQL 14, 18, and 19. A cell shows the returned rows, `error`, or what happened. The full results are in `experiments/cypher/results/`.

«FEAT»

## Version floors

| database | floor to support | why | tested |
|---|---|---|---|
| SQLite | 3.45 | `ORDER BY` inside aggregates (not in 3.38.5), `jsonb`; `RETURNING` needs 3.35, `IS NOT DISTINCT FROM` and `RIGHT JOIN` 3.39 ([release notes](https://sqlite.org/changes.html)) | 3.38.5, 3.44.2, 3.54.1; 3.45 itself was not run |
| DuckDB | 1.4 | needs nothing newer for the read forms; `USING KEY` (not in 1.1.3) is optional | 1.1.3, 1.4.5, 2.0.1 |
| PostgreSQL | 14 | nothing in the read forms needs more | 14, 18, 19 |

HumemDB bundles its engines (#16), so the floors matter for users of `humemdb-cypher` alone.

## Where the renderer branches

| topic | decision |
|---|---|
| identifiers | one quoting function: backticks on SQLite (an unknown double-quoted name silently becomes a string), double quotes elsewhere; refuse names over 63 bytes for PostgreSQL |
| parameters | named on SQLite and DuckDB, numbered `$1` on PostgreSQL; a list is one parameter |
| nulls | always write `NULLS LAST` or `NULLS FIRST` |
| integers, floats | `//` on DuckDB; cast decimal literals to double; cast `sum` back to a 64-bit integer |
| strings | no `LIKE`; own `upper` and `lower` on SQLite |
| lists | JSON functions on SQLite, native lists on DuckDB, arrays on PostgreSQL; always `coalesce` an empty aggregate |
| recursion guard | text with `instr` on SQLite, `list_contains` on DuckDB, `<> ALL` on PostgreSQL |
| join order | `CROSS JOIN` on SQLite where the small side must drive (see below) |
| writes | `ON CONFLICT` and `RETURNING` are common ground; no writable CTE and no SQL `MERGE` |

## Paths

Graph: persons with 10 outgoing relationships each, skewed targets, fixed seed, indexes on both directions. `experiments/cypher/paths.py`. Times are milliseconds, median over 5 start persons, on a laptop that was doing other work at the same time, so read them as orders of magnitude. DuckDB used 4 threads. A time under a tenth of a millisecond is mostly statement overhead.

- **trails:** one row per path without a repeated relationship (Cypher's `*1..k`), recursive CTE.
- **unroll:** the same rows as a `UNION ALL` of fixed join chains.
- **reach:** distinct end nodes only.

«VAR»

Shortest path between 5 fixed pairs, bound 15, median (worst) in milliseconds. One pair has no path in the largest graph, and it sets the worst case.

«SP»

## Reading the numbers

- Cost follows the number of paths, which grows about tenfold per hop here. With 100,000 persons and 6 hops, trails take «s6» ms on SQLite, «d6» on DuckDB, and «p6» on PostgreSQL.
- At 100,000 persons the unrolled form was faster than the recursive one at every depth from 1 to 6 on all three databases (SQLite at 6 hops: «su6» against «s6» ms). On DuckDB the recursive form costs tens of milliseconds even for one hop.
- `count(DISTINCT end)` does not need paths. The reach form is bounded by nodes times depth. It is only valid when the query cannot see how many paths there are, and the start node needs its own check in undirected patterns.
- One recursive statement is fine for a typical shortest path and bad when there is none. The host-driven search from both sides stays flat: «sb» ms median on SQLite and «pb» on PostgreSQL at 100,000 persons.
- **SQLite needs the join order forced.** The same two-sided search without `CROSS JOIN` took «plain» ms (median) at 100,000 persons.

## Length and shortestPath, built (2026-12-18)

`length(path)`, `size(relationships(path))`, and `shortestPath()` with an upper bound run on SQLite ([#668](https://github.com/humemai/humemdb/issues/668)). One recursive SQL statement does the search, so no host loop and no new step kind are needed: the search is a clause like any other, and a later `WHERE`, `WITH`, or `ORDER BY` composes with it. The state row is the node, its key, and the depth. The recursive select is ordered by the depth when the search can stop early (SQLite leaves the order of its queue undefined without an `ORDER BY`), so the rows leave the queue level by level and a `LIMIT 1` stops at the first arrival. `UNION` drops a row that was already reached at the same depth, so a node is expanded at most once for each depth (at most `bound` times), never once for each path to it. A pure SQL search that expands a node exactly once is not possible, because `UNION` compares the whole row and the depth is part of it; the bound on the work is `bound * nodes`, and the test below holds it.

Rows visited, counted by the test `crates/humemdb-conformance/tests/paths_work.rs` (SQLite's own VM step counter for the statements; no timing). The graph has a hub of degree 2,000 (1,000 leaves joined both ways) and a chain of 20 nodes that nothing else reaches.

| Statement | Paths it lists | Rows of the search | VM steps |
|---|---|---|---|
| list from a leaf, `*1..3` | 2,000 | | 38,053 |
| list from a leaf, `*1..4` | 1,000,001 | | 19,030,080 |
| list from the hub, `*1..3` | 1,001,000 | | 16,034,042 |
| `min(length(path))` from a leaf, `*1..3` | | 1,003 | 128,254 |
| `min(length(path))` from a leaf, `*0..3` | | 2,002 | 182,200 |
| `min(length(path))` from a leaf, `*1..8` | | 4,005 | 322,360 |
| `shortestPath` leaf to leaf, bound 8, stop at the first arrival | | | 35,133 |
| the same without the stop | | | 221,281 |
| `shortestPath` with no path, bound 8 | | 4,005 | 205,239 |

The benchmark's G02 (`min(size(relationships(path)))` grouped by the end node, bound 3) and G03 (the same for one end, bound 8) both compile to the search. The listing grows with the paths: one more hop takes a leaf from 2,000 paths to 1,000,001. The rows of the search grow with the nodes and the bound: 1,003 at bound 3 and 4,005 at bound 8. On this small ball the search takes more VM steps than the listing at bound 3 (128,254 against 38,053), because it carries the depth and runs a second pass; it is the form that does not blow up. It is exact: the nine benchmark queries (G01 to G09) give the same rows as the SQL answers on a 60-person graph, and of the 109 cases of the conformance suite `paths` that Neo4j 2026.10.2 answered, 92 agree, 6 raise the same error, and 11 are refused with the fix.

What the search does not do, and falls back to listing paths (which is correct, only costlier): an undirected `min(length(path))` (a closed walk over one relationship is not a trail), a lower bound above 1, a path read in `WHERE` or `ORDER BY`, and an aggregate that counts paths. `shortestPath()` is refused, with the fix, when the nodes were matched in an earlier clause, when the bound is above 64, and when a relationship does not hold the whole key of both tables under an enforced reference.

The search also needs each reference column of a relationship to have the same type affinity as the key it references: SQLite compares an integer with a text that looks like it by the affinity of the column, and a state of the search is not a column, so a mismatch gives missing pairs, or one pair twice with two lengths. When a column is declared with another type than its key, `min(length(path))` lists the trails and `shortestPath()` is refused with the fix.

## Supported forms and limits (proposal)

| form | version | plan | limit |
|---|---|---|---|
| `*m..n`, `*0..n` | 0 | unroll up to 6 hops, recursive CTE above | `n` at most a cap, default 6; a larger bound is a compile error |
| `count(DISTINCT end)` over a bounded path | later | reach, only for a lower bound of 0 or 1 | as above |
| `*`, `*m..` | later | recursive CTE with a cap, or reach for `*0..` and `*1..` | reaching the cap is an error, never a silently shorter answer |
| `shortestPath` | later | two-sided host search | default depth 15 |
| `allShortestPaths` | later | the same search, keeping predecessors | not measured |

Every statement runs under a timeout through the database's interrupt call. A depth cap alone does not bound the work: DuckDB also accepts an aggregate inside recursion that never ends.

The conditions on reach come from [a later check](cypher-paths-checked.md), which compared these forms with a breadth-first search, found that undirected patterns also need a check for the start node, and recommends a row budget.

## Open for decision

The default cap for bounded paths (recommended: 6, raised by an option), and whether unbounded paths should ever run (recommended: yes, later, with a cap that raises an error).
"""
plain = [r for r in load("paths-plain-join.json") if r["n"] == 100000 and r["form"] == "sp_bidi"][0]["median_ms"]
assert plain > 100
for e in ENG:
    for k in range(1, 7):
        assert p_get(100000, e, "unroll", k)["median_ms"] <= p_get(100000, e, "trails", k)["median_ms"], (e, k)
page(
    "cypher-dialects-and-paths.md",
    DIA,
    {
        "n_probes": N_PROBES,
        "FEAT": FEAT,
        "VAR": VAR,
        "SP": SP,
        "s6": b("sqlite", "trails", 6),
        "d6": b("duckdb", "trails", 6),
        "p6": b("postgres", "trails", 6),
        "su6": b("sqlite", "unroll", 6),
        "plain": f"{plain:.0f}",
        "sb": b("sqlite", "sp_bidi", 15),
        "pb": b("postgres", "sp_bidi", 15),
    },
)

# ------------------------------------------------------------------ values and safety
chk_rows = []
for k, label in (
    ("upsert_same_key_twice.sqlite", "SQLite: one upsert meets a key twice, rows after"),
    ("upsert_same_key_twice.duckdb", "DuckDB: the same"),
    ("upsert_same_key_twice.postgres", "PostgreSQL: the same"),
    ("multi_statement.sqlite.apsw_execute", "SQLite driver, `SELECT 1; DROP TABLE victim`"),
    ("multi_statement.duckdb.execute", "DuckDB driver"),
    ("multi_statement.postgres.no_params", "PostgreSQL driver, no parameters"),
    ("multi_statement.postgres.with_params", "PostgreSQL driver, with a parameter"),
    ("sqlite.dqs_dml_off_unknown_name", "SQLite with the double-quote fallback off, unknown name"),
    ("sqlite.is_readonly[SELECT * FROM t]", "SQLite says read-only: `SELECT`"),
    ("sqlite.is_readonly[INSERT INTO t(k) VALUES (9) RETURNING k]", "SQLite says read-only: `INSERT ... RETURNING`"),
    ("sqlite.is_readonly[PRAGMA journal_mode=DELETE]", "SQLite says read-only: a writing `PRAGMA`"),
    ("sqlite.authorizer_read_only", "SQLite authorizer allowing reads only"),
    ("params.sqlite.max_variables", "SQLite parameter limit"),
):
    v = safety[k]
    chk_rows.append((label, "`" + (v.get("result") or v.get("error")).replace("`", "'")[:110] + "`"))
CHK = table(["check", "observed"], chk_rows)
val_rows = [
    (k, "`" + (v.get("result") or v.get("error")).replace("`", "'")[:150] + "`")
    for k, v in safety.items()
    if k.startswith("values.")
]
VAL = table(["check", "observed"], val_rows)

VS = """# Result values, explain, and safety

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

«VAL»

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

«CHK»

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
"""
page("cypher-values-and-safety.md", VS, {"VAL": VAL, "CHK": CHK})

# ------------------------------------------------------------------ conformance and testing
strat = census["strategies"]
kinds = census["kinds"]
total = census["scenarios"]
shape = census["setup_shape_counts"]
S = list(strat.values())
st_rows = [
    (
        "A: the harness creates one table per label from each scenario's setup",
        S[0],
        "the product's mapping model before #102; no multi-label node, no property with two types, no list property in setup",
    ),
    ("A, also without unlabeled nodes", S[1], "if there is no catch-all table for them"),
    (
        "B: one dynamic label column and a JSON property column",
        S[2],
        "tests a mapping users do not have; hides type and key behavior",
    ),
    ("C: read queries only, data loaded outside the library", S[3], "says nothing about writes"),
]
STRAT = table(["strategy", "scenarios it can represent", "what the number means"], st_rows)
temporal = census["by_group"]["expressions/temporal"]
quant = census["by_group"]["expressions/quantifier"]

CT = """# Conformance on a fixed schema, and how translations are tested

Research note, 2026-11-30, for issues #38 and #43.

**Decided, 2026-11-30 (the current decision, open to change):** four outcomes per TCK group and no single percentage, and Neo4j runs nightly in CI as the reference. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- [Engine prior work](engine-prior-work.md): ClickGraph reports 402 of 402 TCK read scenarios passing, yet its own comparison with Neo4j scored 353 correct and 94 wrong or failing. It recommends committing Neo4j results as expected files, so that pull requests compare without a server, and never reporting a TCK count without the differential result.
- Strategy B is said below to test a mapping users do not have. With the open graph of [graph first use](graph-first-use.md) they would have it, and that note recommends running both strategies ([#38](https://github.com/humemai/humemdb/issues/38)).

## The openCypher TCK

«total» scenarios after expanding outlines (`experiments/cypher/tck_census.py`). «setup» of them build a graph first, «nosetup» do not. «errors» expect an error. «writes» run a writing query. «unlabeled» of the setups create a node without a label, «multi» create a node with several labels.

«STRAT»

These counts say what each strategy can hold, not what passes.

## What counts as a passing scenario (proposal)

1. The harness builds tables and a mapping from the scenario's setup with its own small loader (strategy A). The setup never goes through the translator. Unlabeled nodes go to one catch-all node table.
2. The query is compiled against that mapping and run on SQLite. It passes only if the result matches (in order where the TCK says so), the side effects computed by comparing the tables before and after match, or the expected error is raised in the expected phase.
3. Every scenario gets exactly one outcome: passed, failed, unsupported (a matrix id), or not representable (with the reason). Nothing leaves the denominator.
4. Publish a table per TCK group with those four counts, split by with and without graph data. No single percentage. For scale: the temporal and quantifier groups alone hold «tq» of «total» scenarios, and a large part of the rest never touches a table.
5. A new failure fails CI. An unsupported scenario that starts to pass must be moved by updating the matrix.

## Test layers

| layer | what it catches | when |
|---|---|---|
| golden SQL per dialect for the supported matrix rows | unintended changes of the output | every pull request |
| the same query on SQLite, DuckDB, and PostgreSQL must give the same rows | dialect bugs, without a graph database | pull request (SQLite, DuckDB), nightly (PostgreSQL) |
| differential against Neo4j on fixed and random graphs | wrong meaning | nightly |
| TCK harness | coverage and errors | every pull request, SQLite |
| random queries generated from the supported grammar | combinations nobody wrote by hand | nightly |
| parser and compiler fuzzing | panics and hangs | nightly |
| mapping inference on the sample schemas | catalog reading | every pull request |

A translation **fails** when the multiset of rows differs, the order differs under `ORDER BY` (ties aside), one side raises and the other does not, or the graph after a write differs. Random graphs include parallel relationships, self loops, nulls, and non-ASCII text on purpose, because each of these separated a simple translation from a correct one.

Neo4j is the reference. A second engine is useful only as a prompt to read the specification: in the first run Memgraph differed on «mg_n» cases, of which «mg_art_n» came from how it names result columns and «mg_real_n» from behavior (`UNWIND null` raises there). The answer digests of the benchmark harness can compare larger results later.

## The first differential test

`experiments/cypher/diff.py`: «n_read» read rules and «n_write» write statements on a toy schema.

«SCORES»

It compares **hand-written** SQL, because the compiler does not exist. With #47 the same cases become the first tests of the crate, with the SQL coming from `compile`.

## Equivalence checking

Graphiti verifies translated queries for a subset of Cypher. I recommend not trying it now: it needs a formal statement of our subset, covers reads, and the failures found here (nulls, ordering, uniqueness, type rules, write order) show up in small differential tests. Revisit for the read core once it is stable.

## Open for decision

1. Count conformance as above: four outcomes per group, SQLite, no percentage (recommended)?
2. Run Neo4j nightly in CI as the reference (recommended), or only by hand before releases?
"""
page(
    "cypher-conformance-and-testing.md",
    CT,
    {
        "total": f"{total}",
        "setup": kinds["with setup"],
        "nosetup": total - kinds["with setup"],
        "errors": kinds["error expected"],
        "writes": kinds["write query"],
        "unlabeled": shape["unlabeled"],
        "multi": shape["multi_label"],
        "STRAT": STRAT,
        "tq": temporal + quant,
        "mg_n": len(mg),
        "mg_art_n": len(mg_art),
        "mg_real_n": len(mg_real),
        "n_read": N_READ,
        "n_write": N_WRITE,
        "SCORES": SCORES,
    },
)
assert mg_real == ["list.unwind_null"], mg_real

# ------------------------------------------------------------------ issue comments
import csv  # noqa: E402
import re  # noqa: E402

subset = (docs / "cypher-subset.md").read_text()
v0, nsnb, v01 = re.search(r"expresses \*\*(\d+) of (\d+)\*\*.*?gives (\d+) of", subset, re.S).groups()
arch = (docs / "cypher-architecture.md").read_text()
summ = load("parse-summary.json")["decypher"]
nrows = len(list(csv.reader((docs / "cypher-support-matrix.csv").open()))) - 1
U = "https://github.com/humemai/humemdb/blob/main/docs/research/"


def link(f):
    return f"[`{f}`]({U}{f})"


comments = {
    39: f"I wrote up a proposal in {link('cypher-subset.md')} with a matrix of {nrows} rows in {link('cypher-support-matrix.csv')}. Proposed version 0 expresses {v0} of {nsnb} LDBC SNB interactive reads; adding unbounded paths, `shortestPath`, and a `Message` label alias would give {v01}.\n\n**To decide:** keep version 0 as listed, or move those three into it? I recommend keeping it and doing them next. The CI check of the matrix waits for parser code (#46).",
    40: f"Proposal in {link('cypher-architecture.md')}. `decypher` accepts {summ['valid_ok']} of {summ['valid_total']} valid TCK queries and {summ['snb_ok']} of {summ['snb_total']} SNB queries, with 13 crates pulled in. It panics on a 5,000-term `OR` chain, so we need our own input limit first. Output of `compile` is a program of steps, not one SQL string.\n\n**To decide:** accept `decypher` (pinned, `rust-version` raised to 1.94, `open-cypher` as fallback) and the API sketch? I recommend yes.",
    32: f"Written model in {link('cypher-mapping.md')}: node tables need a key, junction tables become relationships, each foreign key is a relationship type, ambiguous tables stay nodes and are reported. Known gaps are listed there.\n\n**To decide:** infer junction tables as relationships with a reported, guessed direction (recommended), or require a declaration?",
    33: f"Proposal in {link('cypher-mapping.md')}: inference proposes a mapping, a declaration in our own small format overrides it, name guesses are only hints. PostgreSQL 19.0, SQLite 3.54.1, and DuckDB 2.0.1 all reject `CREATE PROPERTY GRAPH`.\n\n**To decide:** this, or SQL/PGQ syntax from the start? I recommend our own format first.",
    34: f"Results per schema and the rule changes are in {link('cypher-mapping.md')}. Short version: with declared keys, inference maps these schemas well; DuckDB's TPC-H generator declares no keys, so {len(fk0['no_key'])} of {fk0['tables']} tables cannot be mapped; a SQLite file seen through DuckDB shows no foreign keys; name guessing recovered {tot_guess} missed relationships and proposed {tot_other} others.",
    15: f"Contract and routing table in {link('cypher-mapping.md')}: `humemdb` reads the SQLite catalog and runs the program, `humemdb-cypher` infers, validates, and compiles without I/O, and in version 0 every Cypher statement runs on SQLite.\n\n**To decide:** store the mapping in one metadata table inside the SQLite file (recommended), or beside it? DuckDB routing waits for #11.",
    35: f"Table of write forms, SQL, and refusals in {link('cypher-semantics-and-writes.md')}. {w_ok['sqlite'][0]} of {w_ok['sqlite'][1]} write statements gave the same graph as Neo4j on each of the three databases (hand-written SQL). DuckDB fails to delete relationship rows and then the node in one transaction when foreign keys exist.\n\n**To decide:** writes on SQLite only, and `MERGE` only for a node covered by a unique constraint? I recommend both for version 0.",
    36: f"Rules, SQL per database, and refusals are in {link('cypher-semantics-and-writes.md')}. Against Neo4j the proposed SQL agreed on {r_ok['sqlite'][0]} of {r_ok['sqlite'][1]} rules on SQLite, {r_ok['duckdb'][0]} on DuckDB, and {r_ok['postgres'][0]} on PostgreSQL; the simple translation differed on {r_ok['sqlite'][2]}, {r_ok['duckdb'][2]}, and {r_ok['postgres'][2]} of the cases that have one. The SQLite exception is division by zero, discussed in #35.",
    37: f"Measured curves and proposed limits are in {link('cypher-dialects-and-paths.md')}. At 100,000 persons and 6 hops, trails take {b('sqlite', 'trails', 6)} ms on SQLite, {b('duckdb', 'trails', 6)} on DuckDB, and {b('postgres', 'trails', 6)} on PostgreSQL (laptop with other load, orders of magnitude only). For shortest paths a two-sided host search stays flat.\n\n**To decide:** default cap 6 for bounded paths, and unbounded paths later with a cap that raises an error? I recommend both.",
    41: f"Feature table over {N_PROBES} probes and nine database versions, floors, and branch points are in {link('cypher-dialects-and-paths.md')}.",
    42: f"Value type and decoding rules are in {link('cypher-values-and-safety.md')}. The main rule: types come from the compiled plan, never from the database.\n\n**To decide:** the public value type, with an opaque `id()`? I recommend yes.",
    44: f"Explain design, safety rules, and the refusal list are in {link('cypher-values-and-safety.md')}. The Python drivers I tested run a hidden second statement through their plain execute call, and SQLite turns an unknown double-quoted name into a string.\n\n**To decide:** `explain` as an API call (not a query prefix), and read-only mode per connection first? I recommend both.",
    38: f"Proposed counting rule and harness plan in {link('cypher-conformance-and-testing.md')}: tables generated per scenario, four outcomes per TCK group, no single percentage. Table-per-label can represent {S[0]} of {total} scenarios; temporal and quantifier scenarios alone are {temporal + quant}.\n\n**To decide:** count it this way? I recommend yes.",
    43: f"Test strategy in {link('cypher-conformance-and-testing.md')} and a first differential test (`experiments/cypher/diff.py`) with {N_READ} read rules and {N_WRITE} writes against Neo4j. It compares hand-written SQL, so I leave this open until the same cases run through the compiler (#47).\n\n**To decide:** Neo4j as a nightly CI reference? I recommend yes.",
}
if CHECK:
    if drift:
        sys.exit(
            f"{', '.join(drift)} differ from the templates in render_rest.py: move the edit into the template, then run it without --check"
        )
    print("pages match the templates")
    sys.exit(0)
if len(args) > 1:
    Path(args[1]).write_text(json.dumps(comments, indent=1))
print("pages written; comments", len(comments), "v0", v0, "of", nsnb)
print(score_rows)
print("tot_guess", tot_guess, "tot_other", tot_other, "w", {e: w_ok[e][:2] for e in ENG})
