"""Write the subset page, the architecture page and the support matrix from the result files.

Run: uv run python render_subset.py <repo checkout> <work dir holding dl-tck, dl-snb, pcases, parser-eval>
Every number in the two pages comes from a result file or is computed here.
"""

import csv
import io
import json
import re
import subprocess
import sys
from pathlib import Path

repo, work = Path(sys.argv[1]), Path(sys.argv[2])
here = Path(__file__).resolve().parent
sys.path.insert(0, str(here))
import tck_census as tc  # noqa: E402

res = here / "results" if (here / "results").is_dir() else here / "out"

# ---------------------------------------------------------------- the matrix
# id, feature, status, census tags counted in the TCK, Neo4j lists it as Cypher only, note
M = [
    ("read.match.node", "MATCH of a node pattern with one label", "first", [], "", ""),
    ("read.match.rel", "directed relationship patterns and fixed-length chains", "first", [], "", "relationship-unique within one MATCH"),
    ("read.match.undirected", "undirected relationship patterns", "first", ["undirected rel"], "", "a self loop matches once"),
    ("read.match.comma", "several patterns in one MATCH", "first", [], "", "uniqueness spans all of them"),
    ("read.match.type_alternation", "relationship type alternation [:A|B]", "v0", ["type alternation"], "", "UNION ALL over the edge sources"),
    ("read.match.unlabeled", "node pattern without a label", "first", [], "", "only where the relationship type fixes the label; otherwise refused in version 0"),
    ("read.match.label_alias", "one label over several tables (for example Message)", "v0", [], "", "built 2026-11-30 as the same label on each table, read with UNION ALL (#102)"),
    ("read.match.multi_label", "multi-label patterns (n:A:B)", "v0", ["multi-label pattern"], "", "built 2026-11-30 for tables whose every row carries all the labels (#102); a label with a filter and tables that share a key stay later"),
    ("read.values.point", "point values", "later", [], "", "a point property is stored as JSON text and a statement that reads one is refused (#102); decided 2026-11-30: they stay out until a schema from outside the project needs them"),
    ("read.optional", "OPTIONAL MATCH", "v0", ["OPTIONAL MATCH"], "", "the whole pattern is optional"),
    ("read.where", "WHERE with comparisons, AND, OR, XOR, NOT, IS NULL, IN", "first", ["WHERE", "IS NULL"], "", "three-valued logic"),
    ("read.where.string", "STARTS WITH, ENDS WITH, CONTAINS", "first", ["string predicate"], "yes", "never LIKE"),
    ("read.where.pattern", "pattern predicates in WHERE", "v0", ["pattern predicate"], "", "semi join"),
    ("read.where.exists_subquery", "EXISTS { } subqueries", "v0", ["exists subquery"], "", "one pattern with an optional WHERE; a full subquery is refused"),
    ("read.where.regex", "regular expressions =~", "later", ["regex"], "yes", "SQLite has no REGEXP function of its own"),
    ("read.return", "RETURN of properties, aliases, DISTINCT", "first", ["DISTINCT"], "", ""),
    ("read.return.entity", "whole node and relationship values", "v0", [], "", "see the result values page"),
    ("read.order", "ORDER BY, SKIP, LIMIT", "first", ["ORDER BY", "SKIP", "LIMIT"], "", "null sorts as the largest value"),
    ("read.aggregation", "count, sum, avg, min, max, collect", "first", ["aggregation", "collect"], "", "implicit grouping"),
    ("read.params", "parameters $name", "first", ["parameter"], "", "always bound, never inlined"),
    ("read.with", "WITH, with aggregation, WHERE, ORDER BY, LIMIT", "v0", ["WITH"], "", ""),
    ("read.unwind", "UNWIND", "v0", ["UNWIND"], "", "null gives no row"),
    ("read.case", "CASE", "v0", ["CASE"], "", ""),
    ("read.functions.scalar", "coalesce, toInteger, toFloat, toString, size, head, abs, floor, round, substring, toUpper, toLower, trim, replace, split", "v0", [], "", "Cypher meaning, not the SQL function of the same name"),
    ("read.functions.graph", "id, labels, type, keys, properties, startNode, endNode", "v0", ["labels()", "type()", "id()", "properties/keys()"], "", "id() is an opaque element id; inside a map from properties(), a date or datetime comes tagged with its type (#104)"),
    ("read.functions.element_id", "elementId", "v0", [], "", "Neo4j's name for the same opaque id as id()"),
    ("read.map_list", "list and map literals, indexing, map projection in RETURN", "v0", [], "", "mixed-type lists refused on DuckDB and PostgreSQL"),
    ("read.var_length.bounded", "variable length with an upper bound *m..n", "v0", ["var-length"], "", "relationship-unique; the bound is at most the configured cap; the types may join different tables, one UNION ALL branch per chain of hops (#104)"),
    ("read.var_length.unbounded", "variable length without an upper bound", "later", ["var-length unbounded"], "", "needs a depth cap that raises, never truncates"),
    ("read.shortest_path", "shortestPath", "later", ["shortestPath"], "", "host-driven search"),
    ("read.all_shortest", "allShortestPaths", "later", [], "", ""),
    ("read.named_path", "named paths and length, nodes, relationships", "later", ["named path", "path functions"], "", ""),
    ("read.list_comprehension", "list comprehensions", "v0", ["list comprehension"], "yes", "built (#939): [x IN list WHERE predicate | projection], both parts optional, in reads and in the values of writes; refused: an aggregation inside the brackets, a list that mixes booleans, lists, or maps with other values, and bytes or vectors as elements"),
    ("read.pattern_comprehension", "pattern comprehensions", "later", ["pattern comprehension"], "", ""),
    ("read.quantifier", "all, any, none, single", "later", ["quantifier"], "", ""),
    ("read.reduce", "reduce", "later", ["reduce"], "yes", ""),
    ("read.temporal", "temporal values and functions", "later", ["temporal"], "", "no common type across the three databases was designed yet"),
    ("read.union", "UNION, UNION ALL", "v0", ["UNION"], "", "built (#939): between reads, as one SQL statement; refused: a part that writes, nodes or relationships under UNION, and a column whose parts give values that SQL would read differently"),
    ("read.call", "CALL procedures", "refused", ["CALL"], "", ""),
    ("read.call.search", "search procedures named as in Neo4j", "v0", [], "", "db.index.fulltext.queryNodes over FTS5 (bm25; on a trigram table a LIKE fallback below three characters) and db.index.vector.queryNodes over vec1, on indexes declared in the mapping (#85); the index name is a literal and the arguments read no variable of an earlier clause; the relationship forms are refused"),
    ("read.functions.vector_similarity", "vector.similarity.cosine()", "refused", [], "", "refused in version 0; the refusal names db.index.vector.queryNodes"),
    ("read.search_clause", "the SEARCH subclause (vector index)", "v0", [], "", "the vector form with a filter inside it (#160): MATCH (n:Label) SEARCH n IN (VECTOR INDEX name FOR $v [WHERE filter] LIMIT k) [SCORE AS s] [WHERE hits] over a vec1 index; the k nearest of the rows that pass the filter; the index name is a literal, one node pattern with one label, no SKIP; the full-text form is refused and names db.index.fulltext.queryNodes; the plan (rank the rows selected, or rank the index) is picked by the count of rows the filter selects"),
    ("write.create.node", "CREATE of a node", "v0", ["CREATE"], "", "SQLite only; the key must be given or generated by the table"),
    ("write.create.rel", "CREATE of a relationship between bound or new nodes", "v0", [], "", "SQLite only"),
    ("write.set.property", "SET n.p = value, SET n += map", "v0", ["SET"], "", "key and edge columns refused"),
    ("write.set.replace", "SET n = map", "later", [], "", "would clear every column not named"),
    ("write.set.label", "SET n:Label, REMOVE n:Label", "refused", [], "", "the label is the table"),
    ("write.remove.property", "REMOVE n.p", "v0", ["REMOVE"], "", "sets the column to null"),
    ("write.delete", "DELETE", "v0", ["DELETE"], "", "refused while relationships exist"),
    ("write.detach_delete", "DETACH DELETE", "v0", ["DETACH DELETE"], "", "refused where a referencing column is NOT NULL"),
    ("write.merge.node", "MERGE of one node on a unique key, ON CREATE, ON MATCH", "v0", ["MERGE"], "yes", "last write step; refused without a unique constraint"),
    ("write.merge.rel", "MERGE of relationships and longer patterns", "later", [], "yes", ""),
    ("write.multipart", "several writing parts joined by WITH", "later", [], "", ""),
    ("write.duckdb_postgres", "writes on DuckDB or PostgreSQL", "refused", [], "", "version 0 writes on SQLite only"),
    ("schema.index.create", "CREATE INDEX ... IF NOT EXISTS on a property of a mapped label", "v0", [], "", "compiles to CREATE INDEX IF NOT EXISTS (#113); SQLite's IF NOT EXISTS is silent, so no notice says that the index was there"),
    ("schema.constraint.unique", "CREATE CONSTRAINT for uniqueness on a property of a mapped label", "v0", [], "", "compiles to a check and CREATE UNIQUE INDEX IF NOT EXISTS (#113); fails as Neo4j does on duplicate values"),
    ("schema.index.vector_fulltext", "vector and full-text index forms of CREATE INDEX", "later", [], "", "with the search scope"),
    ("schema.drop.own", "DROP INDEX and DROP CONSTRAINT on what HumemDB created", "v0", [], "", "only indexes and constraints made by CREATE INDEX or CREATE CONSTRAINT, recorded in the mapping table"),
    ("schema.drop.user", "DROP INDEX and DROP CONSTRAINT on the user's own SQLite indexes", "refused", [], "", "the refusal names the fix: drop the index in SQL"),
    ("schema.show", "SHOW INDEXES and SHOW CONSTRAINTS", "later", [], "", "read-only, answered from the SQLite catalog in Neo4j's column shape; no framework in the corpus sends them before CREATE"),
]
IDS = {m[0] for m in M}

# ---------------------------------------------------------------- TCK
tck = work / "dl-tck" / "openCypher" / "tck"
graphs = {g.stem: g.read_text() for g in (tck / "graphs").rglob("*.cypher")}
scen = []
for f in sorted((tck / "features").rglob("*.feature")):
    for sc in tc.parse_feature(f):
        for e in tc.expand(sc):
            q = "\n".join(e["query"])
            t = tc.tags(q)
            st = tc.strip_literals(q)
            if re.search(r"\breduce\s*\(", st, re.I):
                t.add("reduce")
            setups = list(e["setup"]) + ([graphs[e["graph"]]] if e["graph"] in graphs else [])
            sh = tc.setup_shape(setups, by_label_set=True)
            scen.append({"tags": t, "data": bool(setups), "write": bool(re.search(r"\b(CREATE|MERGE|SET|REMOVE|DELETE)\b", st, re.I)),
                         "error": e["error"] is not None,
                         "repr": not (sh["conflict"] or sh["list_or_map"] or sh["unwind_or_computed"])})
n_all = len(scen)
blocked = {tag for m in M if m[2] in ("later", "refused") for tag in m[3]}
first_blocked = {tag for m in M if m[2] != "first" for tag in m[3]}
bounds = []
for label, blk, writes in (("first slice (reads)", first_blocked | {"CREATE", "MERGE", "SET", "REMOVE", "DELETE"}, False), ("version 0, reads", blocked, False), ("version 0, writes", blocked, True)):
    sel = [s for s in scen if s["write"] == writes and not (s["tags"] & blk) and s["repr"]]
    bounds.append((label, len(sel), sum(s["data"] for s in sel), sum(not s["data"] for s in sel), sum(s["error"] for s in sel)))

# ---------------------------------------------------------------- SNB reads
snb_dir = work / "dl-snb" / "ldbc_snb_interactive_v1_impls" / "cypher" / "queries"
tag_to_id = {tag: m[0] for m in M for tag in m[3]}
snb = []
reads = [f"interactive-short-{i}" for i in range(1, 8)] + [f"interactive-complex-{i}" for i in range(1, 15)]
for name in reads:
    text = (snb_dir / f"{name}.cypher").read_text()
    st = tc.strip_literals(text)
    need = {tag_to_id[t] for t in tc.tags(text) if t in tag_to_id and tag_to_id[t].startswith("read.")}
    if re.search(r"\ballShortestPaths\s*\(", st, re.I):
        need.add("read.all_shortest")
    if re.search(r"\breduce\s*\(", st, re.I):
        need.add("read.reduce")
    if re.search(r":Message\b", st):
        need.add("read.match.label_alias")
    if re.search(r"\bdatetime\s*\(", st, re.I):
        need.add("read.temporal")
    if re.search(r"\[\s*\w+\s+IN\s[^\]]*\|", st, re.I):
        need.add("read.list_comprehension")
    status = {m[0]: m[2] for m in M}
    later = sorted(i for i in need if status[i] in ("later", "refused"))
    snb.append((name.replace("interactive-", ""), later))
n_v0 = sum(not x for _, x in snb)
paths_only = {"read.var_length.unbounded", "read.shortest_path"}
n_v01 = sum(set(x) <= paths_only for _, x in snb)
blockers = {}
for _, x in snb:
    for i in x:
        blockers[i] = blockers.get(i, 0) + 1

buf = io.StringIO()
w = csv.writer(buf, lineterminator="\n")
w.writerow(["id", "feature", "status", "tck_scenarios_using_it", "snb_reads_blocked_by_it", "neo4j_lists_as_cypher_only", "note"])
for i, feat, status, tags, gql, note in M:
    count = sum(bool(s["tags"] & set(tags)) for s in scen) if tags else ""
    w.writerow([i, feat, status, count, blockers.get(i, "") if status != "first" else "", gql, note])
(repo / "docs/research/cypher-support-matrix.csv").write_text(buf.getvalue())


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(str(c).replace("|", "\\|") for c in r) + " |" for r in rows]
    return "\n".join(out)


def feats(status):
    return "\n".join(f"- {m[1]} (`{m[0]}`)" for m in M if m[2] == status)


groups = {}
for f in sorted((tck / "features").rglob("*.feature")):
    parts = f.relative_to(tck / "features").parts
    g = parts[1].split(".")[0] if len(parts) == 2 else parts[1]
    groups[f"{parts[0]}/{g}"] = groups.get(f"{parts[0]}/{g}", 0) + sum(len(tc.expand(s)) for s in tc.parse_feature(f))
top = sorted(groups.items(), key=lambda x: -x[1])[:5]
tck_rev = subprocess.run(["git", "-C", str(tck.parent), "log", "-1", "--format=%h (%cs)"], capture_output=True, text=True).stdout.strip()
snb_rev = subprocess.run(["git", "-C", str(snb_dir.parents[1]), "log", "-1", "--format=%h (%cs)"], capture_output=True, text=True).stdout.strip()

SUBSET = f"""# The first Cypher subset and the support matrix

Research note, 2026-11-30, for issue #39. The matrix is `cypher-support-matrix.csv`, one row per feature. Nothing here is implemented yet.

**Decided, 2026-11-30 (the current decision, open to change):** version 0 stays as listed, and unbounded paths, `shortestPath`, and the `Message` label alias come next. The grammar stays standard openCypher with no extensions of its own, and search is exposed as `CALL` procedures named as in Neo4j. The matrix lists search procedures as later, with the search scope, and keeps refusing other `CALL` procedures. From the [agent Cypher corpus](experiments/agent-cypher/README.md): `elementId()` is the same opaque id as `id()`; `CREATE INDEX ... IF NOT EXISTS` on a property of a mapped label creates the SQLite index, and `CREATE CONSTRAINT` for uniqueness creates a unique index, while the vector and full-text index forms wait for the search scope; `vector.similarity.cosine()` and the `SEARCH` clause are refused, and the refusal names `db.index.vector.queryNodes`. `SHOW INDEXES` and `SHOW CONSTRAINTS` are answered from the SQLite catalog in Neo4j's column shape, later, since no framework in the corpus sends them before `CREATE`; `DROP INDEX` and `DROP CONSTRAINT` work only on what HumemDB created through `CREATE INDEX` or `CREATE CONSTRAINT`, recorded in the mapping table, and are refused with the fix for the user's own SQLite indexes. Writes wait until three schemas or users from outside the project want the Cypher path, so the write rows marked `v0` are the rules for when writes are built. See the [state of the research](../README.md#decided-on-2026-11-30).

## Recommendation

1. Support openCypher syntax as the TCK tests it, in two steps. The **first slice** is what the parser and planner issues (#46, #47) build. **Version 0** adds the rest of the read core and writes on SQLite (#48).
2. Everything else is `later` or `refused`. An unsupported query fails at compile time with the matrix id of the feature, so the error and the matrix cannot disagree.
3. When the first parser code lands, CI checks that every row marked supported names at least one test, and that every `Unsupported` error uses an id from the file. That check cannot exist yet.

## First slice

{feats("first")}

## Added in version 0

{feats("v0")}

## Later

{feats("later")}

## Refused

{feats("refused")}

## LDBC SNB interactive reads

Version 0 as listed expresses **{n_v0} of {len(snb)}** read queries of the Cypher implementation ([ldbc_snb_interactive_v1_impls](https://github.com/ldbc/ldbc_snb_interactive_v1_impls) at {snb_rev}). Adding unbounded paths and `shortestPath` gives {n_v01} of {len(snb)}. A query counts when no feature it uses is `later` or `refused`. The features are found by pattern matching on the query text, so this is a census and not a run.

{table(["query", "needs beyond version 0"], [(q, ", ".join(f"`{i}`" for i in x) or "nothing") for q, x in snb])}

The smallest set that expresses all of them is much larger than a first version: it includes `reduce`, list comprehensions, temporal values, and all shortest paths.

## openCypher TCK

The TCK at {tck_rev} has {n_all} scenarios after expanding scenario outlines. The five largest groups are {", ".join(f"`{g}` ({c})" for g, c in top)}.

The table gives an **upper bound**: scenarios whose query uses no excluded feature and whose setup fits the mapping: a table per label set, with a label on every table that carries it. Passing them still has to be shown ([conformance note](cypher-conformance-and-testing.md)).

{table(["step", "scenarios at most", "with graph data", "without graph data", "of them expecting an error"], bounds)}

A large share of these scenarios builds no graph, so they test expression meaning and not the mapping. This is why counts are published per group and never as one percentage.

## GQL

The issue asks for a subset of both openCypher and GQL (ISO/IEC 39075:2024). I did not read the ISO text. Neo4j's page on [Cypher features outside GQL](https://neo4j.com/docs/cypher-manual/current/appendix/gql-conformance/additional-cypher/) lists `MERGE`, the string comparison operators, list comprehensions, and `reduce()` among them, and the matrix marks those rows. So "a subset of both" does not hold exactly: `STARTS WITH`, `ENDS WITH`, `CONTAINS` and `MERGE` are too useful to drop. Recommendation: follow openCypher, mark the Cypher-only rows, and add GQL spellings later where they are pure syntax.

## Open for decision

Is version 0 the set above ({n_v0} of {len(snb)} SNB reads), or should unbounded paths and `shortestPath` move into it ({n_v01} of {len(snb)})? Recommendation: keep version 0 as listed and take those two next. Each needs its own design (a depth cap that raises, and a host-driven search), and neither blocks the first slice. The label alias moved into version 0 when it was built on 2026-11-30 (#102).

## Reproduce

`experiments/cypher/tck_census.py` and `experiments/cypher/render_subset.py` (the run commands are in their docstrings).
"""
(repo / "docs/research/cypher-subset.md").write_text(SUBSET)

# ---------------------------------------------------------------- architecture page
summ = json.loads((res / "parse-summary.json").read_text())
crates = json.loads((res / "crates.json").read_text())
limits_file = res / "parser-limits.json"
binary = work / "parser-eval/target/release/parser-eval"
limit_cases = [("200 nested parentheses", "paren200"), ("20,000 nested parentheses", "paren20000"), ("OR chain of 100 terms", "or100"), ("OR chain of 500 terms", "or500"), ("OR chain of 5,000 terms", "or5000")]
if binary.exists():
    lim = {}
    for _, c in limit_cases:
        for p in ("decypher", "open-cypher", "uni-cypher"):
            r = subprocess.run([str(binary), "one", p, str(work / "pcases" / f"{c}.cypher")], capture_output=True, text=True, timeout=60)
            parts = r.stdout.split("\n")[0].split("\t")
            lim[f"{p}/{c}"] = parts[1] if len(parts) > 1 else f"process ended (code {r.returncode})"
    limits_file.write_text(json.dumps(lim, indent=1))
lim = json.loads(limits_file.read_text())
legacy = json.loads((res / "legacy.json").read_text())
order = ["decypher", "open-cypher", "uni-cypher", "cyrs-syntax", "kyu-parser", "drasi-query-cypher", "cypher-parser"]
rows = []
for p in order:
    s, c = summ[p], crates[p]
    rows.append((f"`{p}` {c['version']}", f"{s['valid_ok']} of {s['valid_total']}", f"{s['snb_ok']} of {s['snb_total']}", f"{s['syntax_err_rejected']} of {s['syntax_err_total']}", c.get("deps", "not counted"), c["msrv"] or "not declared", c["license"], c["releases"], c["updated"]))
leg_rows = []
for k, v in legacy.items():
    leg_rows.append((f"`{v['cypher']}`", f"`{v['sql']}`" if "sql" in v else f"refused: {v['error'].split(': ', 1)[1]}"))

ARCH = f"""# humemdb-cypher architecture: parser, plan, renderers and API

Research note, 2026-11-30, for issue #40. Nothing here is implemented yet.

**Decided, 2026-11-30 (the current decision, open to change):** `decypher`, pinned, with `rust-version` raised to 1.94 and `open-cypher` as fallback, and `compile` returning a program of steps. The parser choice is provisional until the credibility audit ([#67](https://github.com/humemai/humemdb/issues/67)) and the A/B test are in. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- [Engine prior work](engine-prior-work.md) recommends an explicit binding stage between parser and plan (each name resolved once against its clause, `OPTIONAL MATCH` as one operator, no pass that edits SQL after it is assembled), keeping `decypher`, and running the harness once on the `opencypher` crate, published in July 2026 and not in the table below.
- "`humemdb` runs it" assumes the database layer exists. The [landscape note](landscape.md) recommends a library over plain SQLite first ([#58](https://github.com/humemai/humemdb/issues/58)).

## Recommendation

- **Parser:** use [`decypher`](https://crates.io/crates/decypher) pinned to `={crates['decypher']['version']}`, used by one module only (`syntax`), which lowers its tree into our own. Replacing the parser then changes one module.
- **Our own limits come first:** refuse a query over a length and token limit before the parser sees it.
- **Intermediate form:** a small relational algebra over the mapping, not SQL text.
- **Output:** a program of one or more steps, not one SQL string.
- **No database dependency** in `humemdb-cypher`. It takes a mapping and returns a program; `humemdb` runs it.

## Parser candidates

Every query of the openCypher TCK and the LDBC SNB interactive Cypher queries was parsed with each crate's public entry point. "Valid accepted" counts the TCK queries that are not expected to raise a compile-time syntax error. The harness is `experiments/cypher/parser-eval/`.

{table(["crate", "valid accepted", "SNB accepted", "expected syntax errors rejected", "crates it pulls in", "MSRV", "licence", "releases", "last release"], rows)}

How to read it:

- Three crates accept all but one valid TCK query: `decypher`, `open-cypher`, and `uni-cypher`. The others are out.
- The strong parsers reject few of the "syntax error" scenarios because most of those are errors of meaning (an undefined variable, an aggregation where none is allowed). Those belong to our resolver, whichever parser we take.
- `open-cypher` fails SNB complex queries {" and ".join(x.replace("complex-", "") for x in sorted(summ["open-cypher"]["snb_fail"], key=lambda n: int(n.split("-")[1]))) or "none"}.
- `uni-cypher` is the parser of a whole database (Uni): it pulls in {crates['uni-cypher']['deps']} crates, and its syntax tree file mentions no source spans, which a resolver needs for good errors.

Hostile input, default stack of the main thread:

{table(["input"] + ["`decypher`", "`open-cypher`", "`uni-cypher`"], [[label] + [lim[f"{p}/{c}"] for p in ("decypher", "open-cypher", "uni-cypher")] for label, c in limit_cases])}

`decypher` stops at 256 levels of nesting with a clear error, and a long `OR` chain counts as nesting. A very long chain makes it panic. A library must not panic on input, so the token limit above is required, and a panic should be reported to the crate's author before we depend on it.

Why `decypher`: typed tree with spans, error messages that point at the line and column with the expected token, few dependencies, and a nesting limit. The risk is real: a young crate with one main author. Its minimum Rust version is {crates['decypher']['msrv']}, so the workspace `rust-version` (1.85 today) would rise to it. The fallback is `open-cypher`. Writing our own parser is not worth it now: the grammar is large and none of our open questions are about parsing.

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

pub struct Program {{
    pub steps: Vec<Step>,          // run in order, writes inside one transaction
    pub parameters: Vec<Parameter>,// name and expected type
    pub columns: Vec<Column>,      // result names, Cypher types, how to build them from SQL columns
    pub access: Access,            // ReadOnly or ReadWrite
    pub notes: Vec<Note>,          // for example an inferred edge direction
}}

pub enum Step {{
    Query {{ sql: String, binds: Vec<Bind> }},
    Execute {{ sql: String, binds: Vec<Bind> }},
    Refuse {{ sql: String, binds: Vec<Bind>, reason: RefusalCode }}, // any row aborts
    Search(ShortestPathSearch),    // later
}}

pub enum Error {{
    Syntax {{ span: Span, message: String }},
    Semantic {{ span: Span, code: SemanticCode }},
    Unsupported {{ span: Span, feature: &'static str }}, // an id of the support matrix
    Mapping(MappingError),
}}
```

## One worked example

`MATCH (p:person) OPTIONAL MATCH (p)-[r:knows]->(f) WHERE r.since > 2020 RETURN p.id, f.id` over tables `person(id, ...)` and `knows(id, a, b, since)`:

```sql
SELECT p.id, r.b FROM person p LEFT JOIN knows r ON r.a = p.id AND r.since > 2020
```

The plan is `LeftJoin(NodeScan(p), Filter(Expand(p, knows, out), r.since > 2020))` followed by a projection. The renderer may drop the join to `person f` because only the key of `f` is used and the foreign key guarantees the row; it may do that only when the mapping says the reference is enforced. This statement is the same on all three databases and returned the same rows as Neo4j in the differential test.

## What the earlier Python CypherGlot did

The Python version on the `legacy/main` branch of the archived `humemai/cypherglot` repository parsed with a vendored openCypher ANTLR grammar, validated an admitted subset, normalized it into a graph-relational form, and lowered it through SQLGlot to SQL over tables it generated itself (`cg_node_*`, `cg_edge_*`), one stored label per node. Five queries compiled with it:

{table(["Cypher", "SQLite output or refusal"], leg_rows)}

What carries over: the phases, the explicit admitted subset, lowering short bounded paths to fixed joins, and comparing against Neo4j. What does not: the generated schema (this version maps the user's tables), and two behaviors visible above that differ from Cypher. The two-hop path has no condition that the two relationships differ, and `ORDER BY` has no null placement, so SQLite puts nulls first where Cypher puts them last.

## Open for decision

Accept `decypher` as a dependency (with the version pin, the raised `rust-version`, and the fallback), and the API shape above? Recommendation: yes. The API is not published, so it can still change while #46 and #47 are built.
"""
(repo / "docs/research/cypher-architecture.md").write_text(ARCH)
print("SNB v0", n_v0, "v0.1", n_v01, "of", len(snb))
print("bounds", bounds)
print("blockers", blockers)
print("limits", lim)
