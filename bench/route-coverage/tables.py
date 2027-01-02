"""The tables of the SQL and Cypher report, from sql.jsonl and the *.res.json files: writes sql.md."""

import json
import collections

rows = [json.loads(l) for l in open("sql.jsonl")]
heavy = [r for r in rows if "sqlite_error" not in r and r["heavy"]]
n = len(heavy)
ok = [r for r in heavy if r["own"]["engine"] == "duckdb"]
ref = [r for r in heavy if r["own"]["engine"] != "duckdb"]
assert all(sum(r[l]["engine"] == "duckdb" for r in heavy) == len(ok) for l in ("own", "all"))
same = sum(r["own"]["vs"] == "same" for r in ok)
order = sum(r["own"]["vs"] == "same value" for r in ok)
assert same + order == len(ok)


def grp(m):
    for key, name in (
        ("group_concat", "`group_concat` (also `ORDER BY` inside it)"),
        ("ORDER BY` inside", "`group_concat` (also `ORDER BY` inside it)"),
        ("julianday", "date functions (`julianday`, `date`, `strftime` with `unixepoch`)"),
        ("function `date`", "date functions (`julianday`, `date`, `strftime` with `unixepoch`)"),
        ("`strftime` other", "date functions (`julianday`, `date`, `strftime` with `unixepoch`)"),
        ("sum of integers beside", "`SUM` of a condition or `CASE` of 0/1"),
        ("`sum` of DISTINCT", "`SUM` of a condition or `CASE` of 0/1"),
        ("a frame", "moving window frame (`2 PRECEDING`)"),
        ("compared exactly", "INTEGER compared with REAL"),
        ("`%`", "`%` operator"),
        ("branches have different", "`CASE`/`coalesce` mixing INTEGER and REAL"),
        ("WITH RECURSIVE", "`WITH RECURSIVE`"),
    ):
        if key in m:
            return name
    raise SystemExit(m)


c = collections.Counter(grp(r["own"]["reason"]) for r in ref)
lift = {
    "`group_concat` (also `ORDER BY` inside it)": 40,
    "date functions (`julianday`, `date`, `strftime` with `unixepoch`)": 33,
    "`SUM` of a condition or `CASE` of 0/1": 30,
    "moving window frame (`2 PRECEDING`)": 20,
    "INTEGER compared with REAL": 20,
    "`%` operator": 14,
    "`CASE`/`coalesce` mixing INTEGER and REAL": 7,
    "`WITH RECURSIVE`": 0,
}
duck = collections.Counter(r["duck"] for r in ref)


def res(t):
    return json.load(open(f"{t}.res.json"))


ic, bi, g, doc, bs, ics = (res(t) for t in ("ic", "bi", "g", "doc", "bisql", "icsql"))
on = lambda rs: sum(r["engine"] == "duckdb" for r in rs)
assert all(r["same"] for s in (ic, bi, g, doc, bs, ics) for r in s if r["engine"] == "duckdb")
bim = [r for r in bi if r["id"].split(".")[0] not in ("BI15", "BI19", "BI20")]
date = [r for r in bim if "copy=checks" in r["diag"]]
union = [r for r in bim if "copy=checks" not in r["diag"] and "Union" in r["plan"]]
assert len(date) + len(union) == len(bim) and all("Union" in r["plan"] for r in date)
assert all("key_seeded=true" in r["diag"] for r in ic)
broken = [r["id"] for rs in (ic, bim, g, doc, bs, ics) for r in rs if r["err"]]
assert not broken, f"these reads failed and are no refusals: {broken}"
agg = [r for r in doc if r["id"] in ("D12", "D14", "D16", "D17", "D18", "D19")]
pct = lambda a: f"{100 * a / n:.1f}%"
top = 103
out = [
    f"**Re-measured on `origin/main` at `1b36f188`: {len(ok)} of {n} analytic SQL statements ({pct(len(ok))}) may use DuckDB, up from 236 (26.9%) at `2216c049` and 305 (34.8%) at `34cef4c5`. No wrong answer. Analytic Cypher on labels like SNB's almost never gets there.**",
    "",
    f"Same 1,200 model-written statements, engine forced to DuckDB, small tables. All {len(ok)} give SQLite's values and types: {same} identically, and {order} (`UNION ALL` without `ORDER BY`) with the rows in another order. Of the {len(ref)} refused, plain DuckDB gives SQLite's answer on {duck['same'] + duck.get('same value', 0)}, another answer on {duck['different'] + duck.get('order', 0)}, and raises on {duck['raises']}.",
    "",
    "| why SQL is refused | statements | freed by this change alone |",
    "|---|---:|---:|",
]
out += [f"| {k} | {v} | {lift[k]} |" for k, v in c.most_common()]
out += [
    "",
    f'The three changes that free most are `group_concat`, the date functions, and `SUM` of a condition: together {top} statements, to {len(ok) + top} of {n} ({pct(len(ok) + top)}). "Freed" is an estimate: I replaced the construct with an allowed stand-in and asked the router again, so it shows that nothing else blocks the statement, not that a safe rule exists.',
    "",
    "**Cypher**, forced the same way:",
    "",
    "| reads MMDBBench has for HumemDB | reads | on DuckDB | why not |",
    "|---|---:|---:|---|",
    f"| SNB interactive complex, Cypher | {len(ic)} | {on(ic)} | all start from one node given by `id` |",
    f"| SNB BI, Cypher | {len(bim)} | {on(bim)} | {len(date)} read a datetime property (the read gets a check step), {len(union)} match several tables or an undirected relationship |",
    f"| graph lane G01 to G09 | {len(g)} | {on(g)} | 5 start from one node, 1 (G08) casts to `BLOB` |",
    f"| SNB statements sent as SQL | {len(bs) + len(ics)} | {on(bs) + on(ics)} | `CAST` to INTEGER, `WITH RECURSIVE`, `substr` of a non-column, `json_each` |",
    "",
    f"All {len(date)} datetime reads also match several tables, so fixing only one of the two frees none of them. Minimal reads confirm three causes: `(m:Post|Comment)`, `-[:K]-` between one label, and any `TIMESTAMPTZ` property (even `RETURN d.at, count(d)` with no filter) stay on SQLite, while a directed type with two label pairs and a named target may use DuckDB. BI15, BI19, and BI20 are writes and path procedures and are not counted. `CREATE PROPERTY GRAPH` is gone from `main`, so I declared the SNB graph with `CREATE NODE TABLE` and `CREATE REL TABLE` and wrote `:Message`, `:Place`, and `:Organisation` as label alternations. The data is the CI-sized SNB set.",
    "",
    "**Documents:**",
    "",
    "| statements over JSON | count | on DuckDB |",
    "|---|---:|---:|",
    f"| the analytic SQL set above that reads JSON | 0 of {n} | n/a |",
    f"| MMDBBench document reads that aggregate | {len(agg)} | {on(agg)} |",
    f"| all MMDBBench document reads | {len(doc)} | {on(doc)} (D01, by primary key) |",
    "",
    "Every aggregating document read is refused for `json_extract` or `json_each` (D18 as `substr` of one), as `docs/limits.md` says. No change to the router, and no speed was measured.",
]
open("sql.md", "w").write("\n".join(out) + "\n")
