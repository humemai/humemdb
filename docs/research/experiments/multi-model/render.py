"""Fills the marked tables of docs/research/multi-model-demand.md from results/.

    uv run --no-project python docs/research/experiments/multi-model/render.py render
    uv run --no-project python docs/research/experiments/multi-model/render.py check

render replaces everything between <!-- table:NAME --> and <!-- /table:NAME -->. check lists the
numbers in the note (outside the generated tables) that do not occur in any results file, so each
one can be looked at by hand. Only the standard library is used.
"""

import datetime
import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
RES = HERE / "results"
NOTE = HERE.parent.parent / "multi-model-demand.md"
TODAY = datetime.date(2026, 11, 30)

figures = json.loads((RES / "figures.json").read_text())
issues = json.loads((RES / "issues.json").read_text())
issues2 = json.loads((RES / "issues2.json").read_text())
cap = (RES / "capability.txt").read_text().splitlines()
geo_lines = (RES / "geo.txt").read_text().splitlines() if (RES / "geo.txt").exists() else []
probe_default = (RES / "rusqlite-probe-default.txt").read_text().splitlines() if (RES / "rusqlite-probe-default.txt").exists() else []
probe_flags = (RES / "rusqlite-probe-flags.txt").read_text().splitlines() if (RES / "rusqlite-probe-flags.txt").exists() else []


def code_plans(line):
    line = re.sub(r"(plans?: )(.*)$", r"\1`\2`", line)
    return re.sub(r"(bytes by object: )(.*)$", r"\1`\2`", line)


def md(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(str(c).replace("|", "\\|") for c in row) + " |" for row in rows]
    return "\n".join(out)


def n(value):
    return "-" if value is None else f"{value:,}"


def pct(a, b, digits=1):
    share = 100 * a / b
    return f"{share:.{max(digits, 2) if share < 1 else digits}f}%"


def age(iso):
    return (TODAY - datetime.date.fromisoformat(iso)).days


# ---------------------------------------------------------------- projects
LICENCE = {
    "simple (FTS5 tokenizer)": "MIT or GPL-3.0-or-later (LICENSE text)",
    "TimescaleDB": "Apache-2.0 and Timescale License (LICENSE text)",
    "pgvector": "PostgreSQL License (LICENSE text)",
    "GDAL": "MIT-style, several licences inside (LICENSE.TXT)",
    "ArangoDB": "BSL 1.1 (LICENSE text)",
}
TAGS_ONLY = {"PostGIS", "pgvector", "DuckDB spatial", "ArangoDB"}
COPYLEFT = ("AGPL", "GPL", "LGPL", "BSL", "Timescale")


def project_rows():
    rows = []
    for label, r in figures["projects"].items():
        if "repo" not in r:
            continue
        licence = LICENCE.get(label, r.get("license"))
        flags = [f for f in r["flags"] if not (f == "no-licence" and label in LICENCE) and not (f == "old-release" and label in TAGS_ONLY)]
        if any(word in (licence or "") for word in COPYLEFT) and "MIT or" not in (licence or ""):
            flags.append("licence-terms")
        release = "tags only" if label in TAGS_ONLY else (f"{r['release']} ({r['release_date']})" if r.get("release") else "none")
        use = []
        if r.get("pypi_month") is not None:
            use.append(f"PyPI {n(r['pypi_month'])}/month")
        if r.get("crate_90d") is not None:
            use.append(f"crates {n(r['crate_90d'])}/90 days, {n(r.get('crate_dependents'))} dependents")
        issues_open = "-" if r.get("open_issues") in (None, 0) and label == "PostGIS" else n(r.get("open_issues"))
        rows.append([
            f"[{label}](https://github.com/{r['repo']})", licence, f"{r['last_commit']}; {n(r['commits_since'])}", release,
            issues_open, f"{r.get('people_5plus')} ({int(100 * (r.get('top_share') or 0))}% top)", "; ".join(use) or "-", ", ".join(flags) or "none",
        ])
    spatialite_age = age("2023-08-04")
    rows.append([
        "[SpatiaLite](https://www.gaia-gis.it/fossil/libspatialite/index)", "MPL 1.1, GPL-2.0-or-later, or LGPL-2.1-or-later (your choice)", "not measured (Fossil)",
        "5.1.0 (2023-08-04)", "-", "not measured", "Homebrew installs below", f"old-release ({n(spatialite_age)} days)",
    ])
    return md(["project", "licence", "last commit; commits since 2026-09-01", "latest release", "open issues", "people with 5+ commits", "downloads", "flags"], rows)


# ------------------------------------------------------------------ usage
def docker_rows():
    d = figures["docker"]
    base = d["library/postgres"]["pulls"]
    order = [("library/postgres", "PostgreSQL"), ("postgis/postgis", "PostGIS image"), ("timescale/timescaledb", "TimescaleDB image"),
             ("timescale/timescaledb-ha", "TimescaleDB HA image"), ("pgvector/pgvector", "pgvector image"), ("library/influxdb", "InfluxDB"),
             ("questdb/questdb", "QuestDB"), ("qdrant/qdrant", "Qdrant"), ("library/mongo", "MongoDB"), ("library/redis", "Redis"),
             ("library/neo4j", "Neo4j"), ("library/arangodb", "ArangoDB"), ("surrealdb/surrealdb", "SurrealDB"),
             ("opensearchproject/opensearch", "OpenSearch"), ("getmeili/meilisearch", "Meilisearch"), ("typesense/typesense", "Typesense")]
    rows = [[f"{label} (`{key}`)", f"{d[key]['pulls'] / 1e6:,.1f}", pct(d[key]["pulls"], base), d[key]["registered"]] for key, label in order]
    return md(["image", "pulls, millions", "share of the PostgreSQL image", "registered"], rows)


def duckdb_rows():
    core = figures["duckdb_extensions"]["core-47"]
    comm = figures["duckdb_extensions"]["community-47"]
    tot_core = sum(v for k, v in core.items() if not k.startswith("_"))
    tot_comm = sum(v for k, v in comm.items() if not k.startswith("_"))
    ranked = sorted(((v, k) for k, v in core.items() if not k.startswith("_")), reverse=True)
    rank = {k: i + 1 for i, (_, k) in enumerate(ranked)}
    rows = []
    for key, what in [("httpfs", "remote files"), ("icu", "time zones and collation"), ("json", "JSON"), ("spatial", "geospatial"), ("sqlite_scanner", "read SQLite files"),
                      ("fts", "full-text search"), ("vss", "vector search")]:
        rows.append([f"core `{key}` ({what})", n(core[key]), pct(core[key], tot_core), rank[key]])
    cranked = sorted(((v, k) for k, v in comm.items() if not k.startswith("_")), reverse=True)
    crank = {k: i + 1 for i, (_, k) in enumerate(cranked)}
    for key, what in [("h3", "H3 hexagonal grid"), ("geography", "spherical geography"), ("tantivy", "BM25 search with Tantivy"), ("duckpgq", "property graph queries")]:
        rows.append([f"community `{key}` ({what})", n(comm[key]), pct(comm[key], tot_comm), crank[key]])
    return md(["extension", "installs in ISO week 47 of 2026", "share of that tier", "rank in tier"], rows), tot_core, tot_comm


def distribution_rows():
    b, c, p = figures["brew"], figures["conda"], figures["popcon"]
    sub = p["submissions"]
    rows = [
        ["Homebrew installs, 365 days", f"`sqlite` {n(b['sqlite']['installs_365d'])}", f"`libspatialite` {n(b['libspatialite']['installs_365d'])} ({pct(b['libspatialite']['installs_365d'], b['sqlite']['installs_365d'], 2)} of `sqlite`)", f"`spatialite-tools` {n(b['spatialite-tools']['installs_365d'])}"],
        ["Homebrew installs, 365 days, other", f"`duckdb` {n(b['duckdb']['installs_365d'])}", f"`pgvector` {n(b['pgvector']['installs_365d'])}", f"`postgis` {n(b['postgis']['installs_365d'])}"],
        ["conda-forge downloads, all time", f"`libsqlite` {n(c['libsqlite']['downloads_all_time'])}", f"`libspatialite` {n(c['libspatialite']['downloads_all_time'])} ({pct(c['libspatialite']['downloads_all_time'], c['libsqlite']['downloads_all_time'])} of `libsqlite`)", f"`geos` {n(c['geos']['downloads_all_time'])}"],
        [f"Debian popcon, regularly used, of {n(sub)} reporting systems", f"`libsqlite3-0` {n(p['packages']['libsqlite3-0']['vote'])} ({pct(p['packages']['libsqlite3-0']['vote'], sub)})", f"`libsqlite3-mod-spatialite` {n(p['packages']['libsqlite3-mod-spatialite']['vote'])} ({pct(p['packages']['libsqlite3-mod-spatialite']['vote'], sub, 2)})", f"`spatialite-bin` {n(p['packages']['spatialite-bin']['vote'])}"],
        ["Debian popcon, installed (any state)", f"`libsqlite3-0` {n(p['packages']['libsqlite3-0']['installed'])}", f"`libsqlite3-mod-spatialite` {n(p['packages']['libsqlite3-mod-spatialite']['installed'])} ({pct(p['packages']['libsqlite3-mod-spatialite']['installed'], sub, 2)})", f"`sqlite3` command line {n(p['packages']['sqlite3']['installed'])}"],
    ]
    return md(["source", "SQLite itself", "SpatiaLite", "other"], rows)


def code_rows():
    cs = figures["code_search"]
    langs = [None, "Python", "TypeScript", "Rust", "Go", "Swift"]
    terms = [('"USING fts5"', "FTS5"), ('"USING rtree"', "R*Tree"), ('"USING geopoly"', "Geopoly"), ('"USING vec0"', "sqlite-vec"), ('"mod_spatialite"', "loading SpatiaLite")]
    rows = []
    for term, label in terms:
        rows.append([f"{label} (`{term.strip(chr(34))}`)"] + [n(cs[term + (f" language:{lang}" if lang else "")]) for lang in langs])
    return md(["term", "all files"] + [l for l in langs if l], rows)


def issue_rows():
    topics = [("time series", "time series", "time series"), ("temporal", "temporal", "temporal"), ("as-of", None, None), ("geospatial", "geospatial", "geospatial"), ("spatial index", None, None),
              ("full-text", "full-text", "full-text"), ("hybrid search", "hybrid", "hybrid search"), ("FTS5", "FTS5", None), ("BM25", "BM25", None),
              ("CJK or Chinese", "CJK or Chinese", "CJK"), ("time decay or recency", "time decay or recency", None)]
    db = issues["counts"]["databases"]
    core = issues2["core"]
    rows = []
    for label, ckey, dkey in topics:
        d = db.get(dkey or label) if (dkey or label) in db else None
        c = core.get(ckey) if ckey else None
        if not d and not c:
            continue
        rows.append([
            label,
            "-" if not d else f"{n(d['total'])} ({1000 * d['total'] / db['all issues']:.1f})",
            "-" if not c else f"{n(c['total'])} ({1000 * c['total'] / core['all issues']:.1f})",
        ])
    return md(["issues that mention", f"14 database repositories, {n(db['all issues'])} issues (per 1,000)", f"11 memory projects, {n(core['all issues'])} issues (per 1,000)"], rows)


# ------------------------------------------------------------ capability
def ftscjk_rows():
    pat = re.compile(r"^tokenizer=(\w+)\s+query='([^']*)'\s+hits=(\S+) \(substring in text: (\S+)\) # (.*)$")
    table = {}
    notes = {}
    order = []
    for line in cap:
        m = pat.match(line)
        if m:
            tok, q, hits, sub, note = m.groups()
            if q not in table:
                order.append(q)
            table.setdefault(q, {})[tok] = hits
            table[q]["docs"] = sub
            notes[q] = note
    assert len(order) == 11, order
    rows = []
    for q in order:
        t = table[q]
        rows.append([f"`{q}`", notes[q], t["docs"] if t["docs"] != "None" else "-", t["unicode61"], t["porter"], t["trigram"]])
    like = [line for line in cap if line.startswith("tokenizer=trigram LIKE")]
    assert len(like) == 2
    return md(["query", "what it tests", "documents with the text", "unicode61", "porter", "trigram"], rows), like


def ftsscale_rows():
    pat = re.compile(r"^(unicode61|unicode61\+opt) docs=\s*([\d,]+) (.+?)\s+matches=\s*([\d,]+) top10 by rank:\s*([\d.]+) ms$")
    data = {}
    order = []
    for line in cap:
        m = pat.match(line)
        if m and m.group(1) == "unicode61":
            _, docs, name, matches, ms = m.groups()
            if name not in order:
                order.append(name)
            data.setdefault(name, {})[docs] = (matches, ms)
    assert len(order) == 7 and all(len(v) == 2 for v in data.values()), data
    rows = [[name, data[name]["1,000,000"][0], data[name]["100,000"][1], data[name]["1,000,000"][1]] for name in order]
    loads = [line for line in cap if line.startswith("load to") or line.startswith("  file after") or line.startswith("trigram index") or line.startswith("optimize") or line.startswith("file after optimize")]
    return md(["query (top 10 by `rank`)", "matching documents at 1,000,000", "ms at 100,000 documents", "ms at 1,000,000 documents"], rows), loads


def ts_rows():
    specs = [
        ("rowid table plus index on (series, ts)", r"^rowid table \+ index\(series, ts\): load ([\d.]+) s, file ([\d.]+) MB, ([\d.]+) bytes per point", lambda m: f"{m[3]} bytes per point, {m[2]} MB, load {m[1]} s"),
        ("`WITHOUT ROWID`, primary key (series, ts)", r"^WITHOUT ROWID, primary key \(series, ts\): load ([\d.]+) s, file ([\d.]+) MB, ([\d.]+) bytes per point", lambda m: f"{m[3]} bytes per point, {m[2]} MB, load {m[1]} s"),
        ("hourly chunks, delta-coded 32-bit integers, then zlib", r"^hourly chunks, .*: file ([\d.]+) MB, ([\d.]+) bytes per point", lambda m: f"{m[2]} bytes per point, {m[1]} MB (application code, 0.01 resolution)"),
        ("5-minute buckets of one series over 6 hours", r"^5-minute buckets of one series over 6 hours: ([\d.]+) ms, (\d+) buckets", lambda m: f"{m[1]} ms ({m[2]} buckets)"),
        ("5-minute buckets of all 1,000,000 points", r"^5-minute buckets of all 1,000,000 points: ([\d.]+) ms", lambda m: f"{m[1]} ms"),
        ("1-minute buckets, `strftime` against integer division", r"^1-minute buckets with strftime: ([\d.]+) ms; with integer division: ([\d.]+) ms", lambda m: f"{m[1]} ms against {m[2]} ms"),
        ("latest point of each of 100 series (`group by` with `max`)", r"^latest point of each of 100 series: ([\d.]+) ms; plan: (.*)$", lambda m: f"{m[1]} ms, plan `{m[2]}`"),
        ("as-of join, 100,000 events against 1,000,000 points (correlated subquery)", r"^as-of join, .*: ([\d.]+) ms; plan: (.*)$", lambda m: f"{m[1]} ms, plan `{m[2]}`"),
        ("moving average over 300 s (window function, 1,000,000 rows)", r"^moving average over 300 s, window function over 1,000,000 rows: ([\d.]+) ms", lambda m: f"{m[1]} ms"),
        ("`median` per series (needs the percentile flag)", r"^median per series .*: ([\d.]+) ms", lambda m: f"{m[1]} ms"),
        ("retention: `DELETE` the oldest 30% of rows", r"^retention: DELETE the oldest 30% of rows: ([\d.]+) s; file ([\d.]+) MB -> ([\d.]+) MB \(freelist pages (\d+)\)", lambda m: f"{m[1]} s; file {m[2]} MB before and {m[3]} MB after ({m[4]} free pages)"),
        ("`VACUUM` afterwards", r"^VACUUM afterwards: ([\d.]+) s; file ([\d.]+) MB", lambda m: f"{m[1]} s; file {m[2]} MB"),
        ("retention: `DROP TABLE` of a 300,000-row table", r"^retention by dropping a 300,000-row table: ([\d.]+) s", lambda m: f"{m[1]} s"),
    ]
    rows = []
    for label, pat, fmt in specs:
        hit = [re.match(pat, line) for line in cap]
        hit = [h for h in hit if h]
        assert len(hit) >= 1, label
        rows.append([label, fmt([None] + list(hit[0].groups()))])
    return md(["operation", "result"], rows)


def json_kv_rows():
    out = []
    for line in cap:
        if line.startswith(("no index, json_extract", "expression index on json_extract", "  same index, ->> query", "scan for one key", "bytes of table", "1,000,000 upserts", "200,000 point reads", "20,000 upserts")):
            out.append(line.strip())
    assert len(out) == 9, out
    return out


def geo_rows():
    lines = geo_lines or cap
    out = [line for line in lines if line.startswith(("load 1,000,000 points", "bytes by object", "box of", "empty boxes", "10 km radius", "rtree stores", "geopoly", "plans:"))]
    return out


def build_matrix():
    def probe(lines, name):
        for line in lines:
            if line.startswith(f"probe {name}:"):
                return "yes" if line.endswith(": ok") else "no"
        return "not run"
    names = [("fts5", "FTS5"), ("fts5 trigram", "FTS5 `trigram` tokenizer"), ("fts5vocab", "`fts5vocab`"), ("rtree", "R*Tree"), ("geopoly", "Geopoly"), ("json_extract", "JSON functions"), ("jsonb", "JSONB"),
             ("-> and ->>", "`->` and `->>`"), ("math function sin", "math functions (`sin`, `asin`, `radians`)"), ("percentile", "`percentile`"), ("median", "`median`"), ("generate_series", "`generate_series`"),
             ("timediff", "`timediff`"), ("window function", "window functions"), ("dbstat", "`dbstat`"), ("stat4", "STAT4 statistics")]
    default_doc = {"FTS5": "no, needs `SQLITE_ENABLE_FTS5`", "R*Tree": "no, needs `SQLITE_ENABLE_RTREE`", "Geopoly": "no, needs `SQLITE_ENABLE_GEOPOLY`",
                   "JSON functions": "yes (since 3.38.0)", "JSONB": "yes (since 3.45.0)", "math functions (`sin`, `asin`, `radians`)": "no, needs `SQLITE_ENABLE_MATH_FUNCTIONS`",
                   "`percentile`": "no, needs `SQLITE_ENABLE_PERCENTILE` (3.51.0)", "`median`": "no, needs `SQLITE_ENABLE_PERCENTILE` (3.51.0)", "`dbstat`": "no, needs `SQLITE_ENABLE_DBSTAT_VTAB`",
                   "STAT4 statistics": "no, needs `SQLITE_ENABLE_STAT4`", "`generate_series`": "not listed on the compile page", "`timediff`": "yes (3.43.0)", "FTS5 `trigram` tokenizer": "with FTS5", "`fts5vocab`": "with FTS5"}
    py = {}
    for line in cap[:30]:
        if line.startswith("ENABLE_"):
            py[line.split()[0]] = line.split()[1]
    rows = []
    for key, label in names:
        rows.append([label, default_doc.get(label, "yes"), probe(probe_default, key), probe(probe_flags, key)])
    return md(["feature", "default amalgamation (sqlite.org)", "`rusqlite` 0.43.0 `bundled`, as built on CI", "same, with `LIBSQLITE3_FLAGS` set"], rows)


FILLERS = {
    "projects": project_rows, "docker": docker_rows, "distribution": distribution_rows, "codesearch": code_rows, "issuecounts": issue_rows,
    "ts": ts_rows, "buildmatrix": build_matrix,
}


def render():
    text = NOTE.read_text()
    values = {name: fn() for name, fn in FILLERS.items()}
    ext, _, _ = duckdb_rows()
    values["duckdbext"] = ext
    table, like = ftscjk_rows()
    values["ftscjk"] = table + "\n\n" + "\n".join(f"- `{line.split(' hits=')[0].split('LIKE ')[1]}` on the trigram table: {line.split(' hits=')[1].split()[0]} rows, plan `{line.split('plan: ')[1]}`" for line in like)
    table, loads = ftsscale_rows()
    values["ftsscale"] = table + "\n\n" + "\n".join(f"- {line.strip()}" for line in loads)
    values["jsonkv"] = "\n".join(f"- {code_plans(line)}" for line in json_kv_rows())
    values["geo"] = "\n".join(f"- {code_plans(line)}" for line in geo_rows())
    for name, body in values.items():
        start, end = f"<!-- table:{name} -->", f"<!-- /table:{name} -->"
        if start not in text:
            print("marker not in note:", name, file=sys.stderr)
            continue
        head, rest = text.split(start, 1)
        _, tail = rest.split(end, 1)
        text = head + start + "\n" + body + "\n" + end + tail
    NOTE.write_text(text)
    print("rendered", sorted(values))


def check():
    text = NOTE.read_text()
    prose = re.sub(r"<!-- table:(\w+) -->.*?<!-- /table:\1 -->", " ", text, flags=re.S)
    prose = re.sub(r"```.*?```", " ", prose, flags=re.S)
    prose = re.sub(r"\]\([^)]*\)", "]", prose)
    prose = re.sub(r"https?://\S+", " ", prose)
    corpus = ""
    for path in RES.iterdir():
        if path.suffix in (".json", ".txt"):
            corpus += path.read_text()
    corpus += "".join(re.findall(r"<!-- table:\w+ -->.*?<!-- /table:\w+ -->", text, flags=re.S))
    flat = corpus.replace(",", "")
    missing = []
    for tok in sorted(set(re.findall(r"(?<![\w.#-])\d[\d,]*(?:\.\d+)?", prose))):
        if re.fullmatch(r"20\d\d|\d", tok):
            continue
        if tok.replace(",", "") not in flat:
            missing.append(tok)
    print("numbers in prose that no results file contains:", missing)


if __name__ == "__main__":
    {"render": render, "check": check}[sys.argv[1]]()
