"""Public figures for docs/research/multi-model-demand.md.

    uv run --no-project python docs/research/experiments/multi-model/demand.py fetch
    uv run --no-project python docs/research/experiments/multi-model/demand.py issues
    uv run --no-project python docs/research/experiments/multi-model/demand.py hn
    uv run --no-project python docs/research/experiments/multi-model/demand.py quotes

fetch writes results/figures.json: repository facts and flags (GitHub API through gh),
registry downloads (pypistats.org, api.npmjs.org, crates.io), DuckDB extension downloads,
Homebrew installs, Debian popcon, Docker Hub pulls, conda-forge downloads, and GitHub
code search counts. issues writes results/issues.json: counts of issues that mention a
topic, in two groups of repositories. hn writes results/hn.json: Hacker News comments and
counts from the Algolia search API. quotes checks that every quotation in quotes.json is
still in the linked page. Only the standard library, curl, and gh are used.
"""

import datetime
import gzip
import html
import json
import pathlib
import re
import subprocess
import sys
import time
import urllib.parse

HERE = pathlib.Path(__file__).resolve().parent
RESULTS = HERE / "results"
TODAY = datetime.date(2026, 11, 30)
SINCE = "2026-09-01"
AGENT = "research-script/1.0"

# label: (repository, pypi, npm, crate)
PROJECTS = {
    "Tantivy": ("quickwit-oss/tantivy", None, None, "tantivy"),
    "tantivy-py": ("quickwit-oss/tantivy-py", "tantivy", None, None),
    "lindera-sqlite": ("lindera/lindera-sqlite", None, None, "lindera-sqlite"),
    "simple (FTS5 tokenizer)": ("wangfenjin/simple", None, None, None),
    "Signal FTS5 extension": ("signalapp/Signal-FTS5-Extension", None, None, None),
    "sqlite-cjk-fts": (None, "sqlite-cjk-fts", None, None),
    "ParadeDB": ("paradedb/paradedb", None, None, None),
    "TimescaleDB": ("timescale/timescaledb", None, None, None),
    "PostGIS": ("postgis/postgis", None, None, None),
    "pgvector": ("pgvector/pgvector", None, None, None),
    "DuckDB spatial": ("duckdb/duckdb-spatial", None, None, None),
    "GDAL": ("OSGeo/gdal", None, None, None),
    "h3": ("uber/h3", "h3", None, None),
    "InfluxDB": ("influxdata/influxdb", "influxdb-client", None, None),
    "QuestDB": ("questdb/questdb", "questdb", None, None),
    "sqlite-zstd": ("phiresky/sqlite-zstd", None, None, None),
    "sqlean": ("nalgeon/sqlean", "sqlean.py", None, None),
    "ArangoDB": ("arangodb/arangodb", "python-arango", None, None),
    "OrientDB": ("orientechnologies/orientdb", None, None, None),
    "rusqlite": ("rusqlite/rusqlite", None, None, "rusqlite"),
    "libsqlite3-sys": (None, None, None, "libsqlite3-sys"),
}

MEMORY_REPOS = [
    "mem0ai/mem0", "getzep/graphiti", "topoteretes/cognee", "letta-ai/letta",
    "langchain-ai/langmem", "vectorize-io/hindsight", "MemPalace/mempalace",
    "thedotmack/claude-mem", "openclaw/openclaw", "NousResearch/hermes-agent",
    "Gentleman-Programming/engram", "tobi/qmd", "memvid/memvid",
]
DB_REPOS = [
    "surrealdb/surrealdb", "arangodb/arangodb", "orientechnologies/orientdb",
    "ArcadeData/arcadedb", "duckdb/duckdb", "lancedb/lancedb",
    "tursodatabase/turso", "tursodatabase/libsql", "asg017/sqlite-vec",
    "LadybugDB/ladybug", "kuzudb/kuzu", "cozodb/cozo", "GrafeoDB/grafeo",
    "HelixDB/helix-db",
]
TOPICS = {
    "time series": '"time series" OR "time-series" OR timeseries',
    "temporal": 'temporal OR bitemporal OR "time decay" OR "time range"',
    "as-of": '"as-of join" OR "ASOF" OR "point-in-time"',
    "geospatial": "geospatial OR geolocation OR geofence OR PostGIS",
    "spatial index": '"R-tree" OR rtree OR "spatial index" OR SpatiaLite',
    "full-text": 'FTS5 OR BM25 OR "full-text search" OR "full text search"',
    "hybrid search": '"hybrid search" OR "keyword search" OR "reciprocal rank"',
    "FTS5 + CJK": "FTS5 (CJK OR Chinese OR Korean OR Japanese)",
    "CJK": "CJK OR Chinese OR Korean OR Japanese",
    "key-value": '"key-value" OR "key value store"',
    "JSON": '"JSON column" OR JSONB OR json_extract',
}
CODE_TERMS = ['"USING fts5"', '"USING rtree"', '"USING geopoly"', '"USING vec0"', '"mod_spatialite"']
CODE_LANGS = [None, "Python", "TypeScript", "Rust", "Go", "Swift"]
BREW = ["libspatialite", "spatialite-tools", "sqlite", "duckdb", "postgis", "pgvector", "sqlite-vec", "gdal", "geos", "tantivy"]
DOCKER = [
    "postgis/postgis", "timescale/timescaledb", "timescale/timescaledb-ha", "pgvector/pgvector",
    "library/influxdb", "questdb/questdb", "qdrant/qdrant", "library/redis", "redis/redis-stack",
    "library/mongo", "library/postgres", "surrealdb/surrealdb", "library/arangodb", "library/neo4j",
    "clickhouse/clickhouse-server", "opensearchproject/opensearch", "typesense/typesense",
    "getmeili/meilisearch",
]
CONDA = ["libspatialite", "libsqlite", "sqlite", "python-duckdb", "geos", "proj", "libgdal-core"]
POPCON = [
    "libsqlite3-0", "sqlite3", "libsqlite3-mod-spatialite", "spatialite-bin", "libspatialite8t64",
    "libspatialite7", "python3-duckdb", "postgis", "postgresql-17-postgis-3", "libgdal36", "libgeos-c1t64",
    "libsqlite3-mod-rasterlite2", "libsqlite3-mod-ceph", "libtantivy"
]


def run(cmd, timeout=60):
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except Exception as exc:
        return None, str(exc)
    if out.returncode != 0:
        return None, (out.stderr or out.stdout)[:300]
    return out.stdout, None


def curl(url, timeout=40):
    out, err = run(["curl", "-sS", "-L", "-m", str(timeout), "-A", AGENT, url], timeout + 10)
    return out


def curl_json(url, timeout=40):
    out = curl(url, timeout)
    if not out:
        return None
    try:
        return json.loads(out)
    except ValueError:
        return None


def gh(path, params=None, include=False):
    cmd = ["gh", "api", "-X", "GET"]
    if include:
        cmd.append("-i")
    cmd.append(path)
    for key, value in (params or {}).items():
        cmd += ["-f", f"{key}={value}"]
    out, err = run(cmd, 90)
    if out is None:
        return None
    if include:
        return out
    try:
        return json.loads(out)
    except ValueError:
        return None


def age_days(iso):
    if not iso:
        return None
    day = datetime.date.fromisoformat(iso[:10])
    return (TODAY - day).days


def repo_facts(repo):
    info = gh(f"repos/{repo}")
    if not info:
        return {"repo": repo, "error": "repo not readable"}
    branch = info.get("default_branch")
    commits = gh(f"repos/{repo}/commits", {"per_page": 1, "sha": branch})
    last_commit = commits[0]["commit"]["committer"]["date"][:10] if commits else None
    since = gh(f"repos/{repo}/commits", {"per_page": 1, "since": SINCE + "T00:00:00Z", "sha": branch}, include=True)
    n_since = 0
    if since:
        match = re.search(r'page=(\d+)>; rel="last"', since)
        body = since.replace("\r\n", "\n").split("\n\n", 1)[-1]
        if match:
            n_since = int(match.group(1))
        else:
            try:
                n_since = len(json.loads(body[body.index("["):]))
            except ValueError:
                n_since = None
    release = gh(f"repos/{repo}/releases/latest")
    open_n = gh("search/issues", {"q": f"repo:{repo} is:issue is:open", "per_page": 1})
    closed_n = gh("search/issues", {"q": f"repo:{repo} is:issue is:closed", "per_page": 1})
    people = gh(f"repos/{repo}/contributors", {"per_page": 100})
    humans = [p for p in (people or []) if p.get("type") != "Bot" and "[bot]" not in p.get("login", "")]
    total = sum(p["contributions"] for p in humans)
    return {
        "repo": repo,
        "license": (info.get("license") or {}).get("spdx_id"),
        "created": info.get("created_at", "")[:10],
        "archived": info.get("archived"),
        "stars": info.get("stargazers_count"),
        "last_commit": last_commit,
        "commits_since": n_since,
        "release": (release or {}).get("tag_name"),
        "release_date": ((release or {}).get("published_at") or "")[:10] or None,
        "open_issues": (open_n or {}).get("total_count"),
        "closed_issues": (closed_n or {}).get("total_count"),
        "people_5plus": sum(1 for p in humans if p["contributions"] >= 5),
        "top_share": round(humans[0]["contributions"] / total, 2) if humans and total else None,
    }


def registry(pypi, npm, crate):
    out = {}
    if pypi:
        data = curl_json(f"https://pypistats.org/api/packages/{pypi}/recent")
        out["pypi_month"] = (data or {}).get("data", {}).get("last_month")
    if npm:
        data = curl_json(f"https://api.npmjs.org/downloads/point/last-month/{urllib.parse.quote(npm, safe='@')}")
        out["npm_month"] = (data or {}).get("downloads")
    if crate:
        data = curl_json(f"https://crates.io/api/v1/crates/{crate}")
        out["crate_90d"] = ((data or {}).get("crate") or {}).get("recent_downloads")
        deps = curl_json(f"https://crates.io/api/v1/crates/{crate}/reverse_dependencies?per_page=1")
        out["crate_dependents"] = ((deps or {}).get("meta") or {}).get("total")
    return out


def flags(row):
    found = []
    if row.get("archived"):
        found.append("archived")
    last = age_days(row.get("last_commit"))
    if last is not None and last > 365:
        found.append("dormant")
    if last is not None and 181 <= last <= 365:
        found.append("quiet")
    if row.get("license") in (None, "NOASSERTION"):
        found.append("no-licence")
    created = age_days(row.get("created"))
    if created is not None and created < 365:
        found.append("young")
    rel = age_days(row.get("release_date"))
    if row.get("release") is None or (rel is not None and rel > 365):
        found.append("old-release")
    if row.get("people_5plus") is not None and (row["people_5plus"] < 3 or (row.get("top_share") or 0) >= 0.8):
        found.append("one-person")
    counts = [row.get("pypi_month"), row.get("npm_month")]
    crate = row.get("crate_90d")
    readable = [c for c in counts if c is not None]
    if readable or crate is not None:
        low = all(c < 1000 for c in readable) and (crate is None or crate < 3000)
        if low and (row.get("crate_dependents") or 0) < 10:
            found.append("little-use")
    if (row.get("open_issues") or 0) >= 50 and (row.get("open_issues") or 0) > (row.get("closed_issues") or 0):
        found.append("backlog")
    return found


def duckdb_stats():
    out = {}
    for week in (44, 45, 46, 47, 48):
        core = curl_json(f"https://extensions.duckdb.org/download-stats-weekly/2026/{week}.json")
        comm = curl_json(f"https://community-extensions.duckdb.org/download-stats-weekly/2026/{week}.json")
        if core:
            out[f"core-{week}"] = core
        if comm:
            out[f"community-{week}"] = comm
    return out


def brew():
    out = {}
    for name in BREW:
        data = curl_json(f"https://formulae.brew.sh/api/formula/{name}.json")
        if data:
            stats = data.get("analytics", {}).get("install", {})
            out[name] = {
                "installs_365d": sum(stats.get("365d", {}).values()),
                "installs_30d": sum(stats.get("30d", {}).values()),
                "version": data.get("versions", {}).get("stable"),
                "license": data.get("license"),
            }
        else:
            out[name] = None
    return out


def docker():
    out = {}
    for name in DOCKER:
        data = curl_json(f"https://hub.docker.com/v2/repositories/{name}/")
        out[name] = None if not data else {
            "pulls": data.get("pull_count"),
            "stars": data.get("star_count"),
            "registered": (data.get("date_registered") or "")[:10],
            "updated": (data.get("last_updated") or "")[:10],
        }
    return out


def conda():
    out = {}
    for name in CONDA:
        data = curl_json(f"https://api.anaconda.org/package/conda-forge/{name}", 90)
        out[name] = None if not data else {
            "downloads_all_time": sum(f.get("ndownloads", 0) for f in data.get("files", [])),
            "files": len(data.get("files", [])),
            "latest": data.get("latest_version"),
        }
    return out


def popcon():
    proc = subprocess.run(["curl", "-sS", "-L", "-m", "120", "-A", AGENT, "https://popcon.debian.org/all-popcon-results.txt.gz"], capture_output=True)
    if proc.returncode != 0:
        return None
    try:
        text = gzip.decompress(proc.stdout).decode("utf-8", "replace")
    except OSError:
        text = proc.stdout.decode("utf-8", "replace")
    total = None
    rows = {}
    for line in text.splitlines():
        if line.startswith("Submissions:"):
            total = int(line.split()[1])
        parts = line.split()
        if len(parts) >= 3 and parts[0] == "Package:" and parts[1] in POPCON:
            vote, old, recent, nofiles = (int(x) for x in parts[2:6])
            rows[parts[1]] = {"vote": vote, "old": old, "recent": recent, "nofiles": nofiles, "installed": vote + old + recent + nofiles}
    return {"submissions": total, "packages": rows}


def code_search():
    out = {}
    for term in CODE_TERMS:
        for lang in CODE_LANGS:
            query = term + (f" language:{lang}" if lang else "")
            data = gh("search/code", {"q": query, "per_page": 1})
            out[query] = None if not data else data.get("total_count")
            time.sleep(7)
    return out


def fetch():
    RESULTS.mkdir(exist_ok=True)
    figures = {"fetched": TODAY.isoformat(), "projects": {}}
    for label, (repo, pypi, npm, crate) in PROJECTS.items():
        row = repo_facts(repo) if repo else {}
        row.update(registry(pypi, npm, crate))
        row["flags"] = flags(row) if repo else []
        figures["projects"][label] = row
        print(label, row.get("last_commit"), row["flags"], file=sys.stderr)
    figures["duckdb_extensions"] = duckdb_stats()
    figures["brew"] = brew()
    figures["docker"] = docker()
    figures["conda"] = conda()
    figures["popcon"] = popcon()
    (RESULTS / "figures.json").write_text(json.dumps(figures, indent=1))
    figures["code_search"] = code_search()
    (RESULTS / "figures.json").write_text(json.dumps(figures, indent=1))


def search_issues(terms, repos):
    repo_part = " ".join(f"repo:{r}" for r in repos)
    data = gh("search/issues", {"q": f"{terms} {repo_part} is:issue", "per_page": 6, "sort": "reactions", "order": "desc"})
    time.sleep(2.3)
    return data


def issues():
    RESULTS.mkdir(exist_ok=True)
    out = {"fetched": TODAY.isoformat(), "groups": {"memory": MEMORY_REPOS, "databases": DB_REPOS}, "counts": {}}
    # check that several repo: qualifiers are ORed: the sum of single counts must equal the combined count
    probe = TOPICS["geospatial"]
    single = 0
    for repo in MEMORY_REPOS:
        data = search_issues(probe, [repo])
        single += (data or {}).get("total_count", 0)
    combined = (search_issues(probe, MEMORY_REPOS) or {}).get("total_count")
    out["probe"] = {"topic": probe, "sum_of_single": single, "combined": combined}
    for group, repos in out["groups"].items():
        entry = {"all issues": (search_issues("", repos) or {}).get("total_count")}
        for name, terms in TOPICS.items():
            data = search_issues(terms, repos)
            if not data:
                entry[name] = None
                continue
            entry[name] = {
                "total": data.get("total_count"),
                "top": [
                    {
                        "repo": i["repository_url"].split("repos/")[-1],
                        "number": i["number"],
                        "title": i["title"],
                        "url": i["html_url"],
                        "state": i["state"],
                        "comments": i["comments"],
                        "reactions": i.get("reactions", {}).get("total_count"),
                        "created": i["created_at"][:10],
                        "body": (i.get("body") or "")[:400],
                    }
                    for i in data.get("items", [])
                ],
            }
        out["counts"][group] = entry
        print(group, file=sys.stderr)
    (RESULTS / "issues.json").write_text(json.dumps(out, indent=1))


CORE_MEMORY = [r for r in MEMORY_REPOS if r not in ("openclaw/openclaw", "NousResearch/hermes-agent")]
GLOBAL_QUERIES = {
    "FTS5 CJK": "FTS5 CJK", "FTS5 Chinese": "FTS5 Chinese", "FTS5 Korean": "FTS5 Korean",
    "FTS5 Japanese": "FTS5 Japanese", "FTS5 tokenizer": "FTS5 tokenizer", "FTS5 trigram": "FTS5 trigram",
    "FTS5 bm25": "FTS5 bm25", "sqlite spatialite": "sqlite spatialite", "sqlite rtree": "sqlite rtree",
    "sqlite geopoly": "sqlite geopoly", "sqlite time series": "sqlite \"time series\"",
}
CORE_TOPICS = {
    "temporal": "temporal", "bi-temporal": 'bitemporal OR "bi-temporal" OR valid_at OR invalid_at',
    "time decay or recency": '"time decay" OR recency OR "recency bias"', "time series": '"time series" OR "time-series"',
    "geospatial": "geospatial OR geolocation OR PostGIS OR GPS", "location": "location",
    "full-text": '"full-text" OR "full text"', "FTS5": "FTS5", "BM25": "BM25", "hybrid": '"hybrid search"',
    "CJK or Chinese": "CJK OR Chinese OR Korean OR Japanese", "multilingual": "multilingual OR unicode OR i18n",
    "SQLite": "SQLite", "Postgres": "Postgres OR PostgreSQL OR pgvector",
}


def pack(data):
    if not data:
        return None
    return {
        "total": data.get("total_count"),
        "top": [
            {"repo": i["repository_url"].split("repos/")[-1], "number": i["number"], "title": i["title"],
             "url": i["html_url"], "state": i["state"], "comments": i["comments"],
             "reactions": i.get("reactions", {}).get("total_count"), "created": i["created_at"][:10],
             "body": (i.get("body") or "")[:400]}
            for i in data.get("items", [])
        ],
    }


def issues2():
    out = {"fetched": TODAY.isoformat(), "global": {}, "core": {}, "groups": {"core memory": CORE_MEMORY}}
    for name, terms in GLOBAL_QUERIES.items():
        data = gh("search/issues", {"q": f"{terms} is:issue in:title,body", "per_page": 6, "sort": "reactions", "order": "desc"})
        time.sleep(2.3)
        out["global"][name] = pack(data)
    out["core"]["all issues"] = (search_issues("", CORE_MEMORY) or {}).get("total_count")
    for repo in ("openclaw/openclaw", "NousResearch/hermes-agent"):
        out["core"]["all issues " + repo] = (search_issues("", [repo]) or {}).get("total_count")
    for name, terms in CORE_TOPICS.items():
        out["core"][name] = pack(search_issues(terms, CORE_MEMORY))
        print(name, file=sys.stderr)
    (RESULTS / "issues2.json").write_text(json.dumps(out, indent=1))


def popcon_stage():
    figures = json.loads((RESULTS / "figures.json").read_text())
    figures["popcon"] = popcon()
    (RESULTS / "figures.json").write_text(json.dumps(figures, indent=1))


HN_QUERIES = [
    "sqlite fts5 chinese", "sqlite fts5 japanese", "sqlite fts5 korean", "spatialite",
    "sqlite time series", "sqlite geospatial", "sqlite rtree", "multi-model database",
    "sqlite fts5 vector hybrid search", "agent memory sqlite", "surrealdb", "arangodb multi-model",
]


def hn():
    RESULTS.mkdir(exist_ok=True)
    out = {"fetched": TODAY.isoformat(), "queries": {}}
    for query in HN_QUERIES:
        entry = {}
        for tag in ("comment", "story"):
            url = ("https://hn.algolia.com/api/v1/search?" + urllib.parse.urlencode(
                {"query": query, "tags": tag, "hitsPerPage": 15}))
            data = curl_json(url)
            if not data:
                entry[tag] = None
                continue
            entry[tag] = {
                "total": data.get("nbHits"),
                "hits": [
                    {
                        "id": h.get("objectID"),
                        "created": (h.get("created_at") or "")[:10],
                        "author": h.get("author"),
                        "points": h.get("points"),
                        "story": h.get("story_title") or h.get("title"),
                        "text": (h.get("comment_text") or h.get("story_text") or "")[:1200],
                        "url": f"https://news.ycombinator.com/item?id={h.get('objectID')}",
                    }
                    for h in data.get("hits", [])
                ],
            }
        out["queries"][query] = entry
        print(query, file=sys.stderr)
    (RESULTS / "hn.json").write_text(json.dumps(out, indent=1))


def quotes():
    path = HERE / "quotes.json"
    items = json.loads(path.read_text())
    bad = 0
    for item in items:
        url = item["url"]
        if "news.ycombinator.com/item?id=" in url:
            data = curl_json("https://hn.algolia.com/api/v1/items/" + url.split("id=")[1])
            text = json.dumps(data, ensure_ascii=False) if data else ""
        else:
            match = re.match(r"https://github.com/([^/]+/[^/]+)/(issues|pull|discussions)/(\d+)", url)
            if match:
                repo, kind, num = match.groups()
                api = "issues" if kind != "discussions" else None
                if api:
                    body = gh(f"repos/{repo}/issues/{num}")
                    comments = gh(f"repos/{repo}/issues/{num}/comments", {"per_page": 100}) or []
                    text = json.dumps(body, ensure_ascii=False) + json.dumps(comments, ensure_ascii=False)
                else:
                    text = curl(url)
            else:
                text = curl(url) or ""
        flat = re.sub(r"\s+", " ", re.sub(r"\\[nrt]", " ", html.unescape(re.sub(r"<[^>]+>", " ", text or ""))))
        quote = re.sub(r"\s+", " ", item["quote"])
        ok = quote.lower() in flat.lower()
        words = len(quote.split())
        print("OK " if ok and words < 15 else "BAD", words, url, "|", quote)
        bad += 0 if ok and words < 15 else 1
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    {"fetch": fetch, "issues": issues, "issues2": issues2, "popcon": popcon_stage, "hn": hn, "quotes": quotes}[sys.argv[1]]()
