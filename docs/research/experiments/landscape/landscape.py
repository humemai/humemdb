"""Public figures and quote checks for docs/research/landscape.md.

    uv run --no-project python docs/research/experiments/landscape/landscape.py fetch
    uv run --no-project python docs/research/experiments/landscape/landscape.py fill
    uv run --no-project python docs/research/experiments/landscape/landscape.py refresh
    uv run --no-project python docs/research/experiments/landscape/landscape.py render
    uv run --no-project python docs/research/experiments/landscape/landscape.py quotes

fetch writes results/figures.json from the GitHub API (through the gh command),
pypistats.org, api.npmjs.org, and crates.io. fill asks again for the PyPI
counts that failed. refresh reads only the GitHub figures again. render fills the marked tables in
the note from that file. quotes checks that every quotation in quotes.json is
still in the linked issue. Only the standard library, curl, and gh are used.
"""

import datetime
import json
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
FIGURES = HERE / "results" / "figures.json"
QUOTES = HERE / "quotes.json"
NOTE = HERE.parent.parent / "landscape.md"
SINCE = "2026-09-01"
AGENT = "research-script/1.0"

# group: [(label, repository, pypi, npm, crate)]
PROJECTS = {
    "databases": [
        ("sqlite-vec", "asg017/sqlite-vec", "sqlite-vec", "sqlite-vec", "sqlite-vec"),
        ("sqlite-vector", "sqliteai/sqlite-vector", "sqliteai-vector", "@sqliteai/sqlite-vector", None),
        # the npm package named graphqlite belongs to an unrelated GraphQL project (credibility check, 2026-11-30)
        ("GraphQLite", "colliery-io/graphqlite", "graphqlite", None, "graphqlite"),
        ("Velr", "velr-ai/velr", "velr", None, "velr"),
        ("LadybugDB", "LadybugDB/ladybug", "ladybug", "@ladybugdb/core", "lbug"),
        ("Turso", "tursodatabase/turso", "pyturso", "@tursodatabase/database", "turso"),
        ("libSQL", "tursodatabase/libsql", "libsql", "@libsql/client", "libsql"),
        ("ArcadeDB", "ArcadeData/arcadedb", "arcadedb-embedded", None, None),
        ("Relate", "relatedb/relate", "relate-db", None, None),
        ("FalkorDBLite", "FalkorDB/falkordblite", "falkordblite", "falkordblite", None),
        ("HelixDB", "HelixDB/helix-db", None, None, "helix-db"),
        ("Grafeo", "GrafeoDB/grafeo", "grafeo", "@grafeo-db/js", "grafeo"),
        ("SurrealDB", "surrealdb/surrealdb", "surrealdb", "surrealdb", "surrealdb"),
        ("LanceDB", "lancedb/lancedb", "lancedb", "@lancedb/lancedb", "lancedb"),
        ("Chroma", "chroma-core/chroma", "chromadb", "chromadb", None),
        ("DuckPGQ", "cwida/duckpgq-extension", None, None, None),
        ("duckdb-vss", "duckdb/duckdb-vss", None, None, None),
        ("CortexDB", "liliang-cn/cortexdb", None, None, None),
        ("Minigraf", "project-minigraf/minigraf", None, None, None),
        ("mnestic (CozoDB fork)", "shuruheel/mnestic", None, None, None),
        ("cypher-to-sql", "joeferner/cypher-to-sql", None, None, None),
        ("DuckDB", "duckdb/duckdb", None, None, None),
        ("FalkorDB", "FalkorDB/FalkorDB", None, None, None),
        ("Apache AGE", "apache/age", None, None, None),
        ("pg_ladybug", "LadybugDB/pg_ladybug", None, None, None),
        ("Dolt", "dolthub/dolt", None, None, None),
    ],
    "stopped": [
        ("Kuzu", "kuzudb/kuzu", "kuzu", "kuzu", "kuzu"),
        ("CozoDB", "cozodb/cozo", "pycozo", "cozo-node", "cozo"),
        ("RyuGraph", "predictable-labs/ryugraph", None, None, None),
        ("Bighorn", "Kineviz/bighorn", None, None, None),
        ("Vela's Kuzu fork", "Vela-Engineering/kuzu", None, None, None),
        ("sqlite-graph", "agentflare-ai/sqlite-graph", None, None, None),
        ("GraphLite", "GraphLite-AI/GraphLite", None, None, None),
        ("CortexaDB", "anaslimem/CortexaDB", "cortexadb", None, None),
        ("AgentDB (hvrcharon1)", "hvrcharon1/agentdb", None, None, None),
        ("SochDB", "sochdb/sochdb", "sochdb", None, None),
        ("Memvid", "memvid/memvid", "memvid-sdk", "@memvid/sdk", "memvid-core"),
    ],
    "frameworks": [
        ("Mem0", "mem0ai/mem0", "mem0ai", "mem0ai", None),
        ("Graphiti", "getzep/graphiti", "graphiti-core", None, None),
        ("Cognee", "topoteretes/cognee", "cognee", None, None),
        ("Letta server", "letta-ai/letta", "letta", None, None),
        ("Letta Code", "letta-ai/letta-code", None, None, None),
        ("LangMem", "langchain-ai/langmem", "langmem", None, None),
        ("LangGraph SQLite stores", "langchain-ai/langgraph", "langgraph-checkpoint-sqlite", None, None),
        ("claude-mem", "thedotmack/claude-mem", None, "claude-mem", None),
        ("MemPalace", "MemPalace/mempalace", "mempalace", None, None),
        ("Hindsight", "vectorize-io/hindsight", "hindsight-api", None, None),
        ("qmd", "tobi/qmd", None, "@tobilu/qmd", None),
        ("OpenClaw", "openclaw/openclaw", None, None, None),
        ("Hermes Agent", "NousResearch/hermes-agent", None, None, None),
        ("Codex", "openai/codex", None, None, None),
        ("Claude Code", "anthropics/claude-code", None, None, None),
        ("Engram", "Gentleman-Programming/engram", None, None, None),
        ("Beads", "gastownhall/beads", None, None, None),
    ],
}

FRAGMENT = """fragment R on Repository { stargazerCount isArchived licenseInfo { spdxId }
 issues(states: OPEN) { totalCount } pullRequests(states: OPEN) { totalCount }
 releases(first: 100, orderBy: {field: CREATED_AT, direction: DESC}) { nodes { tagName publishedAt isPrerelease } }
 defaultBranchRef { target { ... on Commit { committedDate recent: history(since: "%sT00:00:00Z") { totalCount } } } } }
""" % SINCE


def github(repos):
    out = {}
    for start in range(0, len(repos), 8):
        chunk = repos[start : start + 8]
        body = " ".join(
            'a%d: repository(owner: "%s", name: "%s") { ...R }' % (i, *repo.split("/"))
            for i, repo in enumerate(chunk)
        )
        run = subprocess.run(
            ["gh", "api", "graphql", "-f", "query=" + FRAGMENT + "query { " + body + " }"],
            capture_output=True, text=True, check=True,
        )
        data = json.loads(run.stdout)["data"]
        for i, repo in enumerate(chunk):
            node = data["a%d" % i]
            releases = [r for r in node["releases"]["nodes"] if r["publishedAt"]]
            stable = [r for r in releases if not r["isPrerelease"]]
            commit = node["defaultBranchRef"]["target"]
            out[repo] = {
                "stars": node["stargazerCount"],
                "archived": node["isArchived"],
                "license": (node["licenseInfo"] or {}).get("spdxId"),
                "open_issues": node["issues"]["totalCount"],
                "open_prs": node["pullRequests"]["totalCount"],
                "last_commit": commit["committedDate"][:10],
                "commits_since": commit["recent"]["totalCount"],
                "release": (stable or releases or [{}])[0].get("tagName"),
                "release_date": ((stable or releases or [{}])[0].get("publishedAt") or "")[:10],
                "releases_since": sum(r["publishedAt"][:10] >= SINCE for r in releases),
            }
    return out


def refresh():
    """Refresh only the GitHub part, for example after adding a project."""
    figures = json.loads(FIGURES.read_text())
    figures["repos"] = github([row[1] for group in PROJECTS.values() for row in group])
    FIGURES.write_text(json.dumps(figures, indent=1, sort_keys=True) + "\n")
    print(len(figures["repos"]), "repositories")


def curl_json(urls, rate):
    """Fetch many URLs in one paced curl call. Returns {url: parsed or None}."""
    with tempfile.TemporaryDirectory() as tmp:
        args = ["curl", "-sS", "-A", AGENT, "--rate", rate, "--retry", "3", "--max-time", "60"]
        for i, url in enumerate(urls):
            args += ["-o", "%s/%d.json" % (tmp, i), url]
        subprocess.run(args, capture_output=True, text=True)
        out = {}
        for i, url in enumerate(urls):
            try:
                out[url] = json.loads(pathlib.Path(tmp, "%d.json" % i).read_text())
            except (OSError, ValueError):
                out[url] = None
        return out


def fetch():
    rows = [row for group in PROJECTS.values() for row in group]
    repos = github([row[1] for row in rows])
    pypi_url = {r[2]: "https://pypistats.org/api/packages/%s/recent" % r[2] for r in rows if r[2]}
    npm_url = {r[3]: "https://api.npmjs.org/downloads/point/last-month/%s" % r[3] for r in rows if r[3]}
    crate_url = {r[4]: "https://crates.io/api/v1/crates/%s" % r[4] for r in rows if r[4]}
    rdep_url = {c: u + "/reverse_dependencies?per_page=1" for c, u in crate_url.items()}
    npm = curl_json(list(npm_url.values()), "60/m")
    crates = curl_json(list(crate_url.values()) + list(rdep_url.values()), "50/m")
    pypi = curl_json(list(pypi_url.values()), "12/m")
    figures = {
        "fetched": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d"),
        "commits_since": SINCE,
        "repos": repos,
        "pypi_last_month": {k: ((pypi[u] or {}).get("data") or {}).get("last_month") for k, u in pypi_url.items()},
        "npm_last_month": {k: (npm[u] or {}).get("downloads") for k, u in npm_url.items()},
        "crate_90_days": {k: ((crates[u] or {}).get("crate") or {}).get("recent_downloads") for k, u in crate_url.items()},
        "crate_dependents": {k: ((crates[u] or {}).get("meta") or {}).get("total") for k, u in rdep_url.items()},
    }
    FIGURES.parent.mkdir(exist_ok=True)
    FIGURES.write_text(json.dumps(figures, indent=1, sort_keys=True) + "\n")
    for key in ("pypi_last_month", "npm_last_month", "crate_90_days", "crate_dependents"):
        print(key, "missing:", [k for k, v in figures[key].items() if v is None])


def fill():
    """Ask again for the download counts that failed."""
    figures = json.loads(FIGURES.read_text())
    missing = [k for k, v in figures["pypi_last_month"].items() if v is None]
    urls = {k: "https://pypistats.org/api/packages/%s/recent" % k for k in missing}
    got = curl_json(list(urls.values()), "6/m")
    for key, url in urls.items():
        figures["pypi_last_month"][key] = ((got[url] or {}).get("data") or {}).get("last_month")
        print(key, figures["pypi_last_month"][key])
    FIGURES.write_text(json.dumps(figures, indent=1, sort_keys=True) + "\n")


def short(number):
    if number is None:
        return "?"
    if number >= 1_000_000:
        return "%.1fM" % (number / 1_000_000)
    if number >= 1_000:
        return "%.0fk" % (number / 1_000)
    return str(number)


LICENSES = {  # GitHub reports NOASSERTION or nothing for these; read from the license files
    "ArcadeData/arcadedb": "Apache-2.0",
    "velr-ai/velr": "binary runtime",
    "surrealdb/surrealdb": "BSL 1.1",
    "FalkorDB/falkordblite": "BSD wrapper, SSPL or AGPL engine",
    "predictable-labs/ryugraph": "MIT",
    "hvrcharon1/agentdb": "public domain",
    "FalkorDB/FalkorDB": "SSPL or AGPL",
    "anthropics/claude-code": "all rights reserved",
}


def table(figures, group):
    head = "| project | license | last commit; commits since %s | latest release | open issues | downloads: PyPI month / npm month / crates 90 days |" % figures["commits_since"]
    lines = [head, "|---|---|---|---|---|---|"]
    for label, repo, pypi, npm, crate in PROJECTS[group]:
        r = figures["repos"][repo]
        license_ = LICENSES.get(repo) or r["license"] or "none found"
        release = "%s (%s)" % (r["release"], r["release_date"]) if r["release"] else "none on GitHub"
        counts = [
            short(figures["pypi_last_month"].get(pypi)) if pypi else "-",
            short(figures["npm_last_month"].get(npm)) if npm else "-",
            short(figures["crate_90_days"].get(crate)) if crate else "-",
        ]
        commits = "%s; %d" % (r["last_commit"], r["commits_since"])
        if r["archived"]:
            commits += "; archived"
        lines.append("| [%s](https://github.com/%s) | %s | %s | %s | %d | %s |" % (
            label, repo, license_, commits, release, r["open_issues"], " / ".join(counts)))
    return "\n".join(lines)


def dependents(figures):
    lines = ["| crate | crates that depend on it |", "|---|---|"]
    for name, total in sorted(figures["crate_dependents"].items(), key=lambda kv: -(kv[1] or 0)):
        lines.append("| `%s` | %s |" % (name, "?" if total is None else total))
    return "\n".join(lines)


def render():
    figures = json.loads(FIGURES.read_text())
    text = NOTE.read_text()
    blocks = {name: table(figures, name) for name in PROJECTS}
    blocks["dependents"] = dependents(figures)
    for name, body in blocks.items():
        pattern = re.compile("(<!-- table:%s -->\n).*?(<!-- /table:%s -->)" % (name, name), re.S)
        text, count = pattern.subn(lambda m: m.group(1) + body + "\n" + m.group(2), text)
        if count != 1:
            sys.exit("marker %s found %d times" % (name, count))
    NOTE.write_text(text)
    print("rendered", ", ".join(blocks), "from figures fetched", figures["fetched"])


def quotes():
    note = NOTE.read_text()
    failures = 0
    items = json.loads(QUOTES.read_text())
    for item in items:
        repo, number = item["issue"].split("#")
        texts = []
        for path in ("repos/%s/issues/%s" % (repo, number), "repos/%s/issues/%s/comments?per_page=100" % (repo, number)):
            run = subprocess.run(["gh", "api", path], capture_output=True, text=True, check=True)
            data = json.loads(run.stdout)
            for entry in data if isinstance(data, list) else [data]:
                texts += [entry.get("title") or "", entry.get("body") or ""]
        squash = lambda s: re.sub(r"\s+", " ", s.replace("`", "").replace("**", ""))
        found = squash(item["quote"]) in squash(" \n ".join(texts))
        in_note = item["quote"] in note
        words = len(item["quote"].split())
        ok = found and in_note and words < 15
        failures += not ok
        print("ok  " if ok else "FAIL", item["issue"], "words=%d in_issue=%s in_note=%s" % (words, found, in_note))
    print(len(items), "quotes,", failures, "failures")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    {"fetch": fetch, "fill": fill, "refresh": refresh, "render": render, "quotes": quotes}[sys.argv[1]]()
