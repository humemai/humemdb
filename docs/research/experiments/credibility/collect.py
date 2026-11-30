"""Collect public facts about every source cited by the research notes of 2026-11-30.

    uv run --no-project python collect.py all        # every step, resuming from the cache
    uv run --no-project python collect.py github     # one step: github, registries, papers, quotes, web
    uv run --no-project python collect.py all --refresh   # ignore the cache

config.json beside this file names the documents to read. The list of sources is taken from the
links in those documents, so a source cannot be left out by hand. Raw results go to results/.
Needs gh (logged in) for GitHub, and pdftotext for papers without an HTML page. No key, name, or
email address is sent to any other service. No third-party code is downloaded or run.
"""

import datetime
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

HERE = pathlib.Path(__file__).resolve().parent
CONFIG = json.loads((HERE / "config.json").read_text())
ROOT = (HERE / CONFIG["root"]).resolve()
RESULTS = HERE / "results"
AGENT = "research-script/1.0"
TODAY = CONFIG["as_of"]
YEAR_AGO = "%d%s" % (int(TODAY[:4]) - 1, TODAY[4:])
REFRESH = "--refresh" in sys.argv

# repository (lower case) -> registry packages. Each link back to the repository is checked.
PACKAGES = {
    "asg017/sqlite-vec": {"pypi": ["sqlite-vec"], "npm": ["sqlite-vec"], "crates": ["sqlite-vec"]},
    "sqliteai/sqlite-vector": {"pypi": ["sqliteai-vector"], "npm": ["@sqliteai/sqlite-vector"]},
    "colliery-io/graphqlite": {"pypi": ["graphqlite"], "npm": ["graphqlite"], "crates": ["graphqlite"]},
    "velr-ai/velr": {"pypi": ["velr"], "crates": ["velr"]},
    "ladybugdb/ladybug": {"pypi": ["ladybug"], "npm": ["@ladybugdb/core"], "crates": ["lbug"]},
    "tursodatabase/turso": {"pypi": ["pyturso"], "npm": ["@tursodatabase/database"], "crates": ["turso"]},
    "tursodatabase/libsql": {"pypi": ["libsql"], "npm": ["@libsql/client"], "crates": ["libsql"]},
    "arcadedata/arcadedb": {},
    "relatedb/relate": {"pypi": ["relate-db"]},
    "falkordb/falkordblite": {"pypi": ["falkordblite"], "npm": ["falkordblite"]},
    "falkordb/falkordb": {"pypi": ["falkordb"]},
    "helixdb/helix-db": {"crates": ["helix-db"]},
    "grafeodb/grafeo": {"pypi": ["grafeo"], "npm": ["@grafeo-db/js"], "crates": ["grafeo"]},
    "surrealdb/surrealdb": {"pypi": ["surrealdb"], "npm": ["surrealdb"], "crates": ["surrealdb"]},
    "lancedb/lancedb": {"pypi": ["lancedb"], "npm": ["@lancedb/lancedb"], "crates": ["lancedb"]},
    "chroma-core/chroma": {"pypi": ["chromadb"], "npm": ["chromadb"]},
    "duckdb/duckdb": {"pypi": ["duckdb"], "npm": ["@duckdb/node-api"]},
    "duckdb/duckdb-rs": {"crates": ["duckdb"]},
    "kuzudb/kuzu": {"pypi": ["kuzu"], "npm": ["kuzu"], "crates": ["kuzu"]},
    "cozodb/cozo": {"pypi": ["pycozo"], "npm": ["cozo-node"], "crates": ["cozo"]},
    "anaslimem/cortexadb": {"pypi": ["cortexadb"]},
    "sochdb/sochdb": {"pypi": ["sochdb"]},
    "memvid/memvid": {"pypi": ["memvid-sdk"], "npm": ["@memvid/sdk"], "crates": ["memvid-core"]},
    "mem0ai/mem0": {"pypi": ["mem0ai"], "npm": ["mem0ai"]},
    "getzep/graphiti": {"pypi": ["graphiti-core"]},
    "topoteretes/cognee": {"pypi": ["cognee"]},
    "letta-ai/letta": {"pypi": ["letta"]},
    "letta-ai/letta-code": {"npm": ["@letta-ai/letta-code"]},
    "langchain-ai/langmem": {"pypi": ["langmem"]},
    "langchain-ai/langgraph": {"pypi": ["langgraph", "langgraph-checkpoint-sqlite"]},
    "thedotmack/claude-mem": {"npm": ["claude-mem"]},
    "mempalace/mempalace": {"pypi": ["mempalace"]},
    "vectorize-io/hindsight": {"pypi": ["hindsight-api"]},
    "tobi/qmd": {"npm": ["@tobilu/qmd"]},
    "openclaw/openclaw": {"npm": ["openclaw"]},
    "openai/codex": {"npm": ["@openai/codex"]},
    "anthropics/claude-code": {"npm": ["@anthropic-ai/claude-code"]},
    "gastownhall/beads": {"npm": ["@beads/bd"]},
    "hkuds/lightrag": {"pypi": ["lightrag-hku"]},
    "sunsided/decypher": {"crates": ["decypher"]},
    "a-poor/open-cypher": {"crates": ["open-cypher"]},
    "rustic-ai/uni-db": {"pypi": ["uni-db"], "crates": ["uni-cypher"]},
    "drasi-project/drasi-core": {"crates": ["drasi-query-gql"]},
    "jscott3201/selene-db": {"crates": ["selene-db-gql"]},
    "pleiad/frogql": {"crates": ["frogql"]},
    "rusqlite/rusqlite": {"crates": ["rusqlite"]},
    "transact-rs/sqlx": {"crates": ["sqlx"]},
    "diesel-rs/diesel": {"crates": ["diesel"]},
    "rogerbinns/apsw": {"pypi": ["apsw"]},
    "simonw/sqlite-chronicle": {"pypi": ["sqlite-chronicle"]},
    "joeferner/cypher-to-sql": {"npm": ["cypher-to-sql"], "crates": ["cypher-to-sql"]},
    "genezhang/clickgraph": {"pypi": ["clickgraph"], "crates": ["clickgraph"]},
    "graphlite-ai/graphlite": {"crates": ["graphlite"]},
    "geldata/gel": {"pypi": ["gel"], "npm": ["gel"]},
    "typedb/typedb": {"pypi": ["typedb-driver"]},
    "neo4j/neo4j": {"pypi": ["neo4j"]},
    "project-minigraf/minigraf": {"crates": ["minigraf"]},
    "shuruheel/mnestic": {"crates": ["mnestic"]},
    "dpapathanasiou/simple-graph": {"pypi": ["simple-graph-sqlite"]},
    "apache/age": {},
    "unum-cloud/usearch": {"pypi": ["usearch"], "npm": ["usearch"], "crates": ["usearch"]},
    "nmslib/hnswlib": {"pypi": ["hnswlib"]},
    "jean-pierreboth/hnswlib-rs": {"crates": ["hnsw_rs"]},
    "djc/instant-distance": {"pypi": ["instant-distance"], "crates": ["instant-distance"]},
    "meilisearch/arroy": {"crates": ["arroy"]},
    "nnethercott/hannoy": {"pypi": ["hannoy"], "crates": ["hannoy"]},
    "qdrant/qdrant": {"pypi": ["qdrant-client"]},
    "lance-format/lance": {"pypi": ["pylance"], "crates": ["lance-index"]},
    "microsoft/diskann": {"pypi": ["diskannpy"], "crates": ["diskann"]},
    "facebookresearch/faiss": {"pypi": ["faiss-cpu"]},
    "enet4/faiss-rs": {"crates": ["faiss"]},
    "alibaba/zvec": {"pypi": ["zvec"], "npm": ["@zvec/zvec"], "crates": ["zvec-rust"]},
    "ryancodrai/turbovec": {"pypi": ["turbovec"], "crates": ["turbovec"]},
    "spotify/voyager": {"pypi": ["voyager"]},
    "intel/scalablevectorsearch": {"pypi": ["scalable-vs"]},
    "nvidia/cuvs": {"crates": ["cuvs"]},
    "ashvardanian/numkong": {"pypi": ["numkong"], "crates": ["numkong"]},
    "linebender/fearless_simd": {"crates": ["fearless_simd"]},
    "sarah-quinones/pulp": {"crates": ["pulp"]},
    "lokathor/wide": {"crates": ["wide"]},
    "rkyv/rkyv": {"crates": ["rkyv"]},
    "razrfalcon/memmap2-rs": {"crates": ["memmap2"]},
    "tokio-rs/loom": {"crates": ["loom"]},
    "awslabs/shuttle": {"crates": ["shuttle"]},
    "tokio-rs/turmoil": {"crates": ["turmoil", "turmoil-fs"]},
    "pyo3/pyo3": {"crates": ["pyo3"]},
    "pyo3/maturin": {"pypi": ["maturin"], "crates": ["maturin"]},
    "napi-rs/napi-rs": {"crates": ["napi"]},
    "mozilla/uniffi-rs": {"crates": ["uniffi"]},
    "mozilla/cbindgen": {"crates": ["cbindgen"]},
    "wasm-bindgen/wasm-bindgen": {"crates": ["wasm-bindgen"]},
    "pgvector/pgvector": {"pypi": ["pgvector"]},
    "1yefuwang1/vectorlite": {"pypi": ["vectorlite-py"]},
    "milvus-io/milvus": {"pypi": ["pymilvus"]},
    "weaviate/weaviate": {"pypi": ["weaviate-client"]},
    "deeplethe/lethe": {"pypi": ["lethe-memory"]},
}

# Sources named without a GitHub link: judged from the registry alone.
PACKAGE_ONLY = {
    "crate:opencypher": ({"crates": ["opencypher"]}, "opencypher"),
    "crate:qdrant-edge": ({"crates": ["qdrant-edge"], "pypi": ["qdrant-edge-py"]}, "qdrant-edge"),
    "crate:diskann": ({"crates": ["diskann"]}, "diskann"),
}

PEOPLE_BOTS = {
    "claude", "claude-code", "cursoragent", "cursor-agent", "copilot", "devin-ai-integration",
    "openai-codex", "codex", "google-labs-jules", "dependabot", "renovate", "renovate-bot",
    "github-actions", "web-flow", "bors", "rustbot", "rust-highfive", "mergify", "openhands-agent",
    "actions-user", "semantic-release-bot",
}

OWN = ("humemai/",)

# Papers cited without an arXiv link: (key, title, a word that must appear in the documents).
OTHER_PAPERS = [
    ("pvldb13-p1891", "Adopting Worst-Case Optimal Joins in Relational Database Systems", "p1891-freitag"),
    ("pvldb15-p3762", "Modern techniques for querying graph-structured relations: foundations, system "
     "implementations, and open challenges", "p3762-mhedhbi"),
    ("grades17-cytosm", "Cytosm: Declarative Property Graph Queries Without Data Migration", "04-Steer"),
    ("pvldb17-p3772", "SingleStore-V: An Integrated Vector Database System in SingleStore", "p3772-chen"),
    ("pvldb13-p3152", "AnalyticDB-V: A Hybrid Analytical Engine Towards Query Fusion for Structured and "
     "Unstructured Data", "p3152-wei"),
    ("neurips19-diskann", "DiskANN: Fast Accurate Billion-point Nearest Neighbor Search on a Single Node",
     "09853c7fb1d3f8ee67a61b6bf4a7f8e6"),
    ("www23-filtered-diskann", "Filtered-DiskANN: Graph Algorithms for Approximate Nearest Neighbor "
     "Search with Filters", "Filtered-DiskANN23"),
]


def log(*parts):
    print(*parts, flush=True)


def doc_text():
    return {d: (ROOT / d).read_text() for d in CONFIG["documents"]}


def urls():
    found = {}
    for name, text in doc_text().items():
        for url in re.findall(r"https?://[^\s)<>\]\"`]+", text):
            found.setdefault(url.rstrip(".,;:'"), set()).add(name)
    return found


def repositories():
    repos = {}
    for url, docs in urls().items():
        m = re.match(r"https?://(?:www\.)?github\.com/([\w.-]+)/([\w.-]+)", url)
        if not m or m[1] in ("orgs", "sponsors", "user-attachments"):
            continue
        name = "%s/%s" % (m[1], m[2].removesuffix(".git"))
        if name.lower().startswith(OWN):
            continue
        key = name.lower()
        repos.setdefault(key, {"repo": name, "documents": set()})["documents"] |= docs
    return {k: {"repo": v["repo"], "documents": sorted(v["documents"])} for k, v in sorted(repos.items())}


def arxiv_ids():
    ids = {}
    for url, docs in urls().items():
        m = re.match(r"https?://arxiv\.org/(?:abs|html|pdf)/(\d{4}\.\d{4,5})", url)
        if m:
            ids.setdefault(m[1], set()).update(docs)
    return {k: sorted(v) for k, v in sorted(ids.items())}


def load(name):
    path_ = RESULTS / name
    if REFRESH or not path_.exists():
        return {}
    return json.loads(path_.read_text())


def save(name, data):
    RESULTS.mkdir(exist_ok=True)
    tmp = RESULTS / (name + ".new")
    tmp.write_text(json.dumps(data, indent=1, sort_keys=True, ensure_ascii=False) + "\n")
    tmp.replace(RESULTS / name)


def get(url, data=None, tries=5, pause=0.0, timeout=60, headers=None):
    """Return (status, body bytes). Retries on 429 and server errors with a growing pause."""
    head = {"User-Agent": AGENT}
    head.update(headers or {})
    status, body = 0, b""
    for attempt in range(tries):
        if pause:
            time.sleep(pause)
        try:
            request = urllib.request.Request(url, data=data, headers=head)
            with urllib.request.urlopen(request, timeout=timeout) as reply:
                return reply.status, reply.read()
        except urllib.error.HTTPError as error:
            status, body = error.code, error.read()[:600]
            if status not in (429, 500, 502, 503, 504):
                return status, body
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as error:
            status, body = 0, str(error).encode()[:600]
        if attempt + 1 < tries:
            time.sleep(min(60, 4 * 2 ** attempt))
    return status, body


def get_json(url, **kw):
    status, body = get(url, **kw)
    if status != 200:
        return status, None
    try:
        return status, json.loads(body)
    except ValueError:
        return -1, None


def gh(*args):
    for attempt in range(4):
        run = subprocess.run(["gh", "api", *args], capture_output=True, text=True)
        if run.returncode == 0:
            return json.loads(run.stdout) if run.stdout.strip() else None
        if "rate limit" in run.stderr.lower() or "HTTP 5" in run.stderr:
            time.sleep(20 * (attempt + 1))
            continue
        break
    return {"__error__": run.stderr.strip()[:300], "__stdout__": run.stdout[:2000]}


# ---------------------------------------------------------------- GitHub

FRAGMENT = """fragment R on Repository { nameWithOwner createdAt pushedAt isArchived isFork parent { nameWithOwner }
 stargazerCount licenseInfo { spdxId } hasIssuesEnabled
 openIssues: issues(states: OPEN) { totalCount } closedIssues: issues(states: CLOSED) { totalCount }
 releases(first: 10, orderBy: {field: CREATED_AT, direction: DESC}) { totalCount nodes { tagName publishedAt isPrerelease isDraft } }
 tags: refs(refPrefix: "refs/tags/", first: 1, orderBy: {field: TAG_COMMIT_DATE, direction: DESC}) { totalCount
   nodes { name target { ... on Commit { committedDate } ... on Tag { tagger { date } target { ... on Commit { committedDate } } } } } }
 defaultBranchRef { name target { ... on Commit { committedDate year: history(since: "%sT00:00:00Z") { totalCount } all: history { totalCount } } } } }
""" % YEAR_AGO


def contributors(repo):
    counts = []
    for page in range(1, 7):
        rows = gh("repos/%s/contributors?per_page=100&page=%d" % (repo, page))
        if isinstance(rows, dict):
            return {"error": rows.get("__error__", "no list")}
        if not rows:
            break
        for row in rows:
            login = row.get("login", "").lower()
            bot = row.get("type") == "Bot" or login.endswith("[bot]") or login.endswith("-bot") or login in PEOPLE_BOTS
            counts.append([row.get("contributions", 0), "bot" if bot else "person"])
        if len(rows) < 100:
            break
    people = sorted((c for c, kind in counts if kind == "person"), reverse=True)
    return {
        "listed": len(counts), "bots": sum(kind == "bot" for _, kind in counts), "people": len(people),
        "people_5_or_more": sum(c >= 5 for c in people),
        "top_share": round(people[0] / sum(people), 4) if people else None,
        "commits_by_people": sum(people), "truncated": len(counts) >= 500,
        "counts": counts,
    }


def github():
    out = load("github.json")
    repos = repositories()
    todo = [v["repo"] for k, v in repos.items() if k not in out]
    log("github: %d repositories, %d to fetch" % (len(repos), len(todo)))
    for start in range(0, len(todo), 5):
        chunk = todo[start:start + 5]
        body = " ".join('a%d: repository(owner: "%s", name: "%s") { ...R }' % (i, *r.split("/"))
                        for i, r in enumerate(chunk))
        reply = gh("graphql", "-f", "query=" + FRAGMENT + "query { " + body + " }")
        if "__error__" in reply:
            # gh exits non-zero when one repository is missing; the data for the rest is on stdout
            try:
                reply = json.loads(reply["__stdout__"])
            except ValueError:
                reply = {"data": {}}
                for i, r in enumerate(chunk):
                    one = gh("graphql", "-f", "query=%squery { a: repository(owner: \"%s\", name: \"%s\") { ...R } }"
                             % (FRAGMENT, *r.split("/")))
                    reply["data"]["a%d" % i] = (one.get("data") or {}).get("a") if "__error__" not in one else None
        for i, r in enumerate(chunk):
            node = (reply.get("data") or {}).get("a%d" % i)
            if node is None:
                out[r.lower()] = {"error": "not readable", "repo": r}
                continue
            entry = {"repo": r, "graphql": node, "contributors": contributors(node["nameWithOwner"])}
            if (node.get("licenseInfo") or {}).get("spdxId") in (None, "NOASSERTION"):
                entry["licence_file"] = licence_file(node["nameWithOwner"])
            out[r.lower()] = entry
        save("github.json", out)
        log("  github", min(start + 5, len(todo)), "/", len(todo))
    save("github.json", out)


def licence_file(repo):
    reply = gh("repos/%s/license" % repo)
    if "__error__" in reply:
        return {"found": False}
    import base64
    text = base64.b64decode(reply.get("content", "")).decode("utf-8", "replace")
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    return {"found": True, "file": reply.get("name"), "first_lines": [ln[:160] for ln in lines[:4]]}


# ---------------------------------------------------------------- registries

def repo_in(text, repo):
    return bool(repo) and repo.lower() in json.dumps(text).lower()


def pypi(name, repo):
    status, d = get_json("https://pypi.org/pypi/%s/json" % name, pause=0.2)
    if d is None:
        return {"status": status}
    uploads = sorted(f["upload_time_iso_8601"][:10] for files in d["releases"].values() for f in files)
    info = d["info"]
    entry = {"status": status, "version": info["version"], "first": uploads[0] if uploads else None,
             "last": uploads[-1] if uploads else None, "licence": (info.get("license_expression") or info.get("license") or "")[:120],
             "links": info.get("project_urls") or {}, "summary": (info.get("summary") or "")[:160],
             "link_verified": repo_in([info.get("project_urls"), info.get("home_page")], repo)}
    s2, r = get_json("https://pypistats.org/api/packages/%s/recent" % name.lower(), pause=2.5, tries=6)
    entry["downloads_status"] = s2
    entry["downloads_month"] = r["data"]["last_month"] if r else None
    return entry


def npm(name, repo):
    status, d = get_json("https://registry.npmjs.org/%s" % name.replace("/", "%2F"), pause=0.3)
    if d is None or "time" not in d:
        return {"status": status}
    times = sorted(v[:10] for k, v in d["time"].items() if k not in ("created", "modified", "unpublished"))
    latest = d.get("dist-tags", {}).get("latest")
    entry = {"status": status, "version": latest, "first": d["time"].get("created", "")[:10] or None,
             "last": times[-1] if times else None, "licence": str(d.get("license", ""))[:120],
             "repository": d.get("repository"), "summary": (d.get("description") or "")[:160],
             "link_verified": repo_in([d.get("repository"), d.get("homepage")], repo)}
    s2, r = get_json("https://api.npmjs.org/downloads/point/last-month/%s" % name, pause=1.5, tries=6)
    entry["downloads_status"] = s2
    entry["downloads_month"] = r.get("downloads") if r else None
    s3, r = get_json("https://registry.npmjs.org/-/v1/search?%s" % urllib.parse.urlencode({"text": name, "size": 20}), pause=1.0)
    for obj in (r or {}).get("objects", []):
        if obj["package"]["name"] == name and obj.get("dependents") is not None:
            entry["dependents"] = int(obj["dependents"])
    return entry


def crate(name, repo):
    status, d = get_json("https://crates.io/api/v1/crates/%s" % name, pause=1.1)
    if d is None:
        return {"status": status}
    c = d["crate"]
    versions = sorted(v["created_at"][:10] for v in d.get("versions") or [])
    entry = {"status": status, "version": c.get("max_stable_version") or c.get("max_version"),
             "first": c["created_at"][:10], "last": (versions[-1] if versions else c["updated_at"][:10]),
             "downloads_90d": c.get("recent_downloads"), "downloads_all": c.get("downloads"),
             "repository": c.get("repository"), "summary": (c.get("description") or "")[:160],
             "licence": ((d.get("versions") or [{}])[0].get("license") or "")[:120],
             "link_verified": repo_in([c.get("repository"), c.get("homepage")], repo)}
    _, r = get_json("https://crates.io/api/v1/crates/%s/reverse_dependencies?per_page=1" % name, pause=1.1)
    entry["dependents"] = r["meta"]["total"] if r else None
    return entry


def registries():
    out = load("registries.json")
    repos = repositories()
    jobs = []
    for key, info in repos.items():
        for kind, names in PACKAGES.get(key, {}).items():
            jobs += [(key, kind, n, info["repo"]) for n in names]
    text = " ".join(doc_text().values())
    for key, (mapping, word) in PACKAGE_ONLY.items():
        if word in text:
            for kind, names in mapping.items():
                jobs += [(key, kind, n, None) for n in names]
    fetch = {"pypi": pypi, "npm": npm, "crates": crate}
    log("registries: %d packages" % len(jobs))
    for number, (key, kind, name, repo) in enumerate(jobs, 1):
        slot = out.setdefault(key, {})
        old = slot.get("%s:%s" % (kind, name))
        missing = old and old.get("status") == 200 and kind != "crates" and old.get("downloads_month") is None
        if old and old.get("status") in (200, 404) and not missing:
            continue
        slot["%s:%s" % (kind, name)] = fetch[kind](name, repo)
        save("registries.json", out)
        log("  registry", number, "/", len(jobs), kind, name, slot["%s:%s" % (kind, name)].get("status"))
    save("registries.json", out)


def readmes():
    """For a package whose registry entry does not link back, look for its install line in the project's README."""
    import base64
    out = load("registries.json")
    cache = {}
    for key, items in out.items():
        repo = repositories().get(key, {}).get("repo")
        for name, v in items.items():
            if v.get("status") != 200 or v.get("link_verified") or not repo or "readme_names_package" in v:
                continue
            if repo not in cache:
                reply = gh("repos/%s/readme" % repo)
                cache[repo] = base64.b64decode(reply["content"]).decode("utf-8", "replace") if reply and "content" in reply else ""
            kind, pkg = name.split(":", 1)
            esc = re.escape(pkg)
            pattern = {"pypi": r"(pip3? install|uv add|uv pip install|poetry add|pipx install)[^\n]*(?<![\w-])%s(?![\w-])" % esc,
                       "npm": r"(npm (install|i)|pnpm (add|install)|yarn add|bun add)[^\n]*(?<![\w/-])%s(?![\w-])" % esc,
                       "crates": r"cargo add[^\n]*(?<![\w-])%s(?![\w-])|(?<![\w-])%s\s*=\s*[\"{]" % (esc, esc)}[kind]
            v["readme_names_package"] = bool(re.search(pattern, cache[repo], re.I))
            log("  readme", key, name, v["readme_names_package"])
    save("registries.json", out)


# ---------------------------------------------------------------- papers

def norm(title):
    return re.sub(r"[^a-z0-9]+", " ", (title or "").lower()).strip()


def same_title(a, b):
    a, b = norm(a), norm(b)
    return bool(a) and bool(b) and (a == b or (min(len(a), len(b)) > 30 and (a.startswith(b) or b.startswith(a))))


def arxiv_meta(ids):
    ns = {"a": "http://www.w3.org/2005/Atom", "x": "http://arxiv.org/schemas/atom"}
    status, body = get("https://export.arxiv.org/api/query?max_results=100&id_list=" + ",".join(ids), pause=3, timeout=120)
    out = {}
    if status != 200:
        log("  arxiv api", status)
        return out
    for entry in ET.fromstring(body).findall("a:entry", ns):
        key = re.sub(r"v\d+$", "", entry.findtext("a:id", "", ns).rsplit("/abs/", 1)[-1])
        summary = entry.findtext("a:summary", "", ns)
        comment = entry.findtext("x:comment", None, ns)
        out[key] = {
            "title": " ".join(entry.findtext("a:title", "", ns).split()),
            "published": entry.findtext("a:published", "", ns)[:10], "updated": entry.findtext("a:updated", "", ns)[:10],
            "authors": [a.findtext("a:name", "", ns) for a in entry.findall("a:author", ns)],
            "comment": " ".join(comment.split()) if comment else None,
            "journal_ref": entry.findtext("x:journal_ref", None, ns), "doi": entry.findtext("x:doi", None, ns),
            "version": entry.findtext("a:id", "", ns).rsplit("v", 1)[-1],
            "code_in_record": code_links(summary + " " + (comment or "")),
        }
    return out


def code_links(text):
    found = re.findall(r"(?:github\.com|gitlab\.com|huggingface\.co/datasets|anonymous\.4open\.science)/[\w./-]+", text)
    return sorted({f.rstrip("./-") for f in found})


def full_text(key):
    status, body = get("https://arxiv.org/html/" + key, pause=3)
    if status == 200:
        text = body.decode("utf-8", "replace")
        text = re.sub(r"<a [^>]*href=\"(https?://[^\"]+)\"[^>]*>", r" \1 ", text)
        return "html", re.sub(r"<[^>]+>", " ", text)
    status, body = get("https://arxiv.org/pdf/" + key, pause=3, timeout=120)
    if status != 200 or not body.startswith(b"%PDF"):
        return "none", ""
    with tempfile.TemporaryDirectory() as folder:
        pdf = pathlib.Path(folder) / "paper.pdf"
        pdf.write_bytes(body)
        run = subprocess.run(["pdftotext", str(pdf), "-"], capture_output=True, text=True, errors="replace")
    return "pdf", run.stdout


def code_in_text(text):
    """Code links with the words around them, so that a person can tell the authors' own link from a citation."""
    text = " ".join(text.split())
    out, seen = [], set()
    for m in re.finditer(r"(?:https?://)?(?:github\.com|gitlab\.com|anonymous\.4open\.science)/[\w./-]+", text):
        link = re.sub(r"^https?://", "", m[0]).rstrip("./-")
        around = text[max(0, m.start() - 160):m.start()]
        own = bool(re.search(r"(?i)(our (source )?code|code (is|are|and data|can be)|available (at|on)|"
                             r"open[- ]sourced?|implementation is|artifacts?|we release|released at|source code)", around))
        if link in seen:
            continue
        seen.add(link)
        out.append({"link": link, "own_wording": own, "before": around[-110:]})
    return out[:25]


def semantic(ids):
    fields = "title,venue,publicationVenue,year,citationCount,publicationTypes,externalIds,journal,publicationDate,openAccessPdf"
    status, d = get_json("https://api.semanticscholar.org/graph/v1/paper/batch?fields=" + fields,
                         data=json.dumps({"ids": ["ARXIV:" + i for i in ids]}).encode(),
                         headers={"Content-Type": "application/json"}, tries=8, pause=2)
    log("  semantic scholar batch", status)
    return dict(zip(ids, d)) if d else {}


def semantic_title(title):
    fields = "title,venue,publicationVenue,year,citationCount,publicationTypes,externalIds,journal"
    q = urllib.parse.urlencode({"query": title, "fields": fields})
    status, d = get_json("https://api.semanticscholar.org/graph/v1/paper/search/match?" + q, tries=8, pause=2)
    if d and d.get("data") and same_title(title, d["data"][0].get("title")):
        return d["data"][0]
    return {"error": status}


def openalex(title, key):
    q = urllib.parse.urlencode({
        "filter": "title.search:" + re.sub(r"[^\w\s-]", " ", title), "per-page": 10,
        "select": "id,title,publication_year,cited_by_count,is_retracted,type,primary_location,locations,doi"})
    status, d = get_json("https://api.openalex.org/works?" + q, pause=1.0, tries=4)
    if d is None:
        return {"status": status}
    works = []
    for w in d.get("results", []):
        if not same_title(title, w.get("title")):
            continue
        sources = []
        for loc in w.get("locations") or []:
            src = loc.get("source") or {}
            sources.append({"name": src.get("display_name"), "type": src.get("type"), "version": loc.get("version")})
        works.append({"id": w["id"], "year": w.get("publication_year"), "cited_by": w.get("cited_by_count"),
                      "retracted": w.get("is_retracted"), "type": w.get("type"), "doi": w.get("doi"), "sources": sources})
    return {"status": status, "works": works}


REPEAT = re.compile(r"(?i)reproduc|replicab|replicat|revisit|re-?evaluat|re-?examin|experimental (evaluation|study|"
                    r"analysis|comparison)|an (empirical|experimental)|benchmark|comparative|a closer look|critical|survey")


def citing(paper_id, authors):
    rows, offset, status = [], 0, 200
    while offset < 2000:
        url = ("https://api.semanticscholar.org/graph/v1/paper/%s/citations?fields=title,year,venue,authors&limit=1000&offset=%d"
               % (paper_id, offset))
        status, d = get_json(url, tries=8, pause=2)
        if d is None:
            break
        rows += [r["citingPaper"] for r in d.get("data") or []]
        if d.get("next") is None:
            break
        offset = d["next"]
    surnames = {norm(a).split()[-1] for a in authors if norm(a)}
    picked = []
    for r in rows:
        if r.get("title") and REPEAT.search(r["title"]):
            other = {norm(a["name"]).split()[-1] for a in r.get("authors") or [] if norm(a.get("name", ""))}
            picked.append({"title": r["title"], "year": r.get("year"), "venue": r.get("venue"),
                           "shared_surname": bool(surnames & other)})
    return {"status": status, "citations_read": len(rows), "candidates": picked}


def github_title(title):
    short = re.sub(r"[^\w\s-]", " ", title.split(":")[0])
    if len(short.split()) < 3:
        short = re.sub(r"[^\w\s-]", " ", title)
    short = " ".join(short.split()[:8])
    time.sleep(2.2)
    reply = gh("-X", "GET", "search/repositories", "-f", "q=" + short, "-f", "per_page=5")
    if "__error__" in reply:
        return {"error": reply["__error__"]}
    return {"query": short, "total": reply["total_count"],
            "top": [{"repo": r["full_name"], "stars": r["stargazers_count"], "description": (r.get("description") or "")[:160]}
                    for r in reply["items"]]}


def papers():
    out = load("papers.json")
    ids = arxiv_ids()
    text = " ".join(doc_text().values())
    wanted = {k: {"documents": v, "arxiv": k} for k, v in ids.items()}
    for key, title, mark in OTHER_PAPERS:
        if mark in text:
            wanted[key] = {"documents": [d for d, t in doc_text().items() if mark in t], "title": title}
    for key, value in wanted.items():
        out.setdefault(key, {}).update(value)
    arx = [k for k in wanted if "arxiv" in wanted[k]]
    if arx and any("meta" not in out[k] for k in arx):
        for k, v in arxiv_meta(arx).items():
            if k in out:
                out[k]["meta"] = v
                out[k]["title"] = v["title"]
        save("papers.json", out)
    need = [k for k in arx if not out[k].get("semantic")]
    if need:
        for k, v in semantic(need).items():
            if v:
                out[k]["semantic"] = v
        save("papers.json", out)
    for number, key in enumerate(wanted, 1):
        p = out[key]
        title = p.get("title")
        if not title:
            log("  no title for", key)
            continue
        if not p.get("semantic") or p["semantic"].get("error"):
            p["semantic"] = semantic_title(title)
        if p.get("openalex", {}).get("status") != 200:
            p["openalex"] = openalex(title, key)
        if "arxiv" in p and "text" not in p:
            kind, body = full_text(key)
            p["text"] = {"kind": kind, "code": code_in_text(body)}
        record = (p.get("meta") or {}).get("code_in_record") or []
        own = [c for c in p.get("text", {}).get("code", []) if c["own_wording"]]
        if not record and not own and ("github_search" not in p or p["github_search"].get("error")):
            p["github_search"] = github_title(title)
        sem = p.get("semantic") or {}
        if sem.get("paperId") and (sem.get("citationCount") or 0) > 0 and p.get("citing", {}).get("status") != 200:
            p["citing"] = citing(sem["paperId"], (p.get("meta") or {}).get("authors") or [])
        save("papers.json", out)
        log("  paper", number, "/", len(wanted), key, "s2", sem.get("citationCount"),
            "oa", p["openalex"].get("status"))


# ---------------------------------------------------------------- quotes from issues and forums

def flat(text):
    text = (text or "").replace("’", "'").replace("‘", "'").replace("“", '"').replace("”", '"')
    text = re.sub(r"[*_`>#]|<[^>]{0,80}>", " ", text)
    return " ".join(text.split()).lower()


def quote_pairs():
    pairs = []
    for name, text in doc_text().items():
        for number, line in enumerate(text.splitlines(), 1):
            links = re.findall(r"https://github\.com/([\w.-]+/[\w.-]+)/(?:issues|pull|discussions)/(\d+)(?:#issuecomment-(\d+))?", line)
            forum = re.findall(r"news\.ycombinator\.com/item\?id=(\d+)", line)
            if not links and not forum:
                continue
            bare = re.sub(r"\]\([^)]*\)", "]", line)
            others = [u.rstrip(".,;:'") for u in re.findall(r"https?://[^\s)<>\]\"`]+", line)
                      if not re.match(r"https://github\.com/[\w.-]+/[\w.-]+/(issues|pull|discussions)/", u)]
            for quote in re.findall(r"\"([^\"]{12,}?)\"", bare):
                if "`" in quote or not quote[0].isalnum():
                    continue
                pairs.append({"document": name, "line": number, "quote": quote, "line_urls": others[:6],
                              "threads": ["%s#%s" % (r, n) for r, n, _ in links if not r.lower().startswith(OWN)],
                              "forum": forum})
    return [p for p in pairs if p["threads"] or p["forum"]]


def thread(ref):
    repo, number = ref.split("#")
    issue = gh("repos/%s/issues/%s" % (repo, number))
    if "__error__" in issue:
        return {"error": issue["__error__"]}
    posts = [issue]
    for url in ("repos/%s/issues/%s/comments" % (repo, number), "repos/%s/pulls/%s/comments" % (repo, number)):
        if "pulls" in url and "pull_request" not in issue:
            continue
        for page in range(1, 6):
            rows = gh(url + "?per_page=100&page=%d" % page)
            if isinstance(rows, dict) or not rows:
                break
            posts += rows
            if len(rows) < 100:
                break
    return {"issue": issue, "posts": posts}


def page_text(url):
    m = re.match(r"https://github\.com/([\w.-]+/[\w.-]+)/blob/([^/]+)/(.+)", url)
    if m:
        url = "https://raw.githubusercontent.com/%s/%s/%s" % m.groups()
    m = re.match(r"https://github\.com/([\w.-]+/[\w.-]+)/?(#readme)?$", url)
    if m:
        import base64
        reply = gh("repos/%s/readme" % m[1])
        return base64.b64decode(reply.get("content", "")).decode("utf-8", "replace") if "content" in (reply or {}) else ""
    if "github.com" in url:
        return ""
    status, body = get(url.split("#")[0], tries=2, pause=0.5, timeout=45)
    return re.sub(r"<[^>]+>", " ", body.decode("utf-8", "replace")) if status == 200 else ""


def quotes():
    cache = {}
    results = []
    for pair in quote_pairs():
        wanted = [flat(q) for q in re.split(r"\.\.\.|…", pair["quote"]) if flat(q).strip(" .,;:!?")]
        wanted = [w.strip(" .,;:!?") for w in wanted]
        row = dict(pair, found=None)
        for ref in pair["threads"]:
            if ref not in cache:
                cache[ref] = thread(ref)
            t = cache[ref]
            if "error" in t:
                row.setdefault("errors", []).append(ref)
                continue
            issue = t["issue"]
            people = {p["user"]["login"] for p in t["posts"] if p.get("user") and p["user"].get("type") != "Bot"}
            info = {"thread": ref, "state": issue.get("state"), "state_reason": issue.get("state_reason"),
                    "created": issue.get("created_at", "")[:10], "people_in_thread": len(people),
                    "reactions": (issue.get("reactions") or {}).get("total_count"),
                    "opener": issue.get("author_association")}
            row.setdefault("thread_info", []).append(info)
            for index, post in enumerate(t["posts"]):
                body = flat((post.get("title") or "") + " " + (post.get("body") or ""))
                if wanted and all(w in body for w in wanted):
                    row["found"] = {"thread": ref, "where": "opening post or title" if index == 0 else "comment",
                                    "author": post.get("author_association"),
                                    "bot": (post.get("user") or {}).get("type") == "Bot",
                                    "date": post.get("created_at", "")[:10]}
                    break
            if row["found"]:
                break
        for item in pair["forum"]:
            if row["found"]:
                break
            status, d = get_json("https://hn.algolia.com/api/v1/items/" + item, pause=1)
            stack = [d] if d else []
            while stack:
                node = stack.pop()
                body = flat(re.sub(r"<[^>]+>", " ", (node.get("title") or "") + " " + (node.get("text") or "")).replace("&#x27;", "'").replace("&quot;", '"'))
                if wanted and all(w in body for w in wanted):
                    row["found"] = {"thread": "hn:" + item, "where": "forum post", "date": (node.get("created_at") or "")[:10]}
                    break
                stack += node.get("children") or []
        if not row["found"]:
            for url in pair["line_urls"]:
                text = page_text(url)
                if wanted and all(w in flat(text) for w in wanted):
                    row["found"] = {"thread": url, "where": "linked page, not the thread", "date": ""}
                    break
        results.append(row)
        log("  quote", pair["document"].rsplit("/", 1)[-1], pair["line"], "found" if row["found"] else "NOT FOUND")
    save("quotes.json", results)


# ---------------------------------------------------------------- other web pages

def web():
    out = load("web.json")
    skip = re.compile(r"https?://(?:www\.)?(github\.com|arxiv\.org)/")
    todo = [u for u in urls() if not skip.match(u)]
    log("web: %d pages" % len(todo))
    for url in sorted(todo):
        if out.get(url, {}).get("status") == 200:
            continue
        m = re.match(r"https://crates\.io/crates/([\w-]+)$", url)
        status, body = get(("https://crates.io/api/v1/crates/" + m[1]) if m else url.split("#")[0],
                           tries=3, pause=1.1 if m else 0.4, timeout=45)
        title = re.search(rb"(?is)<title[^>]*>(.*?)</title>", body or b"")
        out[url] = {"status": status, "bytes": len(body),
                    "title": " ".join(title[1].decode("utf-8", "replace").split())[:160] if title else None}
    save("web.json", {k: v for k, v in out.items() if k in set(todo)})
    # a source outside GitHub whose version and date can be read from its page
    if any("sqlite.org/vec1" in u for u in urls()):
        status, body = get("https://sqlite.org/vec1.html", tries=3, pause=1)
        text = re.sub(r"<[^>]+>", " ", body.decode("utf-8", "replace"))
        save("vec1.json", {"status": status, "mentions": [" ".join(m.split()) for m in
                           re.findall(r"(?i)((?:version \d|updated on)[^<.]{0,60})", text)[:8]]})


def main():
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    steps = {"github": github, "registries": registries, "readmes": readmes, "papers": papers, "quotes": quotes, "web": web}
    for name, run in steps.items():
        if step in ("all", name):
            log("==", name)
            run()
    meta = load("meta.json") if step != "all" else {}
    meta.update({"as_of": TODAY, "fetched": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                 "repositories": len(repositories()), "arxiv": len(arxiv_ids())})
    save("meta.json", meta)


if __name__ == "__main__":
    main()
