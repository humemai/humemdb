"""Public facts about every project the Python binding note names: wheels on PyPI and the flags of
the credibility note (docs/research/credibility.md, "Flag rules").

    uv run --no-project python -I sources.py           # fetch, write results/sources.json
    uv run --no-project python -I sources.py --cached  # only re-apply the rules to the saved facts

Needs gh (logged in). Reads PyPI, pypistats.org, crates.io, and the GitHub API. No name, key, or
email address is sent, and no third-party code is downloaded or run.
"""

import datetime
import json
import pathlib
import subprocess
import sys
import time
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
OUT = HERE / "results" / "sources.json"
AGENT = "research-script/1.0"
AS_OF = datetime.date(2026, 12, 1)

# repository -> (PyPI package or None, crate or None). The stdlib sqlite3 has no package.
PROJECTS = {
    "python/cpython": (None, None),
    "rogerbinns/apsw": ("apsw", None),
    "omnilib/aiosqlite": ("aiosqlite", None),
    "duckdb/duckdb-python": ("duckdb", None),
    "LadybugDB/ladybug-python": ("ladybug", None),
    "kuzudb/kuzu": ("kuzu", None),
    "neo4j/neo4j-python-driver": ("neo4j", None),
    "neo4j/neo4j-python-driver-rust-ext": ("neo4j-rust-ext", None),
    "pola-rs/polars": ("polars", None),
    "lancedb/lancedb": ("lancedb", None),
    "pydantic/pydantic": ("pydantic-core", None),
    "tursodatabase/turso": ("pyturso", None),
    "GrafeoDB/grafeo": ("grafeo", None),
    "velr-ai/velr": ("velr", None),
    "relatedb/relate": ("relate-db", None),
    "oxigraph/oxigraph": ("pyoxigraph", None),
    "FalkorDB/falkordblite": ("falkordblite", None),
    "colliery-io/graphqlite": ("graphqlite", None),
    "surrealdb/surrealdb.py": ("surrealdb", None),
    "cberner/redb": (None, "redb"),
    "cozodb/cozo": ("pycozo", None),
    "PyO3/pyo3": (None, "pyo3"),
    "PyO3/maturin": ("maturin", None),
    "PyO3/pyo3-async-runtimes": (None, "pyo3-async-runtimes"),
    "Jij-Inc/pyo3-stub-gen": (None, "pyo3-stub-gen"),
    "kylebarron/arro3": ("arro3-core", "pyo3-arrow"),
    "ArcadeData/arcadedb-python": ("arcadedb", None),
}
BOTS = {"dependabot", "renovate", "github-actions", "pre-commit-ci", "copilot", "claude", "devin-ai-integration"}

QUERY = """query($o: String!, $n: String!) { repository(owner: $o, name: $n) {
 nameWithOwner createdAt isArchived stargazerCount licenseInfo { spdxId }
 open: issues(states: OPEN) { totalCount } closed: issues(states: CLOSED) { totalCount }
 releases(first: 1, orderBy: {field: CREATED_AT, direction: DESC}) { nodes { tagName publishedAt } }
 tags: refs(refPrefix: "refs/tags/", first: 1, orderBy: {field: TAG_COMMIT_DATE, direction: DESC}) { nodes { name
   target { ... on Commit { committedDate } ... on Tag { target { ... on Commit { committedDate } } } } } }
 defaultBranchRef { target { ... on Commit { committedDate } } } } }"""


def get_json(url, pause=0.0):
    for attempt in range(5):
        time.sleep(pause)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            time.sleep(5 * (attempt + 1))
        except (urllib.error.URLError, TimeoutError):
            time.sleep(5 * (attempt + 1))
    return None


def gh(*args):
    run = subprocess.run(["gh", "api", *args], capture_output=True, text=True)
    return json.loads(run.stdout) if run.returncode == 0 and run.stdout.strip() else None


def contributors(repo):
    counts = []
    for page in range(1, 6):
        rows = gh("repos/%s/contributors?per_page=100&page=%d" % (repo, page))
        if not isinstance(rows, list) or not rows:
            break
        for row in rows:
            login = (row.get("login") or "").lower()
            bot = row.get("type") == "Bot" or login.endswith("[bot]") or login in BOTS
            if not bot:
                counts.append(row.get("contributions", 0))
        if len(rows) < 100:
            break
    people = sorted(counts, reverse=True)
    return {"people": len(people), "people_5_or_more": sum(c >= 5 for c in people),
            "top_share": round(people[0] / sum(people), 3) if people and sum(people) else None,
            "truncated": len(people) >= 500}


def wheels(files):
    """Summarise the files of one PyPI release by platform and ABI."""
    whl = [f for f in files if f["filename"].endswith(".whl")]
    tags = [f["filename"][:-4].split("-")[-3:] for f in whl]  # python, abi, platform
    plat = " ".join(t[2] for t in tags)
    linux = [f for f, t in zip(whl, tags) if "manylinux" in t[2] and "x86_64" in t[2]]
    pure = [f for f, t in zip(whl, tags) if t[2] == "any"]
    size = (linux or pure or [{"size": None}])[0]["size"]
    return {
        "wheels": len(whl),
        "pure": bool(pure) and len(pure) == len(whl),
        "abi3": any(t[1] == "abi3" or "abi3" in t[1] for t in tags),
        "free_threaded": any(t[1].endswith("t") and t[1].startswith("cp3") for t in tags),
        "musllinux": "musllinux" in plat,
        "macos_arm64": "arm64" in plat or "universal2" in plat,
        "macos_x86_64": ("macosx" in plat and "x86_64" in plat) or "universal2" in plat,
        "windows": "win" in plat,
        "linux_x86_64_mb": round(size / 1e6, 1) if size else None,
        "pythons": sorted({t[0] for t in tags}),
    }


def pypi(name):
    d = get_json("https://pypi.org/pypi/%s/json" % name, pause=0.2)
    if d is None:
        return None
    ver = d["info"]["version"]
    files = d["releases"].get(ver) or d.get("urls") or []
    uploads = sorted(f["upload_time_iso_8601"][:10] for fs in d["releases"].values() for f in fs)
    stats = get_json("https://pypistats.org/api/packages/%s/recent" % name.lower(), pause=2.5)
    return {"version": ver, "released": min((f["upload_time_iso_8601"][:10] for f in files), default=None),
            "first": uploads[0] if uploads else None, "requires_python": d["info"].get("requires_python"),
            "licence": (d["info"].get("license_expression") or d["info"].get("license") or "")[:80],
            "downloads_month": stats["data"]["last_month"] if stats else None, **wheels(files)}


def crate(name):
    d = get_json("https://crates.io/api/v1/crates/%s" % name, pause=1.0)
    if d is None:
        return None
    c = d["crate"]
    return {"version": c["max_stable_version"], "recent_downloads": c.get("recent_downloads"),
            "created": c["created_at"][:10], "updated": c["updated_at"][:10]}


def github(repo):
    o, n = repo.split("/")
    r = gh("graphql", "-f", "query=" + QUERY, "-f", "o=" + o, "-f", "n=" + n)
    node = ((r or {}).get("data") or {}).get("repository")
    if node is None:
        return None
    rel = (node["releases"]["nodes"] or [{}])[0]
    tag = (node["tags"]["nodes"] or [{}])[0]
    tgt = tag.get("target") or {}
    tag_date = tgt.get("committedDate") or (tgt.get("target") or {}).get("committedDate")
    return {"created": node["createdAt"][:10], "archived": node["isArchived"], "stars": node["stargazerCount"],
            "licence": (node["licenseInfo"] or {}).get("spdxId"), "open_issues": node["open"]["totalCount"],
            "closed_issues": node["closed"]["totalCount"],
            "last_commit": ((node["defaultBranchRef"] or {}).get("target") or {}).get("committedDate", "")[:10],
            "last_release": (rel.get("publishedAt") or tag_date or "")[:10] or None,
            "last_release_name": rel.get("tagName") or tag.get("name"),
            "contributors": contributors(repo)}


def days(text):
    return (AS_OF - datetime.date.fromisoformat(text)).days if text else None


def flags(f):
    """The project flags of docs/research/credibility.md, applied to one project's facts."""
    g, p, c = f.get("github") or {}, f.get("pypi") or {}, f.get("crate") or {}
    out = []
    if g.get("archived"):
        out.append("archived")
    age = days(g.get("last_commit"))
    if age is not None and age > 365:
        out.append("dormant")
    elif age is not None and age > 180:
        out.append("quiet")
    if not g.get("licence") and not p.get("licence"):
        out.append("no-licence")
    starts = [d for d in (g.get("created"), p.get("first"), c.get("created")) if d]
    if any(days(d) < 365 for d in starts):  # the repository or the first release, as in credibility/render.py
        out.append("young")
    rel = max([d for d in (g.get("last_release"), p.get("released"), c.get("updated")) if d], default=None)
    if rel is None or days(rel) > 365:
        out.append("old-release")
    k = g.get("contributors") or {}
    if k and not k.get("truncated") and (k.get("people_5_or_more", 0) < 3 or (k.get("top_share") or 0) >= 0.8):
        out.append("one-person")
    dl = p.get("downloads_month")
    crate_dl = c.get("recent_downloads")
    if (p or c) and (dl is None or dl < 1000) and (crate_dl is None or crate_dl < 3000) and (dl is not None or crate_dl is not None):
        out.append("little-use")
    if g and g.get("open_issues", 0) >= 50 and g["open_issues"] > g.get("closed_issues", 0):
        out.append("backlog")
    hard = {"archived", "dormant", "no-licence"} & set(out)
    soft = [x for x in out if x not in hard]
    grade = "weak" if hard or len(soft) >= 3 else "caution" if soft else "no flag"
    return out, grade


def main():
    cached = json.loads(OUT.read_text()) if "--cached" in sys.argv and OUT.exists() else {}
    facts = cached.get("projects", {})
    for repo, (pkg, crate_name) in PROJECTS.items():
        if repo not in facts:
            facts[repo] = {"pypi_name": pkg, "crate_name": crate_name, "github": github(repo),
                           "pypi": pypi(pkg) if pkg else None, "crate": crate(crate_name) if crate_name else None}
            print(repo, file=sys.stderr)
        facts[repo]["flags"], facts[repo]["grade"] = flags(facts[repo])
    OUT.parent.mkdir(exist_ok=True)
    fetched = cached.get("fetched") or datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M UTC")
    OUT.write_text(json.dumps({"fetched": fetched,
                               "as_of": AS_OF.isoformat(), "projects": facts}, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
