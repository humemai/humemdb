"""Write the tables of docs/research/python-binding.md from results/.

    uv run --no-project python -I report.py           # rewrite the marked blocks in the note
    uv run --no-project python -I report.py --check   # fail if the note differs from results/

Each table sits between `<!-- table:NAME -->` and `<!-- /table:NAME -->`. Change results/ (by
running run.sh and sources.py), never the tables by hand.
"""

import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
NOTE = HERE.parents[1] / "python-binding.md"
RES = HERE / "results"
ARMS = [("sqlite3", "`sqlite3` (C, stdlib)"), ("apsw", "`apsw` (C)"), ("turso", "`pyturso` (Rust, PyO3)"),
        ("probe", "probe (Rust, PyO3, cp314)"), ("probe-abi3", "probe (Rust, PyO3, abi3)"),
        ("duckdb", "`duckdb` (C++, nanobind)"), ("ladybug", "`ladybug` (C++, pybind11)"),
        ("grafeo", "`grafeo` (Rust, PyO3)"), ("falkordblite", "`falkordblite` (server over a socket)")]
PACKAGES = [("python/cpython", "`sqlite3`"), ("rogerbinns/apsw", "`apsw`"), ("omnilib/aiosqlite", "`aiosqlite`"),
            ("duckdb/duckdb-python", "`duckdb`"), ("LadybugDB/ladybug-python", "`ladybug`"), ("kuzudb/kuzu", "`kuzu`"),
            ("neo4j/neo4j-python-driver", "`neo4j`"), ("neo4j/neo4j-python-driver-rust-ext", "`neo4j-rust-ext`"),
            ("pola-rs/polars", "`polars`"), ("lancedb/lancedb", "`lancedb`"), ("pydantic/pydantic", "`pydantic-core`"),
            ("tursodatabase/turso", "`pyturso`"), ("GrafeoDB/grafeo", "`grafeo`"), ("velr-ai/velr", "`velr`"),
            ("relatedb/relate", "`relate-db`"), ("oxigraph/oxigraph", "`pyoxigraph`"),
            ("FalkorDB/falkordblite", "`falkordblite`"), ("colliery-io/graphqlite", "`graphqlite`"),
            ("surrealdb/surrealdb.py", "`surrealdb` (the client package)"), ("cberner/redb", "redb (crate)"), ("cozodb/cozo", "`pycozo`"),
            ("PyO3/pyo3", "PyO3 (crate)"), ("PyO3/maturin", "`maturin`"),
            ("PyO3/pyo3-async-runtimes", "pyo3-async-runtimes (crate)"), ("Jij-Inc/pyo3-stub-gen", "pyo3-stub-gen (crate)"),
            ("kylebarron/arro3", "`arro3-core`, pyo3-arrow"), ("ArcadeData/arcadedb-python", "`arcadedb`")]


# GitHub reads the CPython licence as NOASSERTION and CPython has no PyPI entry.
LICENCE = {"python/cpython": "PSF-2.0",
           # The registry's licence expressions are long; these say the same in short.
           "FalkorDB/falkordblite": "BSD-3-Clause; the server RSALv2, SSPLv1, or AGPLv3",
           "velr-ai/velr": "MIT; the runtime under its own binary licence"}


def load(name):
    p = RES / name
    return json.loads(p.read_text()) if p.exists() else None


def us(m):
    if m is None:
        return "none"
    v = m["per_call_us"]
    return "%.2f" % v if v < 10 else "%.1f" % v if v < 100 else "%d" % round(v)


def ms(m, per=None):
    if m is None:
        return "none"
    text = "%.1f" % m["ms"] if m["ms"] < 100 else "%d" % round(m["ms"])
    if per:
        text += " (%d)" % round(m[per])
    return text


def measured():
    lines = ["| binding | version | engine | query returning its parameter, µs | key lookup, µs | rows as tuples or lists, ms (ns per value) | as dicts, ms | as node values, ms (ns per node) | as a pyarrow Table, ms |",
             "|---|---|---|---:|---:|---:|---:|---:|---:|"]
    for arm, label in ARMS:
        d = load(arm + ".json")
        if d is None:
            continue
        m = d["measures"]
        lines.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            label, d["version"], d["engine"], us(m.get("trivial")), us(m.get("lookup")),
            ms(m.get("fetchall"), "ns_per_value"), ms(m.get("dicts")), ms(m.get("nodes"), "ns_per_row"),
            ms(m.get("arrow"))))
    return "\n".join(lines)


def probe():
    lines = ["| probe variant | cp314 wheel | abi3 wheel |", "|---|---:|---:|"]
    full, abi3 = load("probe.json"), load("probe-abi3.json")
    if not full:
        return ""
    rows = [("key lookup, statement cache, lock held, µs", "lookup", us),
            ("key lookup, statement cache, lock released while SQLite runs, µs", "lookup_detach", us),
            ("key lookup, no statement cache, µs", "lookup_nocache", us),
            ("200,000 rows as tuples built while SQLite steps, ms", "fetchall", ms),
            ("the same, rows collected first with the lock released, ms", "fetchall_detach", ms),
            ("200,000 rows as dicts, ms", "dicts", ms),
            ("200,000 rows as node objects, ms", "nodes", ms),
            ("200,000 rows as a pyarrow Table through `__arrow_c_stream__`, ms", "arrow", ms)]
    for text, key, f in rows:
        lines.append("| %s | %s | %s |" % (text, f(full["measures"].get(key)),
                                             f(abi3["measures"].get(key)) if abi3 else "not run"))
    return "\n".join(lines)


def machine():
    m = load("machine.json")
    arms = [load(a + ".json") for a, _ in ARMS]
    arms = [a for a in arms if a]
    if not m or not arms:
        return ""
    return ("Run %s on %s, cores %s, Linux %s, package temperature %s C at the start; Python %s; "
            "%d rows; medians of %d repetitions (bulk measures: %d) after one warm-up.") % (
        m["date"], m["cpu"], m["cores"], m["kernel"], "/".join("%d" % t for t in m["package_temp_c"]),
        arms[0]["python"], arms[0]["rows"], arms[0]["reps"], max(3, arms[0]["reps"] - 2))


def repeats():
    """The SQLite-based arms, run three times: the spread between runs of one session."""
    runs = [RES] + sorted(r for r in RES.glob("repeat-*") if r.is_dir())
    if len(runs) < 2:
        return ""
    lines = ["| binding | measure | run 1 / run 2 / run 3 |", "|---|---|---|"]
    keys = (("trivial", "query returning its parameter, µs", us), ("lookup", "key lookup, µs", us),
            ("lookup_detach", "key lookup, lock released, µs", us), ("lookup_nocache", "key lookup, no statement cache, µs", us),
            ("fetchall", "rows as tuples, ms", ms), ("fetchall_detach", "rows as tuples, collected with the lock released, ms", ms),
            ("dicts", "rows as dicts, ms", ms), ("nodes", "rows as node values, ms", ms), ("arrow", "rows as a pyarrow Table, ms", ms))
    for arm, label in ARMS:
        if arm not in ("sqlite3", "apsw", "probe", "probe-abi3"):
            continue
        ds = [json.loads((r / (arm + ".json")).read_text()) for r in runs if (r / (arm + ".json")).exists()]
        for key, text, f in keys:
            vals = [d["measures"].get(key) for d in ds]
            if ds and any(v is not None for v in vals):
                lines.append("| %s | %s | %s |" % (label, text, " / ".join(f(v) for v in vals)))
    return "\n".join(lines)


def yes(v):
    return "yes" if v else "no"


def packaging():
    s = load("sources.json")
    if not s:
        return ""
    lines = ["| package | version, date | wheels | abi3 | free-threaded | musllinux | macOS arm64, x86_64 | Windows | Linux x86-64 wheel, MB |",
             "|---|---|---:|---|---|---|---|---|---:|"]
    for repo, label in PACKAGES:
        p = (s["projects"].get(repo) or {}).get("pypi")
        if not p:
            continue
        if p["pure"]:
            lines.append("| %s | %s, %s | %d | pure Python | pure Python | pure Python | pure Python | pure Python | %s |" % (
                label, p["version"], p["released"], p["wheels"], p["linux_x86_64_mb"]))
            continue
        lines.append("| %s | %s, %s | %d | %s | %s | %s | %s, %s | %s | %s |" % (
            label, p["version"], p["released"], p["wheels"], yes(p["abi3"]), yes(p["free_threaded"]),
            yes(p["musllinux"]), yes(p["macos_arm64"]), yes(p["macos_x86_64"]), yes(p["windows"]),
            p["linux_x86_64_mb"] if p["linux_x86_64_mb"] is not None else "none"))
    return "\n".join(lines)


def flags():
    s = load("sources.json")
    if not s:
        return ""
    lines = ["Fetched %s, flags as of %s." % (s["fetched"], s["as_of"]), "",
             "| project | repository | last release | licence | downloads a month | flags | grade |",
             "|---|---|---|---|---:|---|---|"]
    for repo, label in PACKAGES:
        f = s["projects"].get(repo)
        if not f:
            continue
        g, p, c = f.get("github") or {}, f.get("pypi") or {}, f.get("crate") or {}
        rel = max([d for d in (g.get("last_release"), p.get("released"), c.get("updated")) if d], default="none")
        dl = p.get("downloads_month")
        dl_text = ("stdlib" if repo == "python/cpython" else "{:,}".format(dl) if dl is not None else
                   "{:,} (crate, 90 days)".format(c["recent_downloads"]) if c.get("recent_downloads") is not None else "?")
        lines.append("| %s | [%s](https://github.com/%s) | %s | %s | %s | %s | %s |" % (
            label, repo, repo, rel, LICENCE.get(repo) or (g.get("licence") if g.get("licence") not in (None, "NOASSERTION")
                                                         else p.get("licence") or g.get("licence") or "?"), dl_text,
            ", ".join("`%s`" % x for x in f["flags"]) or "none", f["grade"]))
    return "\n".join(lines)


def main():
    text = NOTE.read_text()
    new = text
    for name, f in (("machine", machine), ("measured", measured), ("probe", probe), ("repeats", repeats), ("packaging", packaging),
                    ("flags", flags)):
        pat = re.compile(r"(<!-- table:%s -->\n).*?(<!-- /table:%s -->)" % (name, name), re.S)
        if not pat.search(new):
            sys.exit("marker table:%s missing in %s" % (name, NOTE))
        body = f()
        new = pat.sub(lambda m: m.group(1) + body + ("\n" if body else "") + m.group(2), new)
    if "--check" in sys.argv:
        if new != text:
            sys.exit("%s differs from results/; run report.py" % NOTE.name)
        print("tables match results/")
        return
    NOTE.write_text(new)


if __name__ == "__main__":
    main()
