"""Write docs/components.md from Cargo.lock and `cargo metadata` (issue #97).

    uv run --no-project python scripts/components.py           # write the page
    uv run --no-project python scripts/components.py --check   # fail when the page drifts

The page lists every component the crates bundle, its exact version, its licence, and where the
pin lives, then every package in Cargo.lock. Nothing on it is typed by hand: versions and
licences come from cargo, the SQLite version from the amalgamation that libsqlite3-sys ships,
its compile options from that crate's build script, and the update rule from the comment above
each requirement in the crate's Cargo.toml. CI runs --check, so a dependency change without
the regenerated page fails.

The page also lists what the `analytics` feature adds (#839): its crates, DuckDB, and the libraries
inside DuckDB, whose licence texts are in LICENCES. components.toml there names them; this script
checks it against the sources in libduckdb-sys (the same DuckDB release, a text for every directory
of third_party/ and for every file of src/ and extension/ with a copyright notice of its own, and the
same source file behind each text taken from one; libduckdb-sys has no licence files to compare) and
writes the README.md beside the texts, which goes into the wheel.

It also writes CRATE_TEXTS, the licence texts and copyright notices of the Rust crates compiled into the
wheel (#855): the normal dependencies, without procedural macros, of humemdb-python with the wheel's
features on every target of wheels.yml. The file names no versions, so a new release of a crate changes
it only when its texts do. For a crate that ships no licence file, the text is taken from the crate's own
repository at the tag of that version and committed in TAKEN_TEXTS/<name>-<version>/. A crate without
either fails, and so does a folder there whose version Cargo.lock no longer holds. Which licences are
accepted is in deny.toml.

The Rust standard library is not in Cargo.lock. STD_TEXTS holds its notices (#860), taken from share/doc/rust of the
toolchain that rust-toolchain.toml pins: the list in COPYRIGHT-library.html and the licence files in licenses/ that the
list of the library's own files names. It names the release, so --check fails when the pin moves until it is written again.
Every crate the toolchain's std is linked from needs a text. For one that COPYRIGHT-library.html leaves out, it is taken
from the published crate and committed in STD_TAKEN/<name>-<version>/.
"""

import difflib
import hashlib
import html.parser
import json
import os
import re
import subprocess
import sys
import tarfile
import tomllib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGE = os.path.join(ROOT, "docs", "components.md")
VEC1 = os.path.join(ROOT, "crates", "humemdb-conformance", "tools", "vec1.sh")
LICENCES = os.path.join(ROOT, "crates", "humemdb-python", "third-party-licenses", "duckdb")
ANALYTICS = "humemdb/analytics"
CRATE_TEXTS = os.path.join(ROOT, "crates", "humemdb-python", "third-party-licenses", "rust-crates.txt")
STD_TEXTS = os.path.join(ROOT, "crates", "humemdb-python", "third-party-licenses", "rust-std.txt")
STD_TAKEN = os.path.join(ROOT, "crates", "humemdb-python", "third-party-licenses", "std")
# the rlibs of the toolchain that are the standard library's own source, not a crate from crates.io
STD_OWN = re.compile(
    r"alloc|compiler_builtins|core|panic_abort|panic_unwind|proc_macro|profiler_builtins|rustc_std_workspace_\w+|std|std_detect|sysroot|test|unwind"
)
# LGPL crates that only Rust's own tests use (libm-test); COPYRIGHT-library.html lists them since 1.101. If std were linked
# from one, std_texts would stop: the crate would have no text.
STD_TESTS = re.compile(r"(gmp-mpfr-sys|rug)-\d.*")
TAKEN_TEXTS = os.path.join(ROOT, "crates", "humemdb-python", "third-party-licenses", "crates")
PYPROJECT = os.path.join(ROOT, "crates", "humemdb-python", "pyproject.toml")
WHEELS = os.path.join(ROOT, ".github", "workflows", "wheels.yml")
LICENCE_FILE = re.compile(r"(?i)(licen[cs]e|copying|copyright|notice|unlicense)")
# a comment in a source file that carries its own terms or another holder than the crate's licence files
SOURCE_NOTICE = re.compile(
    r"(?i)copyright (?:\(c\)|(?:19|20)\d\d)|permission is hereby granted|redistributions in binary|freely granted"
)
NOTICE = re.compile(
    rb"(?i:copyright\s*(?:\(c\)|(?:19|20)\d\d)|\(c\)\s*(?:19|20)\d\d|SPDX-License-Identifier|licensed to the apache|public domain)"
    rb"|\xc2\xa9|[Cc]opyright (?:by )?[A-Z]"
)

# The update rule (#129). The script enforces its checkable parts: every component requirement is
# exact, the toolchain is an exact release, and vec1 is built from the bundled SQLite release.
UPDATE_RULE = (
    "Update rule: every component is pinned to an exact version so that a build can be reproduced, "
    "and Dependabot proposes each new release of a crate, a GitHub Action, or the Rust toolchain as a pull request. "
    "A bump merges only when CI passes the conformance cases, the openCypher TCK subset, and the golden SQL, "
    "and `rusqlite`, `libsqlite3-sys`, `tools/vec1.sh`, and `crates/humemdb/vec1` move in the same pull request, so the bundled SQLite and vec1 stay on one SQLite release."
)

# How the pins are kept current: the jobs that watch for a new release, a security advisory, or a
# breaking release, and what a person or an agent does when one of them goes red.
KEEPING_CURRENT = """## How versions are kept current

Every pin is exact, so nothing moves by itself. Four things watch for change, and each one ends in a pull request or an issue that a person or an agent acts on.

| what | when | what it does |
|---|---|---|
| Dependabot (`.github/dependabot.yml`) | weekly | Opens one pull request per new release of a crate, a GitHub Action, the Rust toolchain, a build or test dependency of the Python binding, or a pin of the documentation build. `rusqlite` and `libsqlite3-sys` come in one pull request. The ordinary CI checks run on it. |
| `security.yml` | daily, and on every pull request that touches `Cargo.lock` or the Python and documentation pins | Runs `cargo audit` and `cargo deny check advisories licenses bans` (rules in `deny.toml`), and `uv audit` and `pip-audit` for the Python build and documentation dependencies. A finding opens the issue "Daily check failed: advisories", or comments on the open one. No model is involved. A green run closes the issue. |
| `canary.yml` | daily | Takes a scratch copy of main, lifts every exact `=` pin, runs `cargo update` on the newest stable Rust, builds, runs the workspace tests (the conformance cases and the openCypher TCK subset among them), builds the wheel, and runs the Python tests with the newest build and test dependencies. Nothing is committed. A red run opens or updates the issue "slow CI: canary failed", which lists what moved and the failing step, so a breaking release is known before Dependabot proposes it. A green run closes the issue. |
| `conformance-neo4j.yml`, `crash.yml`, `install-from-index.yml` | every six hours, every six hours, daily | Compare the conformance cases with a pinned Neo4j, kill the process during writes and check what survives, and install the published wheel on six targets from the package index. |

What to do when one goes red:

1. A Dependabot pull request: read the changelog of the release, then read the failing check. A red conformance or TCK check is a real difference in behaviour: run `cargo test -p humemdb-conformance` locally, decide whether the new behaviour is right, and fix the code or the expectation in the same pull request. Merge when every check is green. If the release cannot be taken yet, close the pull request with the reason in a comment, so that Dependabot does not propose it again.
2. A canary issue: it is the early warning for the next Dependabot pull request. Open an issue for the fix and fix it on main with the pins unchanged where possible, so that the later bump is a plain version change.
3. A security issue: take the fixed version through a Dependabot or hand-made pull request. When no fixed version exists, add the advisory to `ignore` in `deny.toml` with the reason and what would end the exception, and look at the list again at each release.

Pins that move together:

- `rusqlite`, `libsqlite3-sys`, the SQLite release they bundle, `tools/vec1.sh`, and `crates/humemdb/vec1` (the pull request that moves one moves all, or the components check fails).
- The standard library's notices: a toolchain bump takes them again with `scripts/components.py`, which writes `crates/humemdb-python/third-party-licenses/rust-std.txt`; the components check fails until then.
- A crate and its licence texts: when a bump adds or drops a crate or changes a licence text, run `scripts/components.py` again, which writes `crates/humemdb-python/third-party-licenses/rust-crates.txt`; the components check fails until then.
- A crate that ships no licence file and its folder in `crates/humemdb-python/third-party-licenses/crates/`: the folder is named after the crate and its version, and holds the text from the crate's repository at that version's tag. A new version means taking the text again, or the components check fails.
- `duckdb` and the licence texts of `crates/humemdb-python/third-party-licenses/duckdb/`: a new DuckDB means taking the texts again at its tag, or the components check fails.
- `arrow-array` and `arrow-schema` (and `chrono`, which the binding reads Arrow dates with).
- `pyo3` and the `maturin` pin in `crates/humemdb-python/pyproject.toml`. After a version bump of the binding, run `uv lock` in that directory.
- The pins of `docs-site/requirements.txt` (MkDocs Material and mike), as one group.
"""

# Components the plans name that are not in the tree yet: (what, first needed, issues).
PLANNED = {
    "tiervec": ("tiervec, through the vector contract", "later", "see humemai/tiervec#499, #500 and #479"),
    "pyo3": ("the Python glue: the binding crate (`pyo3`) and its build tool", "M2 bindings", "#51"),
}


def cargo_metadata(*features):
    command = ["cargo", "metadata", "--format-version", "1", "--locked"]
    if features:
        command += ["--features", ",".join(features)]
    out = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def rel(path):
    return os.path.relpath(path, ROOT).replace(os.sep, "/")


def comment_above(manifest, name):
    """The comment lines right above `name = ...` in a Cargo.toml, joined."""
    lines = open(manifest, encoding="utf-8").read().splitlines()
    for i, line in enumerate(lines):
        if re.match(rf"\s*{re.escape(name)}\s*=", line):
            j, out = i - 1, []
            while j >= 0 and lines[j].strip().startswith("#"):
                out.insert(0, lines[j].strip().lstrip("#").strip())
                j -= 1
            return " ".join(out)
    return ""


def sqlite_amalgamation(pkg):
    """The SQLite version in libsqlite3-sys and the options its build script always sets."""
    base = os.path.dirname(pkg["manifest_path"])
    header = open(os.path.join(base, "sqlite3", "sqlite3.h"), encoding="utf-8", errors="replace").read()
    version = re.search(r'#define SQLITE_VERSION\s+"([^"]+)"', header).group(1)
    build = open(os.path.join(base, "build.rs"), encoding="utf-8").read()
    # the flag chain that starts at SQLITE_CORE is the one every bundled build gets
    start = build.index('.flag("-DSQLITE_CORE")')
    chain = build[start : build.index(";", start)]
    flags = re.findall(r'\.flag\("-D(SQLITE_[A-Z0-9_]+(?:=[^"]*)?)"\)', chain)
    return version, flags


def vec1_sqlite():
    """The SQLite release that tools/vec1.sh builds vec1 from, dotted (3540100 -> 3.54.1)."""
    n = int(re.search(r"^version=(\d{7})\b", open(VEC1, encoding="utf-8").read(), re.M).group(1))
    return f"{n // 1000000}.{n // 10000 % 100}.{n // 100 % 100}"


VEC1_PIN = os.path.join(ROOT, "crates", "humemdb", "vec1", "PIN")


def vec1_pin():
    """The fields of crates/humemdb/vec1/PIN, and the SQLite release it names, dotted."""
    pin = dict(
        line.split("=", 1)
        for line in open(VEC1_PIN, encoding="utf-8").read().splitlines()
        if line and not line.startswith("#")
    )
    n = int(pin["version"])
    return pin, f"{n // 1000000}.{n // 10000 % 100}.{n // 100 % 100}"


def duckdb_sources(tarball):
    """The DuckDB release in libduckdb-sys, its third_party directories, the version files, and the files with a notice."""
    index = tomllib.load(open(os.path.join(LICENCES, "components.toml"), "rb"))
    wanted = {c["version_file"] for c in index["component"] if "version_file" in c}
    wanted |= {path for c in index["component"] for path in c["from"]}
    release, third, files, noticed = "", set(), {}, []
    names, hashes = set(), {}
    with tarfile.open(tarball) as tar:
        for member in tar:
            name = member.name.removeprefix("./").removeprefix("duckdb/")
            if not member.isfile():
                continue
            parts = name.split("/")
            if parts[0] == "third_party":
                third.add(parts[1])
            names.add(name)
            if name not in wanted and parts[0] not in ("src", "extension"):
                continue
            data = tar.extractfile(member).read()
            if name in wanted:
                files[name] = data.decode("utf-8", errors="replace")
                hashes[name] = hashlib.sha256(data).hexdigest()
            if parts[0] in ("src", "extension") and NOTICE.search(data):
                noticed.append(name)
            if name == "src/function/table/version/pragma_version.cpp":
                release = re.search(rb'#define DUCKDB_VERSION "([^"]+)"', data).group(1).decode()
    return index, release, third, files, noticed, names, hashes


def duckdb_components(tarball):
    """The rows (name, version, licence, text, sources) of components.toml; every gap between it and DuckDB stops."""
    index, release, third, files, noticed, names, hashes = duckdb_sources(tarball)
    tag, entries = index["tag"], index["component"]
    wrong = []
    if release != tag:
        wrong.append(f"libduckdb-sys holds DuckDB {release}, the licence texts are of {tag}")
    listed = {c["dir"] for c in entries if "dir" in c}
    wrong += [f"third_party/{d} has no licence text" for d in sorted(third - listed)]
    wrong += [f"third_party/{d} is listed and DuckDB does not have it" for d in sorted(listed - third)]
    covered = [prefix for c in entries for prefix in c.get("covers", [])]
    wrong += [f"{n} has a notice and no licence text" for n in noticed if not n.startswith(tuple(covered))]
    wrong += [
        f"{p} is under `covers` and DuckDB does not have it" for p in covered if not any(n.startswith(p) for n in names)
    ]
    # a text taken from a source file is compared through that file's hash; libduckdb-sys holds no LICENSE or
    # NOTICES file, so a text from one of those is only as new as the tag
    for c in entries:
        for path in c["from"]:
            if os.path.basename(path) in ("LICENSE", "NOTICES"):
                continue
            if path not in names:
                wrong.append(f"{c['text']} is from {path}, which DuckDB does not have")
            elif hashes[path] != c.get("sha256", {}).get(path):
                wrong.append(
                    f"{path} is not the file {c['text']} was taken from: check the text, then record {hashes[path]}"
                )
    texts = {c["text"] for c in entries}
    present = {f for f in os.listdir(LICENCES) if f.endswith(".txt")}
    wrong += [f"{t} is missing" for t in sorted(texts - present)]
    wrong += [f"{t} is in no entry of components.toml" for t in sorted(present - texts)]
    wrong += [f"{t} is empty" for t in sorted(texts & present) if not os.path.getsize(os.path.join(LICENCES, t))]
    rows = []
    for c in entries:
        version = tag.lstrip("v") if c["name"] == "DuckDB" else "as in DuckDB " + tag
        if "version_file" in c:
            found = re.search(c["version_pattern"], files.get(c["version_file"], ""), re.S)
            if found:
                version = ".".join(str(int(g)) for g in found.groups())
            else:
                wrong.append(f"no version of {c['name']} in {c['version_file']}")
        rows.append((c["name"], version, c["licence"], c["text"], c["from"]))
    if wrong:
        sys.exit(f"{rel(LICENCES)}: " + "; ".join(wrong))
    return tag, rows


def source_links(tag, sources):
    return ", ".join(f"[{s}](https://github.com/duckdb/duckdb/blob/{tag}/{s})" for s in sources)


def licence_readme(tag, rows):
    lines = [
        "# DuckDB and the libraries inside it",
        "",
        "<!-- Generated by scripts/components.py from components.toml. Do not edit by hand. -->",
        "",
        f"These licences apply to DuckDB inside HumemDB: DuckDB {tag} and the code of others that its sources carry. The Python package has it, and a Rust build has it only with the `analytics` feature. The texts are taken from DuckDB's repository at that tag.",
        "",
        "| component | version | licence | text | from |",
        "|---|---|---|---|---|",
    ]
    lines += [f"| {n} | {v} | {lic} | `{t}` | {source_links(tag, s)} |" for n, v, lic, t, s in rows]
    return "\n".join(lines) + "\n"


def analytics_section(meta, checksum, default_names):
    """The page's section on the feature, and the README of the licence texts."""
    extra = [p for p in meta["packages"] if (p["name"], p["version"]) not in default_names]
    sys_crate = next(p for p in extra if p["name"] == "libduckdb-sys")
    tag, rows = duckdb_components(os.path.join(os.path.dirname(sys_crate["manifest_path"]), "duckdb.tar.gz"))
    folder = "https://github.com/humemai/humemdb/blob/main/" + rel(LICENCES)
    lines = [
        "",
        "## What the `analytics` feature adds: DuckDB",
        "",
        f"The Python package is built with this feature, and a Rust build has it only when you turn it on. DuckDB is compiled from the sources inside `libduckdb-sys`, which are those of DuckDB {tag}. Each library that those sources carry, with its licence text. The check knows each of them from the sources and compares the source files that a text was taken from; `libduckdb-sys` holds no `LICENSE` or `NOTICES` file, so the texts taken from those are not compared and are taken again from DuckDB's repository with a new release:",
        "",
        "| component | version | licence | text |",
        "|---|---|---|---|",
    ]
    lines += [f"| {n} | {v} | {lic} | [{t}]({folder}/{t}) |" for n, v, lic, t, _ in rows]
    lines += [
        "",
        "DuckDB brings a C++ runtime into the package. The Windows wheel links Microsoft's statically (`crt-static`). The musllinux wheel links GCC's libstdc++ and libgcc statically: they are under GPL-3.0 with the GCC Runtime Library Exception 3.1, which lets compiled output that includes them be distributed under the package's own terms. The manylinux and macOS wheels use the system's C++ runtime.",
        "",
        "The crates it adds, each pinned by its version and checksum in Cargo.lock:",
        "",
        "| package | version | licence | checksum |",
        "|---|---|---|---|",
    ]
    for p in sorted(extra, key=lambda p: (p["name"], p["version"])):
        sum_ = checksum.get((p["name"], p["version"]), "")[:12]
        lines.append(f"| `{p['name']}` | {p['version']} | {p.get('license') or ''} | `{sum_}` |")
    return tag.lstrip("v"), lines, licence_readme(tag, rows)


def linked_crates(features):
    """(name, version) of every crate compiled into the wheel, workspace members included."""
    targets = sorted(set(re.findall(r'"target": "([a-z0-9_-]+)"', open(WHEELS, encoding="utf-8").read())))
    if not targets:
        sys.exit(f"no target found in {rel(WHEELS)}")
    found = set()
    for target in targets:
        command = ["cargo", "tree", "--locked", "-p", "humemdb-python", "-e", "normal,no-proc-macro"]
        command += ["--target", target, "--prefix", "none", "-f", "{p}"]
        if features:
            command += ["--features", ",".join(features)]
        out = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=True).stdout
        found |= {(line.split()[0], line.split()[1].removeprefix("v")) for line in out.splitlines() if line}
    return found


def clean(text):
    return "\n".join(line.rstrip() for line in text.splitlines()).strip("\n")


def source_notices(folder):
    """The comment blocks in a crate's sources that SOURCE_NOTICE matches, from the holder's line on."""
    out = []
    for base, dirs, names in os.walk(os.path.join(folder, "src")):
        dirs.sort()
        for name in sorted(n for n in names if n.endswith(".rs")):
            block = []
            for line in [*open(os.path.join(base, name), encoding="utf-8").read().splitlines(), ""]:
                mark = re.match(r"\s*(//[/!]?|/\*|\*/?)", line)
                if mark:
                    block.append(line[mark.end() :].removeprefix(" ").replace("*/", ""))
                    continue
                if SOURCE_NOTICE.search("\n".join(block)):
                    # what stands above the holder's line says which file this is, not whose or on what terms
                    start = next((i for i, b in enumerate(block) if re.search(r"(?i)copyright|permission", b)), 0)
                    # nor, after the line of = that closes the terms of the msun files, what is said below it
                    end = next((i for i in range(start, len(block)) if block[i].startswith("====")), len(block))
                    out.append(clean("\n".join(block[start:end])))
                block = []
    return out


def taken_texts():
    """The folder of TAKEN_TEXTS of each (name, version); one for a version that Cargo.lock does not hold stops.

    This reads Cargo.lock and not the wheel's crates, so that it also fails for a crate of a feature that is off.
    """
    with open(os.path.join(ROOT, "Cargo.lock"), "rb") as lock:
        locked = {f"{p['name']}-{p['version']}": (p["name"], p["version"]) for p in tomllib.load(lock)["package"]}
    folders = []
    if os.path.isdir(TAKEN_TEXTS):
        folders = sorted(f for f in os.listdir(TAKEN_TEXTS) if os.path.isdir(os.path.join(TAKEN_TEXTS, f)))
    stale = [f for f in folders if f not in locked]
    if stale:
        sys.exit(
            f"{rel(TAKEN_TEXTS)}: Cargo.lock holds no {', '.join(stale)}; take the text again from the crate's repository "
            "at the tag of the new version, or delete the folder when the crate is gone or ships its own"
        )
    empty = [f for f in folders if not licence_files(os.path.join(TAKEN_TEXTS, f))]
    if empty:
        sys.exit(f"{rel(TAKEN_TEXTS)}: no licence file in {', '.join(empty)}")
    return {locked[f]: os.path.join(TAKEN_TEXTS, f) for f in folders}


def licence_files(folder):
    return sorted(f for f in os.listdir(folder) if LICENCE_FILE.match(f) and os.path.isfile(os.path.join(folder, f)))


class LibraryNotices(html.parser.HTMLParser):
    """COPYRIGHT-library.html from its list of in-tree files on: those files, then each crate and its texts."""

    def __init__(self):
        super().__init__()
        self.tree, self.crates, self.texts = [], {}, {}
        self.started, self.depth, self.crate, self.name, self.buffer = False, 0, None, "", None

    def handle_starttag(self, tag, attrs):
        if tag == "h2":
            self.started = self.started or dict(attrs).get("id") == "in-tree-files"
        elif tag == "div":
            self.depth += 1
        if tag in ("h3", "p", "summary", "pre"):
            self.buffer = []

    def handle_data(self, data):
        if self.buffer is not None:
            self.buffer.append(data)

    def handle_endtag(self, tag):
        if tag == "div":
            self.depth -= 1
        if tag not in ("h3", "p", "summary", "pre") or self.buffer is None:
            return
        raw, self.buffer = "".join(self.buffer), None
        line = " ".join(raw.split())
        if not self.started:
            return
        if tag == "h3":
            self.crate = line.removeprefix("\N{PACKAGE}").strip()
            self.crates[self.crate] = []
        elif tag == "summary":
            self.name = line
        elif tag == "pre":
            text = clean(raw)
            source = f"{self.crate} ({self.name})" if self.crate else self.name
            self.texts.setdefault(" ".join(text.split()), (text, set()))[1].add(source)
        elif self.crate:
            if line.startswith(("License:", "Authors:", "Copyright:")):
                self.crates[self.crate].append(line)
        elif line.startswith(("File/Directory:", "License:", "Copyright:")):
            self.tree.append("  " * max(self.depth - 1, 0) + line)


def std_linked(libdir):
    """{crate: versions} of the crates the toolchain's std is linked from. The versions are those the rlibs name in a
    path; a crate that no path names has none."""
    names, blobs = [], []
    for f in sorted(os.listdir(libdir)):
        if f.startswith("lib") and f.endswith(".rlib"):
            names.append(f[3:].rsplit("-", 1)[0])
            with open(os.path.join(libdir, f), "rb") as rlib:
                blobs.append(rlib.read())
    found = {}
    for name in (n for n in names if not STD_OWN.fullmatch(n)):
        pattern = (
            rb"(?<![A-Za-z0-9_-])" + name.replace("_", "[-_]").encode() + rb"-(\d+\.\d+\.\d+)[/\x00]"
        )  # a hash can follow otherwise
        found[name] = {v.decode() for blob in blobs for v in re.findall(pattern, blob)}
    return found


def std_texts():
    """The content of STD_TEXTS, from the installed toolchain."""

    def output(*command):
        return subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()

    with open(os.path.join(ROOT, "rust-toolchain.toml"), "rb") as f:
        pinned = tomllib.load(f)["toolchain"]["channel"]
    found = output("rustc", "--version").split()[1]
    if found != pinned:
        sys.exit(
            f"rustc is {found}, rust-toolchain.toml pins {pinned}: the standard library's notices are of the pinned one"
        )
    doc = os.path.join(output("rustc", "--print", "sysroot"), "share", "doc", "rust")
    notices = LibraryNotices()
    with open(os.path.join(doc, "COPYRIGHT-library.html"), encoding="utf-8") as f:
        notices.feed(f.read())
    if not (notices.tree and notices.crates and notices.texts):
        sys.exit("COPYRIGHT-library.html no longer has the form that scripts/components.py reads")
    notices.crates = {crate: about for crate, about in notices.crates.items() if not STD_TESTS.fullmatch(crate)}
    texts = {}
    for key, (text, sources) in notices.texts.items():
        if kept := {x for x in sources if not STD_TESTS.fullmatch(x)}:
            texts[key] = (text, kept)
    notices.texts = texts
    ids = set()
    for line in (x.strip() for x in notices.tree):
        if line.startswith("License:"):
            ids |= set(re.findall(r"[A-Za-z0-9.-]+", line.removeprefix("License:"))) - {"AND", "OR", "WITH"}
    lines = [
        "The Rust standard library, compiled into HumemDB",
        "",
        "Generated by scripts/components.py from the Rust toolchain. Do not edit by hand.",
        "",
        f"The copyright notices and licence texts that Rust {pinned} ships for its standard library: its own files,",
        "then the crates it is built with, on any platform. The licence texts are at the end. A crate that no",
        "published package is linked from may have none.",
        "Left out: rug and gmp-mpfr-sys, which only Rust's own tests use. Nothing of them is in HumemDB.",
        "",
        "Files of the standard library:",
        "",
        *notices.tree,
        "",
        "Crates the standard library is built with, as Rust lists them:",
    ]
    for crate, about in notices.crates.items():
        lines += ["", crate, *(f"  {x}" for x in about)]
    folders = sorted(os.listdir(STD_TAKEN))
    for folder in folders:
        for f in licence_files(os.path.join(STD_TAKEN, folder)):
            with open(os.path.join(STD_TAKEN, folder, f), encoding="utf-8-sig") as text_file:
                text = clean(text_file.read())
            notices.texts.setdefault(" ".join(text.split()), (text, set()))[1].add(f"{folder} ({f})")
    with_text = {}  # crate, with _ for - -> the versions whose text the file holds
    for _, sources in notices.texts.values():
        for source in sources:
            name, version = source.split(" (")[0].rsplit("-", 1) if " (" in source else (source, "")
            with_text.setdefault(name.replace("-", "_"), set()).add(version)
    linked = std_linked(output("rustc", "--print", "target-libdir"))
    if not linked:
        sys.exit("no rlib of a crate found in the toolchain's std: scripts/components.py cannot check its notices")
    missing = [
        f"{name} {version}".strip()
        for name, versions in linked.items()
        for version in sorted(versions) or [""]
        if name not in with_text or (version and version not in with_text[name])
    ]
    if missing:
        sys.exit(
            f"no licence text for a crate that std is linked from: {', '.join(missing)}; commit it from the published "
            f"crate in {rel(STD_TAKEN)}/<name>-<version>/"
        )
    stale = []
    for folder in folders:
        name, version = folder.rsplit("-", 1)
        versions = linked.get(name.replace("-", "_"))
        if versions is None or (versions and version not in versions):
            stale.append(folder)
    if stale:
        sys.exit(f"{rel(STD_TAKEN)}: the toolchain's std is not linked from {', '.join(stale)}; delete or replace them")
    texts = [(sorted(sources), text) for text, sources in notices.texts.values()]
    lines += ["", "Crates it is linked from that Rust's list leaves out:", "", *folders]
    for licence in sorted(ids):
        with open(os.path.join(doc, "licenses", f"{licence}.txt"), encoding="utf-8") as f:
            texts.append(([f"the standard library ({licence})"], clean(f.read())))
    for sources, text in sorted(texts):
        lines += ["", "=" * 100, *sources, "=" * 100, "", text]
    return "\n".join(lines) + "\n"


def crate_texts():
    """The content of CRATE_TEXTS."""
    taken = taken_texts()
    features = tomllib.load(open(PYPROJECT, "rb"))["tool"]["maturin"].get("features", [])
    meta = cargo_metadata(*features)
    pkgs = {(p["name"], p["version"]): p for p in meta["packages"] if p["id"] not in meta["workspace_members"]}
    crates = sorted(linked_crates(features) & pkgs.keys())
    texts = {}  # text without its line breaks and spacing -> (text, the crates and files that hold it)
    bare = []

    def add(text, source):
        texts.setdefault(" ".join(text.split()), (text, set()))[1].add(source)

    for name, version in crates:
        folder = os.path.dirname(pkgs[name, version]["manifest_path"])
        texts_in = folder if licence_files(folder) else taken.get((name, version))
        if not texts_in:
            bare.append(f"{name} {version}")
        for f in licence_files(texts_in) if texts_in else []:
            add(clean(open(os.path.join(texts_in, f), encoding="utf-8-sig").read()), f"{name} ({f})")
        for notice in source_notices(folder):
            add(notice, f"{name} (notice in its sources)")
    if bare:
        sys.exit(
            f"no licence file in: {', '.join(bare)}; the wheel needs its text: commit it from the crate's repository, at the tag of this version, in {rel(TAKEN_TEXTS)}/<name>-<version>/"
        )
    licences = {}
    for name, version in crates:
        licences.setdefault(name, set()).add(pkgs[name, version].get("license") or "")
    std = "Those of the Rust standard library are in rust-std.txt beside this file"
    if ANALYTICS in features:
        coverage = [
            f"(sboms/). {std}. The licences of DuckDB",
            "and of the libraries inside it are in the folder duckdb beside this file.",
        ]
    else:
        coverage = [
            f"(sboms/). {std}. The crates that a build",
            "with DuckDB (the `analytics` feature) adds are not covered.",
        ]
    lines = [
        "Third-party Rust crates compiled into HumemDB",
        "",
        "Generated by scripts/components.py from Cargo.lock. Do not edit by hand.",
        "",
        "The licence texts and copyright notices of every crate of Cargo.lock that is compiled into the published",
        "package, on any platform it is published for. The exact versions are in the package's list of components",
        *coverage,
        "",
        "SQLite, which libsqlite3-sys carries, and its extensions vec1 and cksumvfs are in the public domain:",
        "their authors disclaim copyright, and no licence text applies.",
        "",
        "Crates and the licences they declare:",
        "",
    ]
    lines += [f"  {name}: {' and '.join(sorted(expr))}" for name, expr in sorted(licences.items())]
    for text, sources in sorted(texts.values(), key=lambda t: (sorted(t[1]), t[0])):
        lines += ["", "=" * 100, *sorted(sources), "=" * 100, "", text]
    return "\n".join(lines) + "\n"


def main():
    check = "--check" in sys.argv[1:]
    meta = cargo_metadata()
    lock = tomllib.load(open(os.path.join(ROOT, "Cargo.lock"), "rb"))
    checksum = {(p["name"], p["version"]): p.get("checksum", "") for p in lock["package"]}
    pkgs = {p["id"]: p for p in meta["packages"]}
    member_ids = set(meta["workspace_members"])
    members = sorted((pkgs[i] for i in member_ids), key=lambda p: p["name"])
    nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
    by_name = {}
    for p in pkgs.values():
        by_name.setdefault(p["name"], []).append(p)

    # who pulls each package in, and as what: a dev or build dependency, or one for some targets
    # only, passes that on to everything below it
    def edge(d, kind):
        ks = [k for k in d["dep_kinds"] if (k["kind"] or "normal") != "dev" or kind is None]
        if not ks:
            return None
        names = {k["kind"] or "normal" for k in ks}
        own = "normal" if "normal" in names else sorted(names)[0]
        target = "" if any(k["target"] is None for k in ks) else ks[0]["target"]
        return own, target

    used = {}
    for m in members:
        seen, labels = set(), {}
        stack = []
        for d in nodes[m["id"]]["deps"]:
            own, target = edge(d, None)
            stack.append((d["pkg"], own, target))
        while stack:
            item = stack.pop()
            if item in seen:
                continue
            seen.add(item)
            pid, kind, target = item
            labels.setdefault(pid, set()).add(", ".join(x for x in (kind if kind != "normal" else "", target) if x))
            for d in nodes[pid]["deps"]:
                e = edge(d, kind)
                if e:
                    stack.append((d["pkg"], kind if kind != "normal" else e[0], target or e[1]))
        for pid, ls in labels.items():
            if pid not in member_ids:
                label = "" if "" in ls else " or ".join(sorted(ls))
                used.setdefault(pid, []).append(m["name"] + (f" ({label})" if label else ""))

    # direct requirements: package name -> [(member, req, kind, features, default, update rule)]
    reqs = {}
    for m in members:
        for d in m["dependencies"]:
            if d.get("path"):
                continue
            reqs.setdefault(d["name"], []).append(
                (
                    m["name"],
                    rel(m["manifest_path"]),
                    d["req"],
                    d["kind"] or "normal",
                    d["features"],
                    d["uses_default_features"],
                    comment_above(m["manifest_path"], d["name"]),
                )
            )

    loose = []  # component requirements that are not exact

    def pin_text(name):
        out = []
        for member, manifest, req, kind, features, default, rule in reqs.get(name, []):
            if not req.startswith("="):
                loose.append(f"{name} {req} in {manifest}")
            how = (
                "exact requirement"
                if req.startswith("=")
                else "requirement allows newer compatible releases; Cargo.lock holds the version"
            )
            extra = []
            if features:
                extra.append("features " + ", ".join(f"`{f}`" for f in features))
            if not default:
                extra.append("default features off")
            text = f"`{req}` in `{manifest}` ({kind}; {how}{'; ' + '; '.join(extra) if extra else ''})"
            text += f". Update rule: {rule.rstrip('.')}." if rule else ". No update rule written."
            out.append(text)
        return "<br>".join(out)

    def one(name):
        ps = by_name.get(name, [])
        return ps[0] if len(ps) == 1 else None

    rows = []
    # DuckDB and its crates are in the workspace's default build only with the feature
    default_names = {(p["name"], p["version"]) for p in pkgs.values()}
    duckdb_version, analytics, readme = analytics_section(cargo_metadata(ANALYTICS), checksum, default_names)
    # arrow-array: the Arrow arrays and C stream interface inside the Python wheel (#19)
    for name in ("decypher", "rusqlite", "libsqlite3-sys", "arrow-array"):
        p = one(name)
        if not p:
            continue
        lock_pin = f"Cargo.lock: version and checksum `{checksum.get((name, p['version']), '')[:12]}`."
        pin = pin_text(name) or "Pulled in by " + ", ".join(sorted(used.get(p["id"], []))) + "."
        rows.append([f"`{name}`", p["version"], p.get("license") or "", f"{lock_pin} {pin}"])
    sq = one("libsqlite3-sys")
    flags = []
    if sq:
        version, flags = sqlite_amalgamation(sq)
        rows.append(
            [
                "SQLite",
                version,
                "public domain",
                f"the amalgamation inside `libsqlite3-sys` {sq['version']}, compiled by its `bundled` feature (requested by `rusqlite`), so it moves only with that crate's exact pin; compile options below",
            ]
        )
        built = vec1_sqlite()
        if built != version:
            sys.exit(
                f"{rel(VEC1)} builds vec1 from SQLite {built}, but libsqlite3-sys {sq['version']} bundles SQLite {version}: "
                "set version, year, and both hashes in that script to the bundled release in the same change"
            )
        bundled = vec1_pin()[1]
        if bundled != version:
            sys.exit(
                f"{rel(VEC1_PIN)} names SQLite {bundled}, but libsqlite3-sys {sq['version']} bundles SQLite {version}: "
                "move crates/humemdb/vec1/vec1.c and its PIN to the bundled release in the same change"
            )
    pin, release = vec1_pin()
    rows.append(
        [
            "`vec1`",
            f"bundled, from SQLite {release}",
            "public domain",
            f"`crates/humemdb/vec1/vec1.c` is `ext/vec1/vec1.c` of the SQLite {release} source release (archive SHA-256 `{pin['src_sha256'][:12]}`, file SHA-256 `{pin['vec1_upstream_sha256'][:12]}`) with `vec1/underflow.patch` applied (#601, #606: upstream gives a vector whose float32 squared norm underflows, or two vectors whose squared norms multiply to an underflow, a wrong cosine distance; the patched file is `{pin['vec1_sha256'][:12]}`), all in `{rel(VEC1_PIN)}`). "
            "`crates/humemdb/build.rs` checks the file's SHA-256 and that the bundled SQLite is the same release, compiles it into the same build, and HumemDB registers it on every connection, so search never loads an extension (#24); `vec1/update.sh` fetches it again. "
            f"The tests of `humemdb-conformance` load the extension that `{rel(VEC1)}` builds from the SQLite {vec1_sqlite()} source release; this page fails to generate when either release differs from the bundled SQLite",
        ]
    )
    rows.append(
        [
            "`cksumvfs`",
            f"bundled, from SQLite {release}",
            "public domain",
            f"`crates/humemdb/cksumvfs/cksumvfs.c` is `ext/misc/cksumvfs.c` of the SQLite {release} source release (the same archive, file SHA-256 `{pin['cksumvfs_sha256'][:12]}`, in `{rel(VEC1_PIN)}`). "
            "`crates/humemdb/build.rs` checks the file's SHA-256, compiles a copy of it in which the checksum function is replaced by one with the same result that runs four sums side by side (`cksumvfs/humem_cksum_fast.h`, #713; a test compares the stored checksums with SQLite's definition) and in which the write also puts the checksum on the pages that reach a new file before its page 1, as those of a large `VACUUM INTO` do (`cksumvfs/humem_cksum_late.h`, #836), into the same build with `SQLITE_CKSUMVFS_STATIC`, and HumemDB registers it as the default VFS before it opens a file: a file that HumemDB creates keeps an 8-byte checksum at the end of each page and every page read from it is verified (#343); `vec1/update.sh` fetches it again",
        ]
    )
    rows.append(
        [
            "DuckDB",
            duckdb_version,
            "MIT",
            pin_text("duckdb") + " Behind the `analytics` feature, which the Python package turns on, see below.",
        ]
    )
    for name, (what, when, issue) in PLANNED.items():
        p = one(name)
        if p:
            rows.append([f"`{name}`", p["version"], p.get("license") or "", pin_text(name) or "Cargo.lock"])
        else:
            rows.append([what, "not in the tree", "", f"first needed: {when} ({issue})"])
    toolchain = tomllib.load(open(os.path.join(ROOT, "rust-toolchain.toml"), "rb"))["toolchain"]
    workspace = tomllib.load(open(os.path.join(ROOT, "Cargo.toml"), "rb"))["workspace"]
    channel, floor = toolchain["channel"], workspace["package"]["rust-version"]
    if not re.fullmatch(r"\d+\.\d+\.\d+", channel):
        loose.append(f"Rust toolchain channel {channel} in rust-toolchain.toml")
    rows.append(
        [
            "Rust toolchain",
            channel,
            "",
            f"`rust-toolchain.toml` names this exact release, and CI installs it from that file; `rust-version` {floor} in the workspace `Cargo.toml` is the floor for a build with another compiler",
        ]
    )
    if loose:
        sys.exit("not pinned exactly: " + "; ".join(loose))

    lines = [
        "# Bundled components",
        "",
        "<!-- Generated by scripts/components.py from Cargo.lock and cargo metadata. Do not edit by hand. -->",
        "",
        "Every library and binary the crates bundle, its exact version, its licence, and where the pin lives, so that a result, a bug report, or a benchmark row can name what ran ([#97](https://github.com/humemai/humemdb/issues/97)). The page is written by `uv run --no-project python scripts/components.py`, and CI fails when it differs from what Cargo.lock and `cargo metadata` say.",
        "",
        UPDATE_RULE,
        "",
        KEEPING_CURRENT,
        "## Components",
        "",
        "| component | version | licence | pin and update rule |",
        "|---|---|---|---|",
    ]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    if flags:
        lines += [
            "",
            "## SQLite compile options",
            "",
            f"Set by the build script of `libsqlite3-sys` {sq['version']} for every bundled build (more can be added through the `LIBSQLITE3_FLAGS` environment variable at build time; none is set here):",
            "",
        ]
        lines += [f"- `{f}`" for f in flags]
    lines += [
        "",
        "## Every package in Cargo.lock",
        "",
        "Workspace members: "
        + ", ".join(f"`{m['name']}` {m['version']}" for m in members)
        + ". The other packages, each pinned by its version and checksum in Cargo.lock. The licence texts and copyright notices "
        + f"of those compiled into the Python package ship in it, in [`rust-crates.txt`](https://github.com/humemai/humemdb/blob/main/{rel(CRATE_TEXTS)}):",
        "",
        "| package | version | licence | checksum | used by |",
        "|---|---|---|---|---|",
    ]
    for p in sorted((p for i, p in pkgs.items() if i not in member_ids), key=lambda p: (p["name"], p["version"])):
        lines.append(
            f"| `{p['name']}` | {p['version']} | {p.get('license') or ''} | `{checksum.get((p['name'], p['version']), '')[:12]}` | {', '.join(sorted(used.get(p['id'], [])))} |"
        )
    lines += analytics
    text = "\n".join(lines) + "\n"

    readme_path = os.path.join(LICENCES, "README.md")
    crates = crate_texts()
    std = std_texts()
    if check:
        if not os.path.exists(STD_TEXTS) or open(STD_TEXTS, encoding="utf-8").read() != std:
            sys.exit(f"{rel(STD_TEXTS)} is out of date: run uv run --no-project python scripts/components.py")
        if not os.path.exists(CRATE_TEXTS) or open(CRATE_TEXTS, encoding="utf-8").read() != crates:
            sys.exit(f"{rel(CRATE_TEXTS)} is out of date: run uv run --no-project python scripts/components.py")
        if not os.path.exists(readme_path) or open(readme_path, encoding="utf-8").read() != readme:
            sys.exit(f"{rel(readme_path)} is out of date: run uv run --no-project python scripts/components.py")
        old = open(PAGE, encoding="utf-8").read() if os.path.exists(PAGE) else ""
        if old != text:
            sys.stdout.writelines(
                difflib.unified_diff(old.splitlines(True), text.splitlines(True), "docs/components.md", "generated")
            )
            sys.exit("docs/components.md is out of date: run uv run --no-project python scripts/components.py")
        print("docs/components.md matches Cargo.lock and cargo metadata")
    else:
        open(PAGE, "w", encoding="utf-8").write(text)
        open(readme_path, "w", encoding="utf-8").write(readme)
        open(CRATE_TEXTS, "w", encoding="utf-8").write(crates)
        open(STD_TEXTS, "w", encoding="utf-8").write(std)


if __name__ == "__main__":
    main()
