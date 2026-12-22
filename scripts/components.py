"""Write docs/components.md from Cargo.lock and `cargo metadata` (issue #97).

    uv run --no-project python scripts/components.py           # write the page
    uv run --no-project python scripts/components.py --check   # fail when the page drifts

The page lists every component the crates bundle, its exact version, its licence, and where the
pin lives, then every package in Cargo.lock. Nothing on it is typed by hand: versions and
licences come from cargo, the SQLite version from the amalgamation that libsqlite3-sys ships,
its compile options from that crate's build script, and the update rule from the comment above
each requirement in the crate's Cargo.toml. CI runs --check, so a dependency change without
the regenerated page fails.
"""

import difflib
import json
import os
import re
import subprocess
import sys
import tomllib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGE = os.path.join(ROOT, "docs", "components.md")
VEC1 = os.path.join(ROOT, "crates", "humemdb-conformance", "tools", "vec1.sh")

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
| `canary.yml` | daily | Takes a scratch copy of main, lifts every exact `=` pin, runs `cargo update` on the newest stable Rust, builds, runs the workspace tests (the conformance cases and the openCypher TCK subset among them), builds the wheel, and runs the Python tests with the newest build and test dependencies. Nothing is committed. A red run opens or updates the issue "Daily canary failed: the latest versions", which lists what moved and the failing step, so a breaking release is known before Dependabot proposes it. A green run closes the issue. |
| `conformance-neo4j.yml`, `crash.yml`, `install-from-index.yml` | every six hours, every six hours, daily | Compare the conformance cases with a pinned Neo4j, kill the process during writes and check what survives, and install the published wheel on six targets from the package index. |

What to do when one goes red:

1. A Dependabot pull request: read the changelog of the release, then read the failing check. A red conformance or TCK check is a real difference in behaviour: run `cargo test -p humemdb-conformance` locally, decide whether the new behaviour is right, and fix the code or the expectation in the same pull request. Merge when every check is green. If the release cannot be taken yet, close the pull request with the reason in a comment, so that Dependabot does not propose it again.
2. A canary issue: it is the early warning for the next Dependabot pull request. Open an issue for the fix and fix it on main with the pins unchanged where possible, so that the later bump is a plain version change.
3. A security issue: take the fixed version through a Dependabot or hand-made pull request. When no fixed version exists, add the advisory to `ignore` in `deny.toml` with the reason and what would end the exception, and look at the list again at each release.

Pins that move together:

- `rusqlite`, `libsqlite3-sys`, the SQLite release they bundle, `tools/vec1.sh`, and `crates/humemdb/vec1` (the pull request that moves one moves all, or the components check fails).
- `arrow-array` and `arrow-schema` (and `chrono`, which the binding reads Arrow dates with).
- `pyo3` and the `maturin` pin in `crates/humemdb-python/pyproject.toml`. After a version bump of the binding, run `uv lock` in that directory.
- The pins of `docs-site/requirements.txt` (MkDocs Material and mike), as one group.
"""

# Components the plans name that are not in the tree yet: (what, first needed, issues).
PLANNED = {
    "duckdb": ("DuckDB, through the `duckdb` crate behind a feature", "M5, the database layer", "#22"),
    "tiervec": ("tiervec, through the vector contract", "later", "see humemai/tiervec#499, #500 and #479"),
    "pyo3": ("the Python glue: the binding crate (`pyo3`) and its build tool", "M2 bindings", "#51"),
}


def cargo_metadata():
    out = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout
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
        + ". The other packages, each pinned by its version and checksum in Cargo.lock:",
        "",
        "| package | version | licence | checksum | used by |",
        "|---|---|---|---|---|",
    ]
    for p in sorted((p for i, p in pkgs.items() if i not in member_ids), key=lambda p: (p["name"], p["version"])):
        lines.append(
            f"| `{p['name']}` | {p['version']} | {p.get('license') or ''} | `{checksum.get((p['name'], p['version']), '')[:12]}` | {', '.join(sorted(used.get(p['id'], [])))} |"
        )
    text = "\n".join(lines) + "\n"

    if check:
        old = open(PAGE, encoding="utf-8").read() if os.path.exists(PAGE) else ""
        if old != text:
            sys.stdout.writelines(
                difflib.unified_diff(old.splitlines(True), text.splitlines(True), "docs/components.md", "generated")
            )
            sys.exit("docs/components.md is out of date: run uv run --no-project python scripts/components.py")
        print("docs/components.md matches Cargo.lock and cargo metadata")
    else:
        open(PAGE, "w", encoding="utf-8").write(text)


if __name__ == "__main__":
    main()
