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

# Components the plans name that are not in the tree yet: (what, first needed, issues).
PLANNED = {
    "duckdb": ("DuckDB, through the `duckdb` crate behind a feature", "M5, the database layer", "#22"),
    "tiervec": ("tiervec, through the vector contract", "later", "#24"),
    "pyo3": ("the Python glue: the binding crate (`pyo3`) and its build tool", "M2 bindings", "#51"),
}


def cargo_metadata():
    out = subprocess.run(["cargo", "metadata", "--format-version", "1", "--locked"],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout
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
    chain = build[start:build.index(";", start)]
    flags = re.findall(r'\.flag\("-D(SQLITE_[A-Z0-9_]+(?:=[^"]*)?)"\)', chain)
    return version, flags


def vec1_sqlite():
    """The SQLite release that tools/vec1.sh builds vec1 from, dotted (3540100 -> 3.54.1)."""
    n = int(re.search(r"^version=(\d{7})\b", open(VEC1, encoding="utf-8").read(), re.M).group(1))
    return f"{n // 1000000}.{n // 10000 % 100}.{n // 100 % 100}"


VEC1_PIN = os.path.join(ROOT, "crates", "humemdb", "vec1", "PIN")


def vec1_pin():
    """The fields of crates/humemdb/vec1/PIN, and the SQLite release it names, dotted."""
    pin = dict(line.split("=", 1) for line in open(VEC1_PIN, encoding="utf-8").read().splitlines()
               if line and not line.startswith("#"))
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
            labels.setdefault(pid, set()).add(
                ", ".join(x for x in (kind if kind != "normal" else "", target) if x))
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
            reqs.setdefault(d["name"], []).append((
                m["name"], rel(m["manifest_path"]), d["req"], d["kind"] or "normal",
                d["features"], d["uses_default_features"], comment_above(m["manifest_path"], d["name"])))

    loose = []  # component requirements that are not exact

    def pin_text(name):
        out = []
        for member, manifest, req, kind, features, default, rule in reqs.get(name, []):
            if not req.startswith("="):
                loose.append(f"{name} {req} in {manifest}")
            how = "exact requirement" if req.startswith("=") else "requirement allows newer compatible releases; Cargo.lock holds the version"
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
        rows.append(["SQLite", version, "public domain",
                     f"the amalgamation inside `libsqlite3-sys` {sq['version']}, compiled by its `bundled` feature (requested by `rusqlite`), so it moves only with that crate's exact pin; compile options below"])
        built = vec1_sqlite()
        if built != version:
            sys.exit(f"{rel(VEC1)} builds vec1 from SQLite {built}, but libsqlite3-sys {sq['version']} bundles SQLite {version}: "
                     "set version, year, and both hashes in that script to the bundled release in the same change")
        bundled = vec1_pin()[1]
        if bundled != version:
            sys.exit(f"{rel(VEC1_PIN)} names SQLite {bundled}, but libsqlite3-sys {sq['version']} bundles SQLite {version}: "
                     "move crates/humemdb/vec1/vec1.c and its PIN to the bundled release in the same change")
    pin, release = vec1_pin()
    rows.append(["`vec1`", f"bundled, from SQLite {release}", "public domain",
                 f"`crates/humemdb/vec1/vec1.c` is `ext/vec1/vec1.c` of the SQLite {release} source release (archive SHA-256 `{pin['src_sha256'][:12]}`, file SHA-256 `{pin['vec1_sha256'][:12]}`, both in `{rel(VEC1_PIN)}`). "
                 "`crates/humemdb/build.rs` checks the file's SHA-256 and that the bundled SQLite is the same release, compiles it into the same build, and HumemDB registers it on every connection, so search never loads an extension (#24); `vec1/update.sh` fetches it again. "
                 f"The tests of `humemdb-conformance` load the extension that `{rel(VEC1)}` builds from the SQLite {vec1_sqlite()} source release; this page fails to generate when either release differs from the bundled SQLite"])
    rows.append(["`cksumvfs`", f"bundled, from SQLite {release}", "public domain",
                 f"`crates/humemdb/cksumvfs/cksumvfs.c` is `ext/misc/cksumvfs.c` of the SQLite {release} source release (the same archive, file SHA-256 `{pin['cksumvfs_sha256'][:12]}`, in `{rel(VEC1_PIN)}`). "
                 "`crates/humemdb/build.rs` checks the file's SHA-256, compiles it into the same build with `SQLITE_CKSUMVFS_STATIC`, and HumemDB registers it as the default VFS before it opens a file: a file that HumemDB creates keeps an 8-byte checksum at the end of each page and every page read from it is verified (#343); `vec1/update.sh` fetches it again"])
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
    rows.append(["Rust toolchain", channel, "",
                 f"`rust-toolchain.toml` names this exact release, and CI installs it from that file; `rust-version` {floor} in the workspace `Cargo.toml` is the floor for a build with another compiler"])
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
        "## Components",
        "",
        "| component | version | licence | pin and update rule |",
        "|---|---|---|---|",
    ]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    if flags:
        lines += ["", "## SQLite compile options", "",
                  f"Set by the build script of `libsqlite3-sys` {sq['version']} for every bundled build (more can be added through the `LIBSQLITE3_FLAGS` environment variable at build time; none is set here):", ""]
        lines += [f"- `{f}`" for f in flags]
    lines += ["", "## Every package in Cargo.lock", "",
              "Workspace members: " + ", ".join(f"`{m['name']}` {m['version']}" for m in members) + ". The other packages, each pinned by its version and checksum in Cargo.lock:", "",
              "| package | version | licence | checksum | used by |", "|---|---|---|---|---|"]
    for p in sorted((p for i, p in pkgs.items() if i not in member_ids), key=lambda p: (p["name"], p["version"])):
        lines.append(f"| `{p['name']}` | {p['version']} | {p.get('license') or ''} | `{checksum.get((p['name'], p['version']), '')[:12]}` | {', '.join(sorted(used.get(p['id'], [])))} |")
    text = "\n".join(lines) + "\n"

    if check:
        old = open(PAGE, encoding="utf-8").read() if os.path.exists(PAGE) else ""
        if old != text:
            sys.stdout.writelines(difflib.unified_diff(old.splitlines(True), text.splitlines(True), "docs/components.md", "generated"))
            sys.exit("docs/components.md is out of date: run uv run --no-project python scripts/components.py")
        print("docs/components.md matches Cargo.lock and cargo metadata")
    else:
        open(PAGE, "w", encoding="utf-8").write(text)


if __name__ == "__main__":
    main()
