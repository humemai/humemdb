"""results/tables.md from the result files.

  uv run --no-project python report.py cost CRATES_IO_DIR   # results/cost.json (cargo tree, crates.io)
  uv run --no-project python report.py differences WORKDIR  # results/differences.jsonl, input-counts.json
  uv run --no-project python report.py tables               # results/tables.md
  uv run --no-project python report.py compare              # the table in README.md

CRATES_IO_DIR holds crate-<name>.json, the answers of https://crates.io/api/v1/crates/<name>, and
commits-<name>.txt, one commit author per line for the last 12 months of the crate's repository.
"""

import json
import re
import shutil
import statistics
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
RES = HERE / "results"
NAMES = {"s3p": "sqlite3-parser", "sqlp": "sqlparser", "syql": "syntaqlite-syntax"}
PARSERS = ["sqlite3-parser", "sqlparser", "syntaqlite"]


def cost(crates_dir):
    out = {}
    for short, name in NAMES.items():
        tree = subprocess.run(
            ["cargo", "tree", "-e", "normal,build", "--prefix", "none", "-f", "{p}|{l}"],
            cwd=HERE / "parser-cost" / short,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.splitlines()
        deps = {}
        for line in tree:
            pkg, lic = line.replace(" (*)", "").split("|", 1)
            crate, version = pkg.split()[:2]
            if crate != short:
                deps[crate] = [version.lstrip("v"), lic]
        d = json.loads((Path(crates_dir) / f"crate-{name}.json").read_text())
        authors = (Path(crates_dir) / f"commits-{name}.txt").read_text().splitlines()
        out[name] = {
            "commits_since_2025_12_23": len(authors),
            "commits_by_top_author": Counter(authors).most_common(1)[0][1],
            "version": deps[name][0],  # the version that was built, not the newest
            "released": next(v["created_at"][:10] for v in d["versions"] if v["num"] == deps[name][0]),
            "first_release": d["crate"]["created_at"][:10],
            "downloads_90d": d["crate"]["recent_downloads"],
            "releases_since_2025_12_23": sum(v["created_at"] >= "2025-12-23" for v in d["versions"]),
            "repository": d["crate"]["repository"],
            "licence": deps[name][1],
            "dependencies": {k: v for k, v in sorted(deps.items()) if k != name},
        }
    (RES / "cost.json").write_text(json.dumps(out, indent=1) + "\n")


def differences(work):
    """results/differences.jsonl: every kept difference of sqlite3-parser and syntaqlite, and for
    sqlparser those of the statements people or the test generator wrote and of the traps; from its
    other made texts, the shortest of each kind."""
    keep, made = [], defaultdict(list)
    with open(Path(work) / "differences.jsonl") as f:
        for line in f:
            o = json.loads(line)
            if o["parser"] != "sqlparser" or o["src"] in ("sql-extras", "routing.rs", "differential.rs", "traps"):
                keep.append(o)
            else:
                made[o["src"], o["kind"]].append(o)
    for v in made.values():
        keep += sorted(v, key=lambda o: (len(o["sql"]), o["sql"]))[:40]
    for o in keep:
        o["detail"] = o["detail"][:300]
    keep.sort(key=lambda o: (o["parser"], o["src"], o["kind"], o["sql"]))
    (RES / "differences.jsonl").write_text("".join(json.dumps(o) + "\n" for o in keep))
    shutil.copy(Path(work) / "input-counts.json", RES / "input-counts.json")


def measured():
    """{name: (seconds added, bytes added, stripped bytes added)}: each a list, one entry per run."""
    out = defaultdict(lambda: ([], [], []))
    loads, runs = [], 0
    for log in sorted(RES.glob("measure-*.log")):
        text = log.read_text()
        loads += [float(x) for x in re.findall(r"load average: ([\d.]+)", text)]
        t = {n: float(v) for n, v in re.findall(r"^TIME (\w+) ([\d.]+)", text, re.M)}
        s = {n: (int(a), int(b)) for n, a, b in re.findall(r"^SIZE (\w+) (\d+) stripped (\d+)", text, re.M)}
        if len(s) < 4:  # a run that did not finish
            continue
        runs += 1
        for short, name in NAMES.items():
            out[name][0].append(t[short] - t["base"])
            out[name][1].append(s[short][0] - s["base"][0])
            out[name][2].append(s[short][1] - s["base"][1])
    return out, loads, runs


def table(head, rows):
    return (
        "\n".join(
            ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
            + ["| " + " | ".join(map(str, r)) + " |" for r in rows]
        )
        + "\n"
    )


def compare():
    """The comparison table of README.md, between its two marks."""
    c = json.loads((RES / "cost.json").read_text())
    m, _, _ = measured()
    t = json.loads((RES / "tree-counts.json").read_text())
    depth = json.loads((RES / "depth-release.json").read_text())
    names = ["sqlite3-parser", "sqlparser", "syntaqlite-syntax"]
    real = ("sql-extras", "routing.rs", "differential.rs", "traps")

    def count(parser, kinds, sources=None):
        return sum(
            r["n"]
            for r in t["counts"]
            if r["parser"] == parser and r["kind"] in kinds and (sources is None or r["src"] in sources)
        )

    def wrong(parser, sources=None):
        return count(parser, ("program-differs-rows-same", "rows-differ", "printed-text-fails"), sources)

    def shallowest(parser, action):
        rows = [r for r in depth if r["parser"] == parser and r["action"] == action and r["stack_kib"] == 2048]
        if not rows:
            return "no such function"
        limited = [r for r in rows if r["then"] != "no-limit-found"]
        if not limited:
            return "200,000+"
        words = {"died": "dies", "refused": "refuses", "slow": "takes over 5 s"}
        out = []
        for how in ("refused", "died", "slow"):
            these = [r for r in limited if r["then"] == how]
            if these:
                r = min(these, key=lambda r: r["max"])
                out.append(f"{words[how]} after {r['max']:,} ({r['shape']})")
        return ", ".join(out)

    def med(p, i):
        return statistics.median(m[p][i])

    rows = [
        ["version, date"] + [f"{c[p]['version']}, {c[p]['released']}" for p in names],
        ["licence"] + [c[p]["licence"] for p in names],
        [
            "grammar",
            "SQLite's `parse.y`, translated to Rust",
            "hand-written, many dialects",
            "SQLite's grammar, compiled as C",
        ],
        ["crates added besides itself"] + [len(c[p]["dependencies"]) for p in names],
        ["build time added, s"] + [f"{med(p, 0):.0f}" for p in names],
        ["binary size added, stripped, MB"] + [f"{med(p, 2) / 1e6:.2f}" for p in names],
        ["downloads, 90 days"] + [f"{c[p]['downloads_90d']:,}" for p in names],
        ["first release; releases in 12 months"]
        + [f"{c[p]['first_release']}; {c[p]['releases_since_2025_12_23']}" for p in names],
        ["commits in 12 months (by the busiest author)"]
        + [f"{c[p]['commits_since_2025_12_23']:,} ({c[p]['commits_by_top_author']:,})" for p in names],
        [
            "a refusal is reported as",
            "error with line and column",
            "message with line and column",
            "message with offset and length, sometimes a partial tree",
        ],
        ["texts of people and tests with a different tree"] + [f"{wrong(p, real):,}" for p in PARSERS],
        ["all texts with a different tree"] + [f"{wrong(p):,}" for p in PARSERS],
        ["texts checked only in part (see below)"] + [f"{count(p, ('partly-checked',)):,}" for p in PARSERS],
        ["refuses what SQLite compiles"] + [f"{count(p, ('refuses-what-sqlite-accepts',)):,}" for p in PARSERS],
        ["accepts what SQLite calls a syntax error"]
        + [f"{count(p, ('accepts-what-sqlite-refuses',)):,}" for p in PARSERS],
        ["depth: parse and drop (2 MiB stack)"] + [shallowest(p, "parse") for p in PARSERS],
        ["depth: `{:?}` of the tree (2 MiB stack)"] + [shallowest(p, "debug") for p in PARSERS],
        ["depth: print the tree (2 MiB stack; `sqlite3-parser` with the harness's bracket printer)"]
        + [shallowest(p, "print") for p in PARSERS],
    ]
    readme = HERE / "README.md"
    text = readme.read_text()
    a, b = "<!-- compare -->\n", "<!-- /compare -->"
    head, rest = text.split(a)
    readme.write_text(head + a + table([""] + names, rows) + b + rest.split(b)[1])


def tables():
    out = []
    c = json.loads((RES / "cost.json").read_text())
    m, loads, runs = measured()
    key = {"sqlite3-parser": "sqlite3-parser", "sqlparser": "sqlparser", "syntaqlite": "syntaqlite-syntax"}
    cols = [key[p] for p in PARSERS]
    out.append("## Cost\n")
    out.append(
        table(
            [""] + cols,
            [
                ["version, release date"] + [f"{c[p]['version']}, {c[p]['released']}" for p in cols],
                ["first release"] + [c[p]["first_release"] for p in cols],
                ["releases in the last 12 months"] + [c[p]["releases_since_2025_12_23"] for p in cols],
                ["downloads, 90 days"] + [f"{c[p]['downloads_90d']:,}" for p in cols],
                ["licence"] + [c[p]["licence"] for p in cols],
                ["crates added besides itself"] + [len(c[p]["dependencies"]) for p in cols],
                ["build time added, s (median)"]
                + [f"{statistics.median(m[p][0]):.0f} ({min(m[p][0]):.0f} to {max(m[p][0]):.0f})" for p in cols],
                ["binary size added, MB"] + [f"{statistics.median(m[p][1]) / 1e6:.2f}" for p in cols],
                ["binary size added, stripped, MB"] + [f"{statistics.median(m[p][2]) / 1e6:.2f}" for p in cols],
            ],
        )
    )
    out.append(
        f"Runs: {runs}. Release build with fat LTO and 2 jobs, minus an empty program. Load of the 16-thread machine during the runs: {min(loads):.0f} to {max(loads):.0f}.\n"
    )
    out.append(
        "Dependencies (normal and build): "
        + "; ".join(f"**{p}**: " + ", ".join(f"{k} {v[0]}" for k, v in c[p]["dependencies"].items()) for p in cols)
        + ".\n"
    )

    t = json.loads((RES / "tree-counts.json").read_text())
    n = defaultdict(int)
    for r in t["counts"]:
        n[r["src"], r["parser"], r["kind"]] += r["n"]
    sources = [
        "sql-extras",
        "routing.rs",
        "differential.rs",
        "traps",
        "generator",
        "operator-pairs",
        "flat-expressions",
        "mutants",
    ]
    out.append("## Inputs\n")
    out.append(f"SQLite {t['sqlite']}. A statement that several tasks of sql-extras wrote is counted once.\n")
    out.append(
        table(
            ["source", "texts", "SQLite compiles", "SQLite: syntax error", "SQLite: other error"],
            [
                [
                    s,
                    f"{sum(n[s, 'sqlite', k] for k in ('ok', 'syntax', 'other')):,}",
                    f"{n[s, 'sqlite', 'ok']:,}",
                    f"{n[s, 'sqlite', 'syntax']:,}",
                    f"{n[s, 'sqlite', 'other']:,}",
                ]
                for s in sources
            ],
        )
    )
    kinds = [
        ("same", "same SQLite program"),
        ("program-differs-rows-same", "other program, same rows"),
        ("rows-differ", "other program, other rows"),
        ("printed-text-fails", "printed text does not compile"),
        ("refuses-what-sqlite-accepts", "parser refuses, SQLite compiles"),
        ("accepts-what-sqlite-refuses", "parser accepts, SQLite: syntax error"),
        ("panic", "parser panics"),
    ]
    out.append("## Trees\n")
    out.append("Counts of texts. The first five rows are about texts that SQLite compiles.\n")
    for s in sources + [None]:
        out.append(f"### {s or 'all sources'}\n")
        out.append(
            table(
                ["result"] + cols,
                [
                    [label] + [f"{sum(n[x, p, k] for x in ([s] if s else sources)):,}" for p in PARSERS]
                    for k, label in kinds
                ],
            )
        )

    for profile in ("release", "debug"):
        f = RES / f"depth-{profile}.json"
        if not f.exists():
            continue
        d = json.loads(f.read_text())
        out.append(f"## Depth, {profile} build\n")
        out.append(
            "The largest nesting count that works; the word says what happens one step further (`died` is a killed process). `200,000+`: no limit found.\n"
        )
        by = {(r["parser"], r["action"], r["stack_kib"], r["shape"]): r for r in d}
        shapes = list(dict.fromkeys(r["shape"] for r in d))
        for action in ("parse", "debug", "print"):
            for stack in (2048, 8192):
                ps = [p for p in dict.fromkeys(r["parser"] for r in d) if (p, action, stack, shapes[0]) in by]

                def show(r):
                    return "200,000+" if r["then"] == "no-limit-found" else f"{r['max']:,} {r['then']}"

                out.append(f"### {action}, {stack // 1024} MiB stack\n")
                if action == "print":
                    out.append("`sqlite3-parser` here is the harness's bracket printer, not the released crate.\n")
                out.append(
                    table(["shape"] + ps, [[sh] + [show(by[p, action, stack, sh]) for p in ps] for sh in shapes])
                )
    (RES / "tables.md").write_text("\n".join(out))


if __name__ == "__main__":
    if sys.argv[1] == "cost":
        cost(sys.argv[2])
    elif sys.argv[1] == "compare":
        compare()
    elif sys.argv[1] == "differences":
        differences(sys.argv[2])
    else:
        tables()
