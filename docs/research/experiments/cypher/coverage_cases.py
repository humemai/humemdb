r"""Statements for the parser coverage run: the openCypher TCK and the Neo4j Cypher manual.

Run: uv run --no-project python -I coverage_cases.py <openCypher checkout> <docs-cypher checkout> out.jsonl

Each line: id, source (`tck` or `manual`), expect (`accept` or `reject`), group, q.
- TCK: every query under test, setup query and control query of every scenario (Scenario Outlines
  expanded by tck_census.py). A scenario whose error step names a compile time error expects
  `reject` for its query under test; everything else expects `accept`.
- Manual: every listing marked `[source, cypher...]` of the `ROOT` Antora module (the cheat sheet
  holds syntax templates, not statements), one per listing, with the AsciiDoc escape `\|` read as `|`.
  `role=test-fail` listings expect `reject`; listings with a placeholder (`<name>`, `...`, an
  `include::` or an AsciiDoc callout) are left out and counted in the `skipped` line on stderr.
Duplicate texts of one source and expectation are kept once.
"""

import json
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tck_census as tc  # noqa: E402

SKIP = re.compile(r"<[a-zA-Z_ ]+>|\.\.\.|^include::|<\d+>\s*$", re.M)
LISTING = re.compile(r"^\[source, *cypher([^\]]*)\]\n----\n(.*?)\n----$", re.M | re.S)


def head(path: Path) -> str:
    return subprocess.run(["git", "-C", str(path), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()


def tck_cases(tck: Path):
    root = tck / "tck" / "features"
    for f in sorted(root.rglob("*.feature")):
        rel = f.relative_to(root)
        group = "/".join(rel.parts[:2]) if len(rel.parts) > 2 else rel.parts[0] + "/" + rel.stem
        for n, sc in enumerate(s for raw in tc.parse_feature(f) for s in tc.expand(raw)):
            compile_err = sc["error"] is not None and "compile time" in sc["error"]
            for part, qs in (("query", sc["query"]), ("setup", sc["setup"]), ("control", sc["control"])):
                for k, q in enumerate(qs):
                    expect = "reject" if compile_err and part == "query" else "accept"
                    yield {"id": f"{rel.with_suffix('')}#{n}.{part}{k}", "source": "tck", "expect": expect, "group": group, "q": q}


def manual_cases(docs: Path):
    skipped = 0
    for f in sorted((docs / "modules" / "ROOT").rglob("*.adoc")):
        text = f.read_text(encoding="utf-8")
        for n, m in enumerate(LISTING.finditer(text)):
            q = m.group(2).strip().replace("\\|", "|")
            if not q or SKIP.search(q):
                skipped += 1
                continue
            expect = "reject" if "test-fail" in m.group(1) else "accept"
            yield {"id": f"{f.relative_to(docs)}#{n}", "source": "manual", "expect": expect, "group": f.stem, "q": q}
    print(f"manual listings skipped (placeholder): {skipped}", file=sys.stderr)


def main():
    tck, docs, out = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
    seen, rows = set(), []
    for c in list(tck_cases(tck)) + list(manual_cases(docs)):
        key = (c["source"], c["expect"], c["q"])
        if key not in seen:
            seen.add(key)
            rows.append(c)
    with open(out, "w") as fh:
        for c in rows:
            fh.write(json.dumps(dict(c, kind=c["source"], v0=False, mutation="none", expected=None), ensure_ascii=False) + "\n")
    print(f"tck {head(tck)}  manual {head(docs)}  cases {len(rows)}", file=sys.stderr)


if __name__ == "__main__":
    main()
