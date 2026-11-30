"""Build the corpus: framework statements from the extracted strings, plus the hand-written files.

Run: uv run --no-project python -I build.py <fetched sources> <work>/extracted.jsonl

Writes corpus/statements.jsonl (one statement per line) and sources.json (pin, licence and whether
the licence lets us keep the text). Steps for a framework string:

1. Drop strings on a branch for another database (Kuzu, FalkorDB, Neptune, Memgraph, Relate), and strings
   that use only another database's functions.
2. Fill each f-string field from concretize.json, else from the source's module-level string
   constants. A string with a field left over stays a `template` and is not run.
3. A string with no RETURN, write clause, CALL, or schema command, or one that starts inside a
   statement (WITH x, RETURN, SET, a CALL subquery), is a `fragment` of a larger statement: kept
   for the record, not run. A source's `wrap` puts back the prefix its fragments are sent with.
4. Identical statements from one source are kept once, with the other places in `also_at`.

The hand-written file is corpus/agent-written.cypher.
"""

import ast
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIELD = re.compile("«(.*?)»", re.S)
OTHER_COND = re.compile(
    r"(?<!not \()[\w\.]*provider[\w\.]*\s*(==|in)\s*[^)]*\b(KUZU|FALKORDB|NEPTUNE|MEMGRAPH|RELATE)|!=\s*GraphProvider\.NEO4J", re.I
)
OTHER_TEXT = re.compile(r"vecf32|db\.idx\.|QUERY_FTS_INDEX|QUERY_VECTOR_INDEX|array_cosine_similarity|RELATES_TO_|CREATE_FTS_INDEX|\$__")
# A string that starts inside a statement: it uses a variable bound by the string it is appended to.
STARTS_INSIDE = re.compile(r"^\s*(WITH\s+(?!\$)[A-Za-z_]|RETURN\b|SET\b|YIELD\b|DETACH\s+DELETE\b|DELETE\b|FOREACH\b|ON\s+(CREATE|MATCH)\b|CALL\s*\((?!\s*\))|CALL\s*\{)", re.I)
COMPLETE = re.compile(r"\b(RETURN|CREATE|MERGE|SET|DELETE|REMOVE|DROP|SHOW|FOREACH)\b|^\s*CALL\b", re.I)

# Licence of each source, checked in the LICENSE file at the pinned commit (2026-11-30).
# MIT and Apache-2.0 both allow copying with the copyright and licence notice kept (see NOTICE).
LICENCE = {
    "getzep/graphiti": ("Apache-2.0", "LICENSE"),
    "topoteretes/cognee": ("Apache-2.0", "LICENSE"),
    "langchain-ai/langchain-neo4j": ("MIT", "LICENSE"),
    "langchain-ai/langchain": ("MIT", "LICENSE"),
    "run-llama/llama_index": ("MIT", "LICENSE"),
    "mem0ai/mem0": ("Apache-2.0", "LICENSE"),
    "microsoft/graphrag": ("MIT", "LICENSE"),
    "neo4j-contrib/mcp-neo4j": ("MIT", "LICENSE.txt"),
    "neo4j/neo4j-graphrag-python": ("Apache-2.0 (parts PSF-2.0, marked in the code)", "LICENSE.txt"),
    "neo4j-labs/agent-memory": ("Apache-2.0", "LICENSE"),
}
KEEP_TEXT = {"MIT", "Apache-2.0"}


def short(repo):
    return repo.split("/")[1].replace("_", "-")


def constants(src_dir):
    """Module-level NAME = <string expression> in every Python file of one source."""
    sys.path.insert(0, str(HERE))
    from extract import render

    out = {}
    for f in src_dir.rglob("*.py"):
        try:
            tree = ast.parse(f.read_text())
        except SyntaxError:
            continue
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                text = render(node.value)
                if text is not None:
                    out[node.targets[0].id] = text
    return out


def fill(text, subs, consts):
    for _ in range(4):
        def one(m):
            key = m.group(1)
            if key in subs:
                return subs[key]
            if key in consts:
                return consts[key]
            return m.group(0)

        new = FIELD.sub(one, text)
        if new == text:
            break
        text = new
    return text


def norm(text):
    return re.sub(r"\s+", " ", text).strip()


def read_handwritten(path, kind):
    """Blocks of `// key: value` header lines followed by one statement ending in a line `;`."""
    out, head, body = [], {}, []
    for line in path.read_text().splitlines():
        if line.strip() == ";":
            if body and "id" in head:
                out.append({**head, "kind": kind, "statement": "\n".join(body).strip()})
            head, body = {}, []
        elif line.startswith("// ") and not body and re.match(r"// (id|task|fixture|params|based_on): ", line):
            k, v = line[3:].split(":", 1)
            head[k.strip()] = v.strip()
        elif line.startswith("//") and not body:
            continue
        elif line.strip() or body:
            body.append(line)
    return out


def main():
    src, extracted = Path(sys.argv[1]), Path(sys.argv[2])
    cfg = json.loads((HERE / "concretize.json").read_text())
    pins = {}
    for row in (src / "pins.tsv").read_text().splitlines():
        repo, tag, sha = row.split("\t")
        pins[repo] = (tag, sha)
    consts = {repo: constants(src / repo.replace("/", "__")) for repo in pins}
    rows, seen, dropped, ids = [], {}, {}, set()
    for line in extracted.read_text().splitlines():
        r = json.loads(line)
        repo = r["repo"]
        if any(OTHER_COND.search(c) for c in r["conds"]) or OTHER_TEXT.search(r["text"]):
            dropped[repo] = dropped.get(repo, 0) + 1
            continue
        c = cfg[repo]
        text = fill(r["text"], c.get("subs", {}), consts[repo])
        if c.get("format_template"):
            text = text.replace("{{", "{").replace("}}", "}")
        if c.get("percent_s"):
            text = text.replace("%s", c["percent_s"])
        for value in c.get("empty_braces", []):
            text = text.replace("{}", value, 1)
        wrap = c.get("wrap")
        if wrap and re.search(rf"\b{wrap['var']}\.", text) and not re.search(rf"\bAS\s+{wrap['var']}\b", text, re.I):
            text = wrap["prefix"] + text
        body = re.sub(r"//[^\n]*", "", text)
        if FIELD.search(text):
            status = "template"
        elif not COMPLETE.search(body) or STARTS_INSIDE.match(body):
            status = "fragment"
        else:
            status = "statement"
        where = f'{r["file"]}:{r["line"]}'
        key = (repo, norm(text))
        if key in seen:
            seen[key]["also_at"].append(where)
            continue
        fn = r["function"].split(".")[-1] or "module"
        cell = r["file"].split("#cell")[1] + "-" if "#cell" in r["file"] else ""
        rid = f"{short(repo)}.{fn}.{cell}{r['line']}"
        while rid in ids:
            rid += "b"
        ids.add(rid)
        row = {
            "id": rid,
            "kind": "prompt-example" if r["file"] in c.get("prompt_files", []) else c["kind"],
            "repo": repo,
            "tag": r["tag"],
            "commit": r["commit"],
            "file": r["file"],
            "line": r["line"],
            "function": r["function"],
            "status": status,
            "fixture": short(repo),
            "statement": text.strip(),
            "also_at": [],
        }
        seen[key] = row
        rows.append(row)
    for name, kind in (("agent-written.cypher", "agent-written"),):
        for h in read_handwritten(HERE / "corpus" / name, kind):
            h.setdefault("repo", "humemai/humemdb")
            h["params"] = json.loads(h.get("params") or "{}")
            h["status"] = "statement"
            h["also_at"] = []
            rows.append(h)
    sources = []
    for repo, (tag, sha) in pins.items():
        spdx, lic_file = LICENCE[repo]
        lic_text = (src / repo.replace("/", "__") / lic_file).read_text()
        copyright_line = next((ln.strip() for ln in lic_text.splitlines() if ln.strip().lower().startswith("copyright (c)")), "")
        keep = spdx.split(" ")[0] in KEEP_TEXT
        sources.append({"repo": repo, "tag": tag, "commit": sha, "licence": spdx, "licence_file": lic_file,
                        "copyright": copyright_line, "keep_text": keep})
        if not keep:
            for row in rows:
                if row["repo"] == repo:
                    row["statement"] = None
    (HERE / "corpus").mkdir(exist_ok=True)
    with open(HERE / "corpus" / "statements.jsonl", "w") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")
    (HERE / "sources.json").write_text(json.dumps(sources, indent=2) + "\n")
    counts = {}
    for row in rows:
        k = (row["repo"], row["status"])
        counts[k] = counts.get(k, 0) + 1
    for (repo, st), n in sorted(counts.items()):
        print(f"{repo}\t{st}\t{n}")
    print("dropped as another database's:", dropped)
    left = {}
    for row in rows:
        if row["status"] == "template":
            for m in FIELD.findall(row["statement"]):
                left[(row["repo"], m)] = left.get((row["repo"], m), 0) + 1
    for (repo, m), n in sorted(left.items()):
        print("unfilled", repo, repr(m[:70]), n)


if __name__ == "__main__":
    main()
