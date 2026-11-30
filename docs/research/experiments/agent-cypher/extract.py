"""List the Cypher string literals in the fetched framework sources, with file, line and function.

Run: uv run --no-project python -I extract.py <fetched sources> > <work>/extracted.jsonl

<fetched sources> is the directory `fetch.sh` fills. The sources are read as data: Python files are
parsed with `ast` (never imported or run), notebooks are read as JSON. A string counts as Cypher
when it starts with a Cypher clause, after its f-string fields are shown as «field». Only the
outermost string expression is kept (an f-string, or a chain of `+`). Each hit records the
enclosing function and the `if` conditions on its path, so that branches for other databases
(Kuzu, FalkorDB, Neptune, Memgraph) can be dropped. The output is the raw material for
`build.py`, not the corpus.
"""

import ast
import json
import re
import sys
from pathlib import Path

START = re.compile(
    r"^\s*(?:(?://|/\*)[^\n]*\n\s*)*(MATCH|OPTIONAL\s+MATCH|MERGE|CREATE|UNWIND|CALL|RETURN|WITH|DETACH|DROP|SHOW|LOAD\s+CSV|FOREACH)\b"
)


def render(node):
    """Text of a string expression, with f-string fields and non-string operands as «expr»."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "\u00ab" + ast.unparse(v.value) + "\u00bb" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = render(node.left), render(node.right)
        if left is None and right is None:
            return None
        return (left if left is not None else "\u00ab" + ast.unparse(node.left) + "\u00bb") + (
            right if right is not None else "\u00ab" + ast.unparse(node.right) + "\u00bb"
        )
    return None


class Finder(ast.NodeVisitor):
    def __init__(self, label, offset):
        self.label, self.offset = label, offset
        self.funcs, self.conds, self.hits = [], [], []

    def visit_FunctionDef(self, node):
        self.funcs.append(node.name)
        self.generic_visit(node)
        self.funcs.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_If(self, node):
        test = ast.unparse(node.test)
        self.visit(node.test)
        self.conds.append(test)
        for n in node.body:
            self.visit(n)
        self.conds[-1] = f"not ({test})"
        for n in node.orelse:
            self.visit(n)
        self.conds.pop()

    def visit_Match(self, node):
        subject = ast.unparse(node.subject)
        for case in node.cases:
            pat = ast.unparse(case.pattern)
            self.conds.append("default" if pat == "_" else f"{subject} == {pat}")
            for n in case.body:
                self.visit(n)
            self.conds.pop()

    def visit_IfExp(self, node):
        test = ast.unparse(node.test)
        self.conds.append(test)
        self.visit(node.body)
        self.conds[-1] = f"not ({test})"
        self.visit(node.orelse)
        self.conds.pop()

    def string(self, node):
        text = render(node)
        if text is not None and START.match(text) and len(text.split()) >= 3:
            self.hits.append(
                {
                    "file": self.label,
                    "line": node.lineno + self.offset,
                    "function": ".".join(self.funcs),
                    "conds": list(self.conds),
                    "text": text.strip(),
                }
            )
            return True
        return False

    def visit_Constant(self, node):
        self.string(node)

    def visit_JoinedStr(self, node):
        self.string(node)  # never descend: the parts are not statements of their own

    def visit_BinOp(self, node):
        if isinstance(node.op, ast.Add) and render(node) is not None:
            if self.string(node):
                return
        self.generic_visit(node)


def from_python(src, label, offset=0):
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return []
    f = Finder(label, offset)
    f.visit(tree)
    return f.hits


def from_notebook(path, label):
    nb = json.loads(path.read_text())
    hits = []
    for i, cell in enumerate(nb.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue
        src = "".join(cell.get("source", []))
        src = "\n".join(line for line in src.splitlines() if not line.lstrip().startswith(("%", "!")))
        hits += from_python(src, f"{label}#cell{i}")
    return hits


def main():
    root = Path(sys.argv[1])
    pins = {}
    for row in (root / "pins.tsv").read_text().splitlines():
        repo, tag, sha = row.split("\t")
        pins[repo.replace("/", "__")] = (repo, tag, sha)
    for d in sorted(p for p in root.iterdir() if p.is_dir()):
        repo, tag, sha = pins[d.name]
        for f in sorted(d.rglob("*")):
            rel = f.relative_to(d).as_posix()
            if f.suffix == ".py":
                hits = from_python(f.read_text(), rel)
            elif f.suffix == ".ipynb":
                hits = from_notebook(f, rel)
            else:
                continue
            for h in hits:
                print(json.dumps({"repo": repo, "tag": tag, "commit": sha, **h}))


if __name__ == "__main__":
    main()
