"""Shapes of the writing statements in the agent Cypher corpus, and how many each step of the
write design would cover. A census by regular expression over the statements and over the tags
of `agent-cypher/results/classified.jsonl`: nothing is compiled or run, so the counts are upper
bounds.

Run from the root of the checkout:

    uv run --no-project python -I docs/research/experiments/cypher-writes/shapes.py
"""

import csv
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CORPUS = HERE.parent / "agent-cypher"
sys.path.append(str(CORPUS))
import classify  # the corpus's own tagger

STRINGS = r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\""
WRITES = {"MERGE", "CREATE", "SET", "REMOVE", "DELETE"}


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def strip(query):
    return re.sub(STRINGS, "''", re.sub(r"//[^\n]*", " ", query))


def several_writing_parts(query):
    """Whether a read or a WITH comes after a write clause."""
    q = re.sub(r"\b(STARTS|ENDS)\s+WITH\b", " ", strip(query), flags=re.I)
    q = re.sub(r"\bON\s+(CREATE|MATCH)\s+SET\b", " SET ", q, flags=re.I)
    words = r"\b(MATCH|MERGE|CREATE|SET|REMOVE|DELETE|UNWIND|WITH|RETURN|FOREACH|CALL)\b"
    seen = False
    for word in (w.upper() for w in re.findall(words, q, re.I)):
        if word in WRITES:
            seen = True
        elif seen and word in {"MATCH", "WITH", "UNWIND", "CALL"}:
            return True
    return False


def merges_between_bound_nodes(query):
    """Whether every relationship MERGE names both of its ends by a variable alone."""
    pattern = r"(?<!ON )\bMERGE\s*\(([^()]*)\)\s*<?-\s*\[[^\]]*\]\s*->?\s*\(([^()]*)\)"
    return all(
        re.fullmatch(r"\s*\w+\s*", end) is not None
        for m in re.finditer(pattern, strip(query), re.I)
        for end in m.groups()
    )


def main():
    text = {r["id"]: r["statement"] for r in lines(CORPUS / "corpus" / "statements.jsonl") if "statement" in r}
    tagged = lines(CORPUS / "results" / "classified.jsonl")
    with open(CORPUS.parent.parent / "cypher-support-matrix.csv") as fh:
        matrix = {r["id"]: r["status"] for r in csv.DictReader(fh)}
    writing = [r for r in tagged if any(f.startswith("write.") for f in r["features"])]
    kinds = ("framework", "agent-written")
    of = {k: [r for r in writing if r["kind"] == k] for k in kinds}

    print("writing statements\tframework\tagent-written")
    print("all\t%d\t%d" % tuple(len(of[k]) for k in kinds))
    forms = {
        "MERGE": r"\bMERGE\b",
        "CREATE": r"(?<!ON )\bCREATE\b",
        "SET": r"\bSET\b",
        "REMOVE": r"\bREMOVE\b",
        "DELETE": r"\bDELETE\b",
        "DETACH DELETE": r"\bDETACH\s+DELETE\b",
        "ON CREATE SET": r"\bON\s+CREATE\s+SET\b",
        "ON MATCH SET": r"\bON\s+MATCH\s+SET\b",
        "UNWIND": r"\bUNWIND\b",
        "RETURN": r"\bRETURN\b",
        "SET x = map": r"\bSET\s+\w+\s*=\s*[\$\w\{]",
        "SET x += map": r"\+=",
        "SET x:Label": r"\bSET\s+\w+\s*:",
        "datetime(), date(), or timestamp()": r"\b(datetime|timestamp|date)\s*\(",
        "CALL a procedure": r"\bCALL\s+[a-z]",
        "CALL { } subquery": r"\bCALL\s*(\([^)]*\)\s*)?\{",
    }
    for name, rx in forms.items():
        counts = [sum(bool(re.search(rx, strip(text[r["id"]]), re.I)) for r in of[k]) for k in kinds]
        print("%s\t%d\t%d" % (name, *counts))
    parts = [sum(several_writing_parts(text[r["id"]]) for r in of[k]) for k in kinds]
    print("a read or WITH after a write\t%d\t%d" % tuple(parts))
    relationship = sum(
        bool(re.search(r"(?<!ON )\bMERGE\s*\([^()]*\)\s*<?-", strip(text[r["id"]]), re.I))
        for r in of["framework"]
    )
    print("MERGE of a relationship (framework)\t%d" % relationship)

    def blockers(r, have):
        q = text[r["id"]]
        found = {
            f
            for f in r["features"]
            if f.startswith("write.") or classify.verdict_of(f, matrix) != "v0"
        }
        found -= have | {"ext.element_id"}  # elementId() was built after the classification
        if "write.merge.rel" in r["features"] and not merges_between_bound_nodes(q):
            found.add("merge of a longer or unbound pattern")
        return found

    steps = [
        ("A: CREATE, SET property, REMOVE, DELETE, DETACH DELETE",
         {"write.create.node", "write.create.rel", "write.set.property",
          "write.remove.property", "write.delete", "write.detach_delete"}),
        ("B: A and MERGE of one node", {"write.merge.node"}),
        ("C: B and MERGE of one relationship between bound nodes", {"write.merge.rel"}),
        ("D: C and SET x = map", {"write.set.replace"}),
        ("E: D and datetime() and other temporal functions", {"read.temporal", "ext.timestamp"}),
    ]
    print()
    print("step\tframework\twith several writing parts too\tagent-written")
    have = set()
    for name, features in steps:
        have |= features
        one = {k: 0 for k in kinds}
        many = {k: 0 for k in kinds}
        for k in kinds:
            for r in of[k]:
                if not blockers(r, have):
                    many[k] += 1
                    if not several_writing_parts(text[r["id"]]):
                        one[k] += 1
        print("%s\t%d\t%d\t%d" % (name, one["framework"], many["framework"], one["agent-written"]))


if __name__ == "__main__":
    main()
