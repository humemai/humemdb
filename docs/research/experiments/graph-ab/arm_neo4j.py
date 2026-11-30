"""The reference. Writes /out/inputs.json (every case with its starting graph) and /out/neo4j.json.

Runs in a client container on the same internal network as the Neo4j container.
"""

import json
import os
import sys
import time

from neo4j import GraphDatabase
from neo4j.exceptions import ServiceUnavailable

from harness import create_statement, run_case, save
from rules import graph_difference, tag

sys.path.insert(0, "/exp/graph-storage")

driver = GraphDatabase.driver(f"bolt://{os.environ['NEO4J_HOST']}:7687", auth=None)
NOTES = {}


class Neo4j:
    def __init__(self, case):
        self.session = driver.session()

    def load(self, graph, case):
        self.session.run("MATCH (n) DETACH DELETE n").consume()
        statement = create_statement(graph)
        if statement:
            self.session.run(statement).consume()

    def dump(self):
        nodes = [{"id": r["i"], "labels": r["l"], "props": r["p"]} for r in self.session.run(
            "MATCH (n) RETURN elementId(n) AS i, labels(n) AS l, properties(n) AS p")]
        rels = [{"type": r["t"], "src": r["a"], "dst": r["b"], "props": r["p"]} for r in self.session.run(
            "MATCH (a)-[r]->(b) RETURN type(r) AS t, elementId(a) AS a, elementId(b) AS b, properties(r) AS p")]
        return {"nodes": nodes, "rels": rels}

    def run(self, case, index, statement):
        result = self.session.run(statement, case["params"])
        rows = [list(r.values()) for r in result]
        summary = result.consume()
        notes = [f"{n.gql_status}: {n.status_description}" for n in summary.gql_status_objects
                 if n.is_notification]
        if notes:
            NOTES[case["id"]] = notes
        return rows

    def close(self):
        self.session.close()


def reduce(graph):
    """First label only (Person wins), and one type per label and property."""
    nodes, kinds = [], {}
    for node in graph["nodes"]:
        label = "Person" if "Person" in node["labels"] else sorted(node["labels"])[0]
        kept = {}
        for key, value in node["props"].items():
            kind = tag(value)[0]
            if kinds.setdefault((label, key), kind) == kind:
                kept[key] = value
        nodes.append({"id": node["id"], "labels": [label], "props": kept})
    return {"nodes": nodes, "rels": graph["rels"]}


def main():
    for _ in range(300):
        try:
            driver.verify_connectivity()
            break
        except (ServiceUnavailable, OSError):
            time.sleep(1)
    data = json.load(open("/out/cases.json"))
    meta = {}
    with driver.session() as s:
        meta["components"] = [dict(r) for r in s.run("CALL dbms.components()")]
    with driver.session(database="system") as s:
        meta["database"] = [dict(r) for r in s.run(
            "SHOW DATABASE neo4j YIELD name, defaultLanguage RETURN name, defaultLanguage")]
    result = {"arm": "neo4j", "meta": meta, "cases": {}, "reduced": {}, "model_check": {}, "notifications": NOTES}

    from statements import STATEMENTS  # the hand-written meaning of the memory statements
    from statements import seed
    from common import CypherError

    model = seed()
    state = data["graphs"]["memory0"]
    for case in data["cases"]:
        start = state if case["start"] == "memory" else data["graphs"][case["start"]]
        case["start_graph"] = start
        got = run_case(Neo4j, case, start, case["statements"])
        result["cases"][case["id"]] = got
        if case["group"] == "memory":
            statement = next(s for s in STATEMENTS if s["key"] == case["id"])
            for _ in range(statement["times"]):
                try:
                    statement["meaning"](model)
                except CypherError:
                    pass
            have = got["after"]
            from common import graph_difference as model_difference

            result["model_check"][case["id"]] = model_difference(
                model, {n["id"]: (n["labels"], n["props"]) for n in have["nodes"]},
                [(r["type"], r["src"], r["dst"], r["props"]) for r in have["rels"]])[:6]
            state = got["after"]
            smaller = reduce(start)
            if graph_difference(smaller, start) and not case["needs_full"]:
                case["reduced_start"] = smaller
                result["reduced"][case["id"]] = run_case(Neo4j, case, smaller, case["statements"])
    save("/out/inputs.json", data)
    save("/out/neo4j.json", result)
    errors = [k for k, v in result["cases"].items() if "load_error" in v]
    print(meta, "load errors", errors, "model differences",
          {k: v for k, v in result["model_check"].items() if v})
    for key, v in result["cases"].items():
        if any("error" in s for s in v.get("steps", [])):
            print(key, v["steps"][-1]["error"][:160])


if __name__ == "__main__":
    main()
