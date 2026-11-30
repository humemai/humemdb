"""Baseline: hand-written SQL on SQLite over the application's own tables.

The memory statements are design A of the graph storage experiment, with `confidence` left untyped.
Verbatim: the statement runs on the tables as they are. Adapted: after the schema change a person
writes first. The host code turns 0/1 into booleans and JSON text into lists where it knows the column.
"""

import json
import sys

import apsw

import tables
from harness import run_arm

sys.path.insert(0, "/exp/graph-storage")
from common import DB, CypherError  # noqa: E402
from run import AUntyped  # noqa: E402
from statements import STATEMENTS  # noqa: E402

ORDER = [s["key"] for s in STATEMENTS]
TIMES = {s["key"]: s["times"] for s in STATEMENTS}


class Memory:
    """The earlier statements run on design A, the user's schema changes included."""

    def __init__(self, case):
        self.db = DB()
        self.design = AUntyped(self.db)
        self.cache = None

    def load(self, graph, case):
        self.design.setup()
        self.design.seed()
        for key in ORDER[: ORDER.index(case["id"])]:
            self.design.prepare(key)
            for _ in range(TIMES[key]):
                try:
                    self.db.transaction(getattr(self.design, key))
                except CypherError:
                    pass
        if case.get("adapted_run"):
            self.design.prepare(case["id"])

    def dump(self):
        nodes, edges, dangling = self.design.graph()
        return {"nodes": [{"id": repr(k), "labels": sorted(v[0]), "props": v[1]} for k, v in nodes.items()],
                "rels": [{"type": t, "src": repr(s), "dst": repr(d), "props": p} for t, s, d, p in edges]
                + [{"type": t, "src": repr(s), "dst": repr(d), "props": {}} for t, s, d in dangling]}

    def run(self, case, index, statement):
        key = case["id"]
        if TIMES[key] > 1 or index == 0:
            self.cache = self.db.transaction(getattr(self.design, key))
        return [list(r) for r in self.cache[index if TIMES[key] == 1 else 0]] if self.cache else []

    def close(self):
        self.db.con.close()


class Small:
    def __init__(self, case):
        self.db = tables.connect(":memory:")
        self.start = case["start"]

    def load(self, graph, case):
        tables.create(self.db, self.start, graph)

    def dump(self):
        return tables.dump(self.db, self.start)

    def run(self, case, index, statement):
        params = {k: json.dumps(v) if isinstance(v, list) else v for k, v in case["params"].items()}
        rows = []
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for item in case["sql"][index]:
                if isinstance(item, list):  # a guard that Cypher requires
                    if list(self.db.execute(item[1])):
                        raise CypherError("node still has relationships")
                    continue
                if "$" in item:
                    rows = list(self.db.execute(item, {k: v for k, v in params.items()}))
                else:
                    rows = list(self.db.execute(item))
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise
        return [[bool(v) if i in case["bools"] and v is not None else
                 json.loads(v) if i in case["json_cols"] and v is not None else v
                 for i, v in enumerate(row)] for row in rows]

    def close(self):
        self.db.close()


def factory(case):
    if case["group"] == "memory":
        return Memory(case)
    return Small(case)


def variants(case):
    if case["group"] == "memory":
        probe = Memory(case)
        probe.design.setup()
        from design_a import PREPARE

        if case["id"] in PREPARE:
            return {"note": f"after a person's schema change: {len(PREPARE[case['id']][0])} statements, "
                            f"{PREPARE[case['id']][2]} mapping entries"}
    return None


if __name__ == "__main__":
    import harness

    original = harness.run_case

    def run_case(factory_, case, graph, statements):
        if case["group"] != "memory" and not case.get("sql"):
            return {"id": case["id"], "no_sql": True}
        if case["group"] == "memory" and TIMES[case["id"]] == 1 and case["id"] not in ("s09", "s10"):
            statements = statements[:1]
        return original(factory_, case, graph, statements)

    harness.run_case = run_case
    run_arm("sql", factory, {"sqlite": apsw.sqlitelibversion(), "apsw": apsw.apswversion()}, variants)
