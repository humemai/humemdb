"""Shared by the Python arms: Cypher literals, the load statement, and the run loop.

An adapter has load(graph, case), dump() -> graph, run(case, index, statement) -> rows, and close().
It only records. judge.py compares.
"""

import json
import time
import traceback


def literal(value):
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return "[" + ", ".join(literal(v) for v in value) + "]"


def props(p):
    return "{" + ", ".join(f"{k}: {literal(v)}" for k, v in p.items()) + "}" if p else ""


def create_statement(graph):
    """One CREATE for a whole graph."""
    if not graph["nodes"]:
        return None
    names = {n["id"]: f"v{i}" for i, n in enumerate(graph["nodes"])}
    parts = [f"({names[n['id']]}:{':'.join(n['labels'])} {props(n['props'])})" for n in graph["nodes"]]
    parts += [f"({names[r['src']]})-[:{r['type']} {props(r['props'])}]->({names[r['dst']]})" for r in graph["rels"]]
    return "CREATE " + ",\n ".join(parts)


def message(error):
    return f"{type(error).__name__}: {error}"[:600]


def run_case(factory, case, graph, statements):
    """Fresh database, load, then the statements until the first error."""
    out = {"id": case["id"]}
    adapter = None
    try:
        try:
            adapter = factory(case)
            adapter.load(graph, case)
            out["before"] = adapter.dump()
            if getattr(adapter, "notes", None):
                out["notes"] = adapter.notes
        except Exception as e:  # noqa: BLE001, the message is the result
            out["load_error"] = message(e)
            return out
        out["steps"] = []
        for index, statement in enumerate(statements):
            held = adapter.dump()
            start = time.perf_counter()
            try:
                rows = adapter.run(case, index, statement)
                out["steps"].append({"rows": rows, "ms": round((time.perf_counter() - start) * 1000, 3)})
            except Exception as e:  # noqa: BLE001
                out["steps"].append({"error": message(e), "ms": round((time.perf_counter() - start) * 1000, 3)})
                out["before_error"] = held
                break
        try:
            out["after"] = adapter.dump()
        except Exception as e:  # noqa: BLE001
            out["load_error"] = "dump after the statements failed: " + message(e)
            traceback.print_exc()
        return out
    finally:
        if adapter is not None:
            adapter.close()


def save(path, data):
    with open(path, "w") as f:
        json.dump(data, f, ensure_ascii=False, indent=1, default=str)
        f.write("\n")


def inputs():
    with open("/out/inputs.json") as f:
        return json.load(f)


def run_arm(name, factory, meta, variants=None):
    """Every case verbatim; then the adapted forms the arm declares: variants(case) -> (graph, statements)."""
    data = inputs()
    result = {"arm": name, "meta": meta, "cases": {}, "adapted": {}}
    for case in data["cases"]:
        graph = case.get("reduced_start") if meta.get("reduced") else case["start_graph"]
        graph = graph or case["start_graph"]
        result["cases"][case["id"]] = run_case(factory, case, graph, case["statements"])
        if variants:
            variant = variants(case)
            if variant:
                v_case = dict(case, **variant.get("case", {}))
                v_case["adapted_run"] = True
                got = run_case(
                    factory, v_case, variant.get("graph", graph), variant.get("statements", case["statements"])
                )
                got["note"] = variant["note"]
                got["statements"] = variant.get("statements", case["statements"])
                got["start_graph"] = variant.get("graph")
                result["adapted"][case["id"]] = got
    save(f"/out/{name}.json", result)
    print(name, "cases", len(result["cases"]), "adapted", len(result["adapted"]))
