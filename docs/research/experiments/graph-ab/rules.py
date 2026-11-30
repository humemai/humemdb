"""Pass rules and flag rules of the graph A/B, written before any engine ran.

REFERENCE. Neo4j Community, the pinned release, with the default Cypher version of a new database.
Every case has a starting graph and one or more statements. The reference runs them first, and every
other arm starts from the same graph in a fresh database.

OUTCOME of a case on an arm, from the Cypher text as written (verbatim):

  same          no error, the rows equal the reference rows, and the graph read back afterwards
                equals the reference graph.
  same-error    the reference raised, the arm raised, and the arm's graph did not change.
                Counts as same.
  refused       the arm raised and the reference did not. The graph did not change.
                The message is recorded word for word.
  different     no error but other rows or another graph (silent), or no error where the reference
                raised, or an error that left the graph changed.
  cannot-load   the arm cannot hold the starting graph of the case: the load raised, or the graph
                read back after the load differs. The statements are not judged.
  no-sql        (hand-written SQL arm only) I wrote no SQL for the case. Not judged.

Values compare with their types: true is not 1, 1 is not 1.0, the text '1' is not 1. A property whose
value is null equals a missing property. Rows compare as a multiset, and in order only when the case
orders them. The elements of labels(x) compare as a set. Internal ids are never compared.

REDUCED STATE. An arm whose schema holds one label per node and one type per property loads a reduced
graph (first label only, values of the minority type dropped). The reference runs the same statements
on the same reduced graph, and the arm is compared with that. A case that needs the dropped data is
cannot-load.

ADAPTED. When the verbatim text is refused or differs, one rewrite in the arm's documented dialect
may run as well. Its outcome is reported beside the verbatim one and never replaces it.

FLAGS, reported per arm whatever the counts are:
  F1 silent-wrong         any `different` outcome that raised no error.
  F2 partial-write        an error that left the graph changed.
  F3 silent-truncation    a limit (depth, rows) cut a result without an error.
  F4 transaction-escape   the arm commits or rolls back the application's transaction, its writes
                          survive the application's ROLLBACK, or its reads miss the application's
                          uncommitted rows.
  F5 read-only-leak       a write succeeds in the read-only mode.
  F6 lock-hazard          using the arm in the application's process lets another process write
                          while the application still holds the write lock.

PASS RULES. An arm passes
  correctness    when it has no `different` outcome in either workload group.
  memory         when at least 18 of the 20 agent-memory statements are same.
  own tables     when it answers the mapped reads over the application's tables without copying
                 them, with no `different` outcome and at least 80% same.
  transaction    when it reads the application's uncommitted rows, its writes (if it writes) go
                 away with the application's ROLLBACK, and F4 and F6 are not raised.
  agent use      when it has all of: a way to read the schema, a read-only mode that refuses a
                 write, a time or row limit that raises, named parameters, and error level 2 on at
                 least half of the mistake probes.

ERROR LEVELS of a message for a mistake probe, judged by hand from the recorded text:
  0   names neither the offending token nor its position (or there is no error at all).
  1   names the offending token or gives its line and column.
  2   level 1, and says what to write or do instead.

TIME. A laptop doing other work: indicative only, and no pass rule depends on it.
"""

import json

GROUPS = ("memory", "awkward")


def tag(value):
    """A value with its type."""
    if value is None:
        return ["null"]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", value]
    if isinstance(value, float):
        return ["float", round(value, 12)]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, (list, tuple)):
        return ["list", [tag(v) for v in value]]
    if isinstance(value, dict):
        return ["map", {k: tag(v) for k, v in sorted(value.items())}]
    return ["other", type(value).__name__, str(value)]


def row_form(row, label_columns=()):
    cells = []
    for i, value in enumerate(row):
        if i in label_columns and isinstance(value, (list, tuple)):
            value = sorted(value, key=str)
        cells.append(tag(value))
    return json.dumps(cells, ensure_ascii=False, sort_keys=True)


def rows_form(rows, ordered=False, label_columns=()):
    shaped = [row_form(r, label_columns) for r in rows]
    return shaped if ordered else sorted(shaped)


def clean(props):
    return {k: v for k, v in props.items() if v is not None}


def node_form(node):
    return json.dumps([sorted(node["labels"]), tag(clean(node["props"]))], ensure_ascii=False)


def graph_form(graph):
    """graph = {"nodes": [{id, labels, props}], "rels": [{type, src, dst, props}]}"""
    by_id = {n["id"]: node_form(n) for n in graph["nodes"]}
    nodes = sorted(by_id.values())
    rels = sorted(
        json.dumps(
            [r["type"], by_id.get(r["src"], "dangling"), by_id.get(r["dst"], "dangling"), tag(clean(r["props"]))],
            ensure_ascii=False,
        )
        for r in graph["rels"]
    )
    return {"nodes": nodes, "rels": rels}


def graph_difference(want, have):
    from collections import Counter

    out = []
    w, h = graph_form(want), graph_form(have)
    for kind in ("nodes", "rels"):
        a, b = Counter(w[kind]), Counter(h[kind])
        out += [f"missing {kind[:-1]}: {x}" for x in (a - b).elements()]
        out += [f"extra {kind[:-1]}: {x}" for x in (b - a).elements()]
    return out


def judge(case, ref, got):
    """ref and got = {"steps": [{"rows": [...]} or {"error": str}], "before": graph, "after": graph}

    A list of statements runs until the first error. Returns (outcome, detail)."""
    ref_error = next((s["error"] for s in ref["steps"] if "error" in s), None)
    got_error = next((s["error"] for s in got["steps"] if "error" in s), None)
    label_columns = tuple(case.get("label_columns", ()))
    if got_error is not None:
        # A case may hold two statements: writes of an earlier statement that succeeded stay.
        base = got.get("before_error", got["before"])
        changed = bool(graph_difference(base, got["after"]))
        if changed:
            return "different", {"why": "error left the graph changed", "error": got_error, "flag": "F2"}
        if ref_error is not None:
            return "same-error", {"error": got_error}
        return "refused", {"error": got_error}
    if ref_error is not None:
        return "different", {"why": "no error where the reference raised", "reference_error": ref_error,
                             "rows": [s.get("rows") for s in got["steps"]], "flag": "F1"}
    problems = []
    if len(ref["steps"]) != len(got["steps"]):
        problems.append(f"{len(got['steps'])} results, reference has {len(ref['steps'])}")
    for i, (a, b) in enumerate(zip(ref["steps"], got["steps"])):
        want = rows_form(a["rows"], case.get("ordered", False), label_columns)
        have = rows_form(b["rows"], case.get("ordered", False), label_columns)
        if want != have:
            problems.append({"statement": i, "reference_rows": a["rows"], "rows": b["rows"]})
    graph = graph_difference(ref["after"], got["after"])
    if graph:
        problems.append({"graph": graph[:12], "graph_differences": len(graph)})
    if problems:
        return "different", {"why": "other rows or graph", "problems": problems, "flag": "F1"}
    return "same", {}
