"""The write cases of fixtures/writes and Neo4j's answers: columns, rows, counters, errors, and the
whole graph after each case. record_neo4j.py calls this, so record.sh records these cases and
`--check` checks them with the other suites.

Cases: the writing statements of the agent Cypher corpus (a feature tagged write.*), each on the
graph of its corpus fixture, and the cases of fixtures/writes/hand-written.jsonl (id, fixture,
title, params, and either statement or block; the group is the id up to its first dot) on the
hand-written fixtures, whose setup.cypher builds Neo4j's copy of the SQLite tables.

A case runs in one explicit transaction that is committed, since Neo4j checks some rules only then
(a deleted node that keeps relationships). A block runs its statements in that one transaction and
goes on after a failed one. A statement with CALL { } IN TRANSACTIONS runs on its own. A fixture
whose graph a case changed is loaded again before the next case.

A statement with collect() and no ORDER BY has its lists sorted, here and by the judge
(unordered_lists). A value that changes from run to run is written as {"$now": kind} (a clock reading taken during the
case) or {"$random": "uuid"} (a UUID that neither the fixture nor the parameters hold).
"""

import datetime as dt
import json
import re
import time

import neo4j

COUNTERS = ("nodes_created", "nodes_deleted", "relationships_created", "relationships_deleted", "properties_set")
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
IN_TRANSACTIONS = re.compile(r"\bIN\s+TRANSACTIONS\b", re.I)
INTERNAL_ID = re.compile(r"\d+:[0-9a-f-]{36}:\d+")
SLACK = 5.0  # seconds between the client's clock and the server's


def dumps(v):
    return json.dumps(v, ensure_ascii=False, sort_keys=True)


def stable(v, start, end, known):
    """v with every clock reading of this case and every new UUID replaced by a marker."""
    if isinstance(v, list):
        return [stable(x, start, end, known) for x in v]
    if isinstance(v, dict):
        if len(v) == 1:
            ((tag, text),) = v.items()
            if tag in ("$datetime", "$localdatetime", "$date") and is_now(text, tag, start, end, known):
                return {"$now": tag[1:]}
        return {k: stable(x, start, end, known) for k, x in v.items()}
    if isinstance(v, int) and not isinstance(v, bool) and (start - SLACK) * 1000 <= v <= (end + SLACK) * 1000:
        return {"$now": "timestamp"}
    if isinstance(v, str):
        if UUID.fullmatch(v) and v not in known:
            return {"$random": "uuid"}
        if re.match(r"\d{4}-\d\d-\d\dT", v) and is_now(v, "text", start, end, known):
            return {"$now": "text"}
    return v


def is_now(text, tag, start, end, known):
    if text in known:
        return False
    if tag == "$date":
        days = {dt.datetime.fromtimestamp(t, dt.timezone.utc).date().isoformat() for t in (start, end)}
        return text in days
    try:
        when = dt.datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", text.split("[")[0]))
    except ValueError:
        return False
    if when.tzinfo is None:  # the server's clock is UTC
        when = when.replace(tzinfo=dt.timezone.utc)
    return start - SLACK <= when.timestamp() <= end + SLACK


def graph_of(base, driver):
    """The whole graph, nodes in an order that does not depend on Neo4j's internal ids."""
    with driver.session() as s:
        # the records as they are, not .data(), which converts values
        nodes = [dict(r) for r in s.run("MATCH (n) RETURN elementId(n) AS e, labels(n) AS l, properties(n) AS p")]
        rels = [
            dict(r)
            for r in s.run(
                "MATCH (a)-[r]->(b) RETURN type(r) AS t, elementId(a) AS a, elementId(b) AS b, properties(r) AS p"
            )
        ]
    text = {n["e"]: dumps({"labels": sorted(n["l"]), "properties": base.enc(n["p"], {})}) for n in nodes}
    links = {e: [] for e in text}
    for r in rels:
        edge = dumps([r["t"], base.enc(r["p"], {})])
        links[r["a"]].append(dumps(["out", edge, text[r["b"]]]))
        links[r["b"]].append(dumps(["in", edge, text[r["a"]]]))
    order = sorted(text, key=lambda e: (text[e], sorted(links[e])))
    index = {e: i for i, e in enumerate(order)}
    out = [
        {"type": r["t"], "properties": base.enc(r["p"], {}), "start": index[r["a"]], "end": index[r["b"]]} for r in rels
    ]
    return {"nodes": [json.loads(text[e]) for e in order], "relationships": sorted(out, key=dumps)}


def failure(base, code, message):
    message = INTERNAL_ID.sub("<elementId>", re.sub(r"<\d+>", "<_>", message))
    message = re.sub(r"\bwith id \d+", "with id _", message)
    return {"ok": False, "code": code, "class": code.rsplit(".", 1)[-1], "message": message}


def caught(base, e):
    if isinstance(e, neo4j.exceptions.Neo4jError):
        return failure(base, e.code or "", base.error_message(e))
    return failure(base, "driver." + type(e).__name__, str(e)[:400])


ERRORS = (neo4j.exceptions.Neo4jError, neo4j.exceptions.DriverError, ValueError, TypeError)


def sorted_lists(v):
    if isinstance(v, list):
        return sorted((sorted_lists(x) for x in v), key=dumps)
    if isinstance(v, dict):
        return {k: sorted_lists(x) for k, x in v.items()}
    return v


def run_step(base, tx, step, params, ids, int_ids, label_sets):
    try:
        res = tx.run(step["statement"], params)
        recs = list(res)
        keys = list(res.keys())
        summary = res.consume()
    except ERRORS as e:
        return caught(base, e)
    answer = base.expected(
        {"ok": True, "keys": keys, "records": recs}, ids, step["ordered"], step["statement"], int_ids, label_sets
    )
    answer["counters"] = {k: getattr(summary.counters, k) for k in COUNTERS}
    return answer


def run_case(*args):
    """`run_once`, again when Neo4j could not fetch the URL of a `LOAD CSV`: that says nothing about the statement, and the
    failed statement was rolled back."""
    for wait in (5, 20, 60, 0):
        answers, commit = run_once(*args)
        failed = [a for a in answers if a.get("code", "").endswith(".ExternalResourceFailed")]
        if not wait or not failed:
            return answers, commit
        print(f"again in {wait} s: {failed[0].get('message')}")
        time.sleep(wait)


def run_once(base, driver, steps, block, all_params, ids, int_ids, label_sets):
    """The answer of each statement, and the error of the commit when a block's commit raised."""
    commit = None
    with driver.session() as s:
        if not block and IN_TRANSACTIONS.search(steps[0]["statement"]):
            return [run_step(base, s, steps[0], all_params[0], ids, int_ids, label_sets)], None
        tx = s.begin_transaction(timeout=20)
        try:
            answers = [run_step(base, tx, step, p, ids, int_ids, label_sets) for step, p in zip(steps, all_params)]
            if block or answers[0]["ok"]:
                try:
                    tx.commit()
                except ERRORS as e:
                    commit = caught(base, e)
        finally:
            try:
                tx.close()
            except ERRORS:
                pass
    if commit and not block:  # the statement's own error, raised when it committed
        answers, commit = [commit], None
    return answers, commit


def corpus_cases(base):
    cls = [json.loads(x) for x in (base.AC / "results" / "classified.jsonl").read_text().splitlines()]
    rows = [json.loads(x) for x in (base.AC / "corpus" / "statements.jsonl").read_text().splitlines()]
    by_id = {r["id"]: r for r in rows}
    cfg = json.loads((base.AC / "concretize.json").read_text())
    first_repo = {}
    for r in rows:
        if r["status"] == "statement" and r.get("statement"):
            first_repo.setdefault(r["fixture"], r["repo"])
    out = []
    for c in cls:
        row = by_id[c["id"]]
        if not any(f.startswith("write.") for f in c["features"]):
            continue
        group = row["repo"] if row["kind"] == "framework" else row["kind"]
        out.append(
            {
                "id": row["id"],
                "group": group,
                "fixture": row["fixture"],
                "corpus": True,
                "statement": row["statement"],
                "given": row.get("params") or {},
                "cfg": cfg.get(first_repo[row["fixture"]], {}).get("params", {}),
                "source": {k: row.get(k) for k in ("repo", "tag", "commit", "file", "line") if row.get(k)},
            }
        )
    return out


class Fixtures:
    """Neo4j loaded with one fixture's graph; the SQLite side of a corpus fixture is written once."""

    def __init__(self, base, driver, out):
        self.base, self.driver, self.out = base, driver, out
        self.corpus = base.rn.fixtures()
        self.name, self.graphs = None, {}

    def load(self, name, corpus):
        base, driver = self.base, self.driver
        if name == self.name:
            return
        ids, int_ids = {}, {}
        if corpus:
            base.rn.load(driver, self.corpus[name])
            nodes, rels = base.export(driver)
            ddl, data, mapping, ids = base.tables_from_graph(nodes, rels)
            base.write_fixture(self.out / "writes" / name, ddl, data, mapping)
            int_ids = {k: v for k, v in ids.items() if isinstance(k, int)}
            self.label_sets = {frozenset(n["l"]) for n in nodes if n["l"]}
        else:
            folder = base.CRATE / "fixtures" / "writes" / name
            base.clean_schema(driver)
            with driver.session() as s:
                s.run("MATCH (n) DETACH DELETE n").consume()
                for line in (folder / "setup.cypher").read_text().splitlines():
                    if line.strip() and not line.startswith("//"):
                        s.run(line).consume()
                s.run("CALL db.awaitIndexes(120)").consume()
            mapping = json.loads((folder / "mapping.json").read_text())
            self.label_sets = {frozenset(n["labels"]) for n in mapping["nodes"]}
        self.name, self.ids, self.int_ids = name, ids, int_ids
        self.graphs[name] = graph_of(base, driver)


def writes_suite(base, driver, out):
    hand_file = base.CRATE / "fixtures" / "writes" / "hand-written.jsonl"
    hand = [json.loads(x) for x in hand_file.read_text().splitlines() if x.strip()]
    todo = corpus_cases(base)
    corpus = len(todo)
    todo += [dict(h, group=h["id"].split(".", 1)[0], source={"title": h["title"]}) for h in hand]
    (out / "writes").mkdir(parents=True, exist_ok=True)
    fixtures = Fixtures(base, driver, out)
    cases = []
    for c in sorted(todo, key=lambda c: (c["fixture"], c["id"])):
        name = c["fixture"]
        fixtures.load(name, c.get("corpus", False))
        block = "block" in c
        steps = c["block"] if block else [{"statement": c["statement"]}]
        steps = [{"statement": x["statement"], "ordered": base.rn.ordered(x["statement"])} for x in steps]
        if c.get("corpus"):
            all_params = [base.statement_params(driver, c["statement"], c["given"], c["cfg"])]
        else:
            all_params = [c.get("params", {}) for _ in steps]
        encoded = [{k: base.enc(v, fixtures.ids) for k, v in p.items()} for p in all_params]
        before = fixtures.graphs[name]
        known = set(re.findall(r'"((?:[^"\\]|\\.)*)"', dumps([before, encoded])))
        start = time.time()
        answers, commit = run_case(
            base, driver, steps, block, all_params, fixtures.ids, fixtures.int_ids, fixtures.label_sets
        )
        after = graph_of(base, driver)
        end = time.time()
        changed = after != before
        if changed:
            fixtures.name = None  # load again before the next case
        answers = [stable(a, start, end, known) if a["ok"] else a for a in answers]
        # collect() with no ORDER BY gives lists in the order of Neo4j's storage
        unordered = any("collect(" in s["statement"].lower() and not s["ordered"] for s in steps)
        for a, step in zip(answers, steps):
            if a["ok"] and unordered:
                a["rows"] = [[sorted_lists(x) for x in row] for row in a["rows"]]
            if a["ok"] and not step["ordered"]:
                a["rows"].sort(key=dumps)
        expected = {
            "answers": answers,
            "commit": commit,
            "graph": stable(after, start, end, known) if changed else None,
        }
        cases.append(
            {
                "id": c["id"],
                "suite": "writes",
                "group": c["group"],
                "fixture": name,
                "block": block,
                "unordered_lists": unordered,
                "statements": [dict(s, params=p) for s, p in zip(steps, encoded)],
                "expected": expected,
                "source": c["source"],
            }
        )
    graphs = {k: fixtures.graphs[k] for k in sorted(fixtures.graphs)}
    (out / "writes" / "graphs.json").write_text(json.dumps(graphs, ensure_ascii=False, sort_keys=True, indent=1) + "\n")
    failed = sum(any(not a["ok"] for a in c["expected"]["answers"]) or bool(c["expected"]["commit"]) for c in cases)
    changed = sum(c["expected"]["graph"] is not None for c in cases)
    print(
        f"writes: {len(cases)} cases ({corpus} of the corpus, {len(hand)} hand-written) over {sorted(graphs)}; "
        f"{failed} with an error, {changed} change the graph"
    )
    return cases
