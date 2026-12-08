"""#427: an edge between an open node (generic tables) and a row of a mapped table, two ways to name the row.

Way R (registry): one `graph_node` row stands for each mapped row; edges name `graph_node` ids; triggers on the
mapped table keep the registry in step on insert, key change and delete.
Way P (pair): an edge stores (source, key) for each end; triggers on the mapped table handle key change and delete.
Way N (none): the mapped table alone, no graph tables, the baseline for the write overhead.

Run: uv run python run.py OUT.json [--persons 100000] [--edges 1000000] [--runs 5] [--ops 1000] [--work DIR]
Statements are the SQL a Cypher compiler would emit for the two reads (one hop out from a mapped row, one hop
back from an open node). Correctness is checked after each kind of SQL write, before any time is taken.
"""

import argparse
import json
import os
import random
import shutil
import sqlite3
import statistics
import tempfile
import time

PERSON = "CREATE TABLE person(id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, name TEXT)"

R_SCHEMA = """
CREATE TABLE graph_node(id INTEGER PRIMARY KEY, source TEXT NOT NULL, key TEXT, props TEXT);
CREATE UNIQUE INDEX graph_node_src ON graph_node(source, key) WHERE key IS NOT NULL;
CREATE TABLE graph_rel(id INTEGER PRIMARY KEY, type TEXT NOT NULL,
  src INTEGER NOT NULL REFERENCES graph_node(id), dst INTEGER NOT NULL REFERENCES graph_node(id));
CREATE INDEX graph_rel_out ON graph_rel(src, type, dst);
CREATE INDEX graph_rel_in ON graph_rel(dst, type, src);
CREATE TRIGGER person_ai AFTER INSERT ON person BEGIN
  INSERT INTO graph_node(source, key) VALUES ('person', NEW.code);
END;
CREATE TRIGGER person_au AFTER UPDATE OF code ON person BEGIN
  UPDATE graph_node SET key = NEW.code WHERE source = 'person' AND key = OLD.code;
END;
CREATE TRIGGER person_ad AFTER DELETE ON person BEGIN
  DELETE FROM graph_rel WHERE src = (SELECT id FROM graph_node WHERE source = 'person' AND key = OLD.code)
    OR dst = (SELECT id FROM graph_node WHERE source = 'person' AND key = OLD.code);
  DELETE FROM graph_node WHERE source = 'person' AND key = OLD.code;
END;
"""

P_SCHEMA = """
CREATE TABLE graph_node(id INTEGER PRIMARY KEY, props TEXT);
CREATE TABLE graph_rel(id INTEGER PRIMARY KEY, type TEXT NOT NULL,
  src_source TEXT NOT NULL, src_key NOT NULL, dst_source TEXT NOT NULL, dst_key NOT NULL);
CREATE INDEX graph_rel_out ON graph_rel(src_source, src_key, type, dst_source, dst_key);
CREATE INDEX graph_rel_in ON graph_rel(dst_source, dst_key, type, src_source, src_key);
CREATE TRIGGER person_au AFTER UPDATE OF code ON person BEGIN
  UPDATE graph_rel SET src_key = NEW.code WHERE src_source = 'person' AND src_key = OLD.code;
  UPDATE graph_rel SET dst_key = NEW.code WHERE dst_source = 'person' AND dst_key = OLD.code;
END;
CREATE TRIGGER person_ad AFTER DELETE ON person BEGIN
  DELETE FROM graph_rel WHERE (src_source = 'person' AND src_key = OLD.code)
    OR (dst_source = 'person' AND dst_key = OLD.code);
END;
"""

READ_OUT = {
    "R": "SELECT o.id FROM graph_node p JOIN graph_rel r ON r.src = p.id AND r.type = 'KNOWS' "
         "JOIN graph_node o ON o.id = r.dst WHERE p.source = 'person' AND p.key = ?",
    "P": "SELECT r.dst_key FROM graph_rel r WHERE r.src_source = 'person' AND r.src_key = ? AND r.type = 'KNOWS' "
         "AND r.dst_source = 'open'",
}
READ_BACK = {
    "R": "SELECT p.key FROM graph_node o JOIN graph_rel r ON r.dst = o.id AND r.type = 'KNOWS' "
         "JOIN graph_node p ON p.id = r.src WHERE o.id = ? AND p.source = 'person'",
    "P": "SELECT r.src_key FROM graph_rel r WHERE r.dst_source = 'open' AND r.dst_key = ? AND r.type = 'KNOWS' "
         "AND r.src_source = 'person'",
}


def connect(path):
    con = sqlite3.connect(path, isolation_level=None)
    con.execute("PRAGMA journal_mode = WAL")
    con.execute("PRAGMA synchronous = NORMAL")
    return con


def build(path, way, persons, edges, seed):
    rng = random.Random(seed)
    for suffix in ("", "-wal", "-shm"):  # a workspace that holds an earlier run starts clean
        if os.path.exists(path + suffix):
            os.remove(path + suffix)
    con = connect(path)
    con.execute(PERSON)
    if way == "R":
        con.executescript(R_SCHEMA)
    elif way == "P":
        con.executescript(P_SCHEMA)
    con.execute("BEGIN")
    con.executemany("INSERT INTO person(code, name) VALUES (?, ?)", ((f"p{i}", f"n{i}") for i in range(persons)))
    opens = persons  # one open node per person, so the back read has about as many hits as the out read
    if way == "R":
        # the triggers registered the persons; add the open nodes after them
        con.executemany("INSERT INTO graph_node(source, key) VALUES ('open', NULL)", ((),) * opens)
        pid = {r[1]: r[0] for r in con.execute("SELECT id, key FROM graph_node WHERE source = 'person'")}
        oids = [r[0] for r in con.execute("SELECT id FROM graph_node WHERE source = 'open'")]
        rows = ((  "KNOWS", pid[f"p{rng.randrange(persons)}"], oids[rng.randrange(opens)]) for _ in range(edges))
        con.executemany("INSERT INTO graph_rel(type, src, dst) VALUES (?, ?, ?)", rows)
    elif way == "P":
        con.executemany("INSERT INTO graph_node(id) VALUES (?)", ((i,) for i in range(opens)))
        rows = (("KNOWS", "person", f"p{rng.randrange(persons)}", "open", rng.randrange(opens)) for _ in range(edges))
        con.executemany(
            "INSERT INTO graph_rel(type, src_source, src_key, dst_source, dst_key) VALUES (?, ?, ?, ?, ?)", rows
        )
    con.execute("COMMIT")
    con.execute("ANALYZE")
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.close()


def edges_of(con, way, code):
    """The set of open nodes the person `code` points at, in the terms of each way."""
    if way == "R":
        return {r[0] for r in con.execute(READ_OUT["R"], (code,))}
    if way == "P":
        return {r[0] for r in con.execute(READ_OUT["P"], (code,))}
    return set()


def violations(con, way):
    """Edges that point at a missing row or at the wrong node, after a write."""
    if way == "R":
        q = ("SELECT count(*) FROM graph_rel r WHERE NOT EXISTS (SELECT 1 FROM graph_node n WHERE n.id = r.src) "
             "OR NOT EXISTS (SELECT 1 FROM graph_node n WHERE n.id = r.dst)")
        orphan = con.execute(q).fetchone()[0]
        wrong = con.execute(
            "SELECT count(*) FROM graph_node n WHERE n.source = 'person' "
            "AND NOT EXISTS (SELECT 1 FROM person p WHERE p.code = n.key)"
        ).fetchone()[0]
        return orphan + wrong
    q = ("SELECT count(*) FROM graph_rel r WHERE (r.src_source = 'person' AND NOT EXISTS "
         "(SELECT 1 FROM person p WHERE p.code = r.src_key)) OR (r.dst_source = 'person' AND NOT EXISTS "
         "(SELECT 1 FROM person p WHERE p.code = r.dst_key))")
    return con.execute(q).fetchone()[0]


def correctness(path, way, persons):
    """Four cases from plain SQL. Returns {case: ok}."""
    con = connect(path)
    out = {}
    code = "p5"
    before = edges_of(con, way, code)
    out["setup_has_edges"] = len(before) > 0
    con.execute("UPDATE person SET code = 'moved5' WHERE code = ?", (code,))
    out["key_change_edges_follow"] = edges_of(con, way, "moved5") == before and violations(con, way) == 0
    out["key_change_old_key_empty"] = edges_of(con, way, code) == set()
    con.execute("DELETE FROM person WHERE code = 'moved5'")
    out["delete_no_dangling"] = violations(con, way) == 0
    con.execute("INSERT INTO person(code, name) VALUES ('moved5', 'reuse')")  # the key of a deleted row comes back
    out["reused_key_no_old_edges"] = edges_of(con, way, "moved5") == set()
    n = con.execute("SELECT count(*) FROM person").fetchone()[0]
    con.execute("INSERT INTO person(code, name) VALUES ('fresh', 'x')")
    out["insert_ok"] = violations(con, way) == 0 and con.execute("SELECT count(*) FROM person").fetchone()[0] == n + 1
    con.close()
    return out


def timed(fn, items):
    ts = []
    for it in items:
        t = time.perf_counter_ns()
        fn(it)
        ts.append(time.perf_counter_ns() - t)
    return statistics.median(ts) / 1000.0  # microseconds


def measure(path, way, persons, ops, seed):
    rng = random.Random(seed)
    con = connect(path)
    res = {}
    codes = [f"p{i}" for i in rng.sample(range(persons), ops)]
    if way != "N":
        res["read_out_us"] = timed(lambda c: con.execute(READ_OUT[way], (c,)).fetchall(), codes)
        res["read_back_us"] = timed(lambda o: con.execute(READ_BACK[way], (o,)).fetchall(),
                                    [rng.randrange(persons) + (persons + 1 if way == "R" else 0) for _ in range(ops)])
    # writes by plain SQL on the mapped table (linked rows for update and delete)
    res["write_insert_us"] = timed(lambda i: con.execute("INSERT INTO person(code, name) VALUES (?, 'w')", (f"w{i}",)),
                                   range(ops))
    upd = codes[: ops // 2]
    res["write_key_change_us"] = timed(lambda c: con.execute("UPDATE person SET code = ? WHERE code = ?", (c + "k", c)),
                                       upd)
    dele = codes[ops // 2:]
    res["write_delete_us"] = timed(lambda c: con.execute("DELETE FROM person WHERE code = ?", (c,)), dele)
    con.close()
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--persons", type=int, default=100_000)
    ap.add_argument("--edges", type=int, default=1_000_000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--ops", type=int, default=1000)
    ap.add_argument("--work", default=None)
    a = ap.parse_args()
    if a.work:
        os.makedirs(a.work, exist_ok=True)
        run(a, a.work)
    else:  # a workspace of our own is removed after the run, on success and on failure
        with tempfile.TemporaryDirectory(prefix="mixed-edge-") as work:
            run(a, work)


def run(a, work):
    report = {"sqlite": sqlite3.sqlite_version, "persons": a.persons, "edges": a.edges, "ops": a.ops, "runs": a.runs}
    ways = ["N", "R", "P"]
    base = {}
    for w in ways:
        base[w] = os.path.join(work, f"base-{w}.db")
        build(base[w], w, a.persons, a.edges, seed=1)
    report["correctness"] = {}
    for w in ["R", "P"]:
        tmp = os.path.join(work, f"c-{w}.db")
        shutil.copy(base[w], tmp)
        report["correctness"][w] = correctness(tmp, w, a.persons)
        os.remove(tmp)
    report["size_mib"] = {w: round(os.path.getsize(base[w]) / 2**20, 1) for w in ways}
    runs = {w: [] for w in ways + ["N2"]}
    for r in range(a.runs):
        for w in ways + ["N2"]:  # N2 is a second copy of the baseline: the A/A run for the noise
            src = base["N" if w == "N2" else w]
            tmp = os.path.join(work, f"run-{w}.db")
            shutil.copy(src, tmp)
            runs[w].append(measure(tmp, "N" if w == "N2" else w, a.persons, a.ops, seed=100 + r))
            os.remove(tmp)
    summary = {}
    for w, rs in runs.items():
        summary[w] = {}
        for k in rs[0]:
            vals = [x[k] for x in rs]
            summary[w][k] = {"median": statistics.median(vals), "min": min(vals), "max": max(vals)}
    report["runs"] = runs
    report["summary"] = summary
    with open(a.out, "w") as f:
        json.dump(report, f, indent=1)
    print(json.dumps({"correctness": report["correctness"], "size_mib": report["size_mib"]}, indent=1))
    print(table(report))


def table(report):
    """Markdown table of medians (microseconds per statement) with the min to max of the runs."""
    s = report["summary"]
    keys = ["read_out_us", "read_back_us", "write_insert_us", "write_key_change_us", "write_delete_us"]
    lines = ["| statement (median of runs, min to max, us) | none (N) | none again (N2, A/A) | registry (R) | pair (P) |",
             "|---|---|---|---|---|"]
    for k in keys:
        cells = []
        for w in ["N", "N2", "R", "P"]:
            v = s[w].get(k)
            cells.append("n/a" if v is None else f"{v['median']:.1f} ({v['min']:.1f} to {v['max']:.1f})")
        lines.append(f"| {k[:-3]} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    main()
