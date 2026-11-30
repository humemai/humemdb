"""The SQL forms of a variable-length or shortest path, per database.

All statements use `?` for parameters (engines.py turns them into %s for PostgreSQL) and return
rows of (end node, length, number of paths) unless said otherwise.

direction "out": follow src -> dst. direction "any": either way, a self loop once.
"""

# Both directions of every relationship, a self loop once.
SYM = "(SELECT id, src AS a, dst AS b FROM edge UNION ALL SELECT id, dst, src FROM edge WHERE src <> dst)"


def _step(direction):
    """(table expression, column that must equal the current node, column of the next node)."""
    if direction == "out":
        return "edge", "src", "dst"
    return SYM, "a", "b"


# A guard is (initial value, new value, condition) for the list of used relationship (or node) ids.
def guard(engine, kind, new_id):
    start = "?" if kind == "acyclic" else None
    if engine == "sqlite":
        init = "',' || ? || ','" if start else "','"
        return init, f"p.used || {new_id} || ','", f"instr(p.used, ',' || {new_id} || ',') = 0"
    if engine == "duckdb":
        init = "[CAST(? AS BIGINT)]" if start else "CAST([] AS BIGINT[])"
        return init, f"list_append(p.used, {new_id})", f"NOT list_contains(p.used, {new_id})"
    init = "ARRAY[CAST(? AS BIGINT)]" if start else "CAST(ARRAY[] AS BIGINT[])"
    return init, f"p.used || {new_id}", f"{new_id} <> ALL(p.used)"


def recursive(engine, semantics, start, hi, direction="out"):
    """The WITH clause that builds p(node, d [, used]): one row per walk, trail, or acyclic path."""
    table, here, nxt = _step(direction)
    if semantics == "walk":
        sql = (f"WITH RECURSIVE p(node, d) AS (SELECT CAST(? AS BIGINT), 0 UNION ALL "
               f"SELECT e.{nxt}, p.d + 1 FROM p JOIN {table} e ON e.{here} = p.node WHERE p.d < {hi}) ")
        return sql, [start]
    new_id = "e.id" if semantics == "trail" else f"e.{nxt}"
    init, add, ok = guard(engine, semantics, new_id)
    sql = (f"WITH RECURSIVE p(node, d, used) AS (SELECT CAST(? AS BIGINT), 0, {init} UNION ALL "
           f"SELECT e.{nxt}, p.d + 1, {add} FROM p JOIN {table} e ON e.{here} = p.node WHERE p.d < {hi} AND {ok}) ")
    return sql, [start] + ([start] if semantics == "acyclic" else [])


def grouped(engine, semantics, start, lo, hi, direction="out"):
    sql, params = recursive(engine, semantics, start, hi, direction)
    return sql + f"SELECT node, d, count(*) FROM p WHERE d >= {lo} GROUP BY node, d", params


def counted(engine, semantics, start, hi, direction="out"):
    """One row: how many paths of length 0..hi the statement built."""
    sql, params = recursive(engine, semantics, start, hi, direction)
    return sql + "SELECT count(*) FROM p", params


def trail_cycle_clause(start, lo, hi, direction="out"):
    """PostgreSQL's CYCLE clause on the relationship id does the trail guard."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE p(node, d, eid) AS (SELECT CAST(? AS BIGINT), 0, CAST(NULL AS BIGINT) UNION ALL "
           f"SELECT e.{nxt}, p.d + 1, e.id FROM p JOIN {table} e ON e.{here} = p.node WHERE p.d < {hi}) "
           f"CYCLE eid SET is_cycle USING seen "
           f"SELECT node, d, count(*) FROM p WHERE NOT is_cycle AND d >= {lo} GROUP BY node, d")
    return sql, [start]


def trail_json(start, lo, hi, direction="out"):
    """SQLite with the used ids in a JSON array instead of a delimited text."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE p(node, d, used) AS (SELECT CAST(? AS BIGINT), 0, '[]' UNION ALL "
           f"SELECT e.{nxt}, p.d + 1, json_insert(p.used, '$[#]', e.id) FROM p JOIN {table} e ON e.{here} = p.node "
           f"WHERE p.d < {hi} AND NOT EXISTS (SELECT 1 FROM json_each(p.used) j WHERE j.value = e.id)) "
           f"SELECT node, d, count(*) FROM p WHERE d >= {lo} GROUP BY node, d")
    return sql, [start]


def unroll(start, lo, hi, direction="out"):
    """Trails as a UNION ALL of fixed join chains with <> between the relationship ids."""
    table, here, nxt = _step(direction)
    parts, params = [], []
    for hops in range(lo, hi + 1):
        if hops == 0:
            parts.append("SELECT CAST(? AS BIGINT) AS node, 0 AS d")
            params.append(start)
            continue
        frm = f"{table} e1" + "".join(f" JOIN {table} e{i} ON e{i}.{here} = e{i - 1}.{nxt}" for i in range(2, hops + 1))
        uniq = "".join(f" AND e{i}.id <> e{j}.id" for j in range(2, hops + 1) for i in range(1, j))
        parts.append(f"SELECT e{hops}.{nxt} AS node, {hops} AS d FROM {frm} WHERE e1.{here} = ?{uniq}")
        params.append(start)
    return "SELECT node, d, count(*) FROM (" + " UNION ALL ".join(parts) + ") u GROUP BY node, d", params


# --- other ways to write the undirected step ---------------------------------------------------
# Both return only the WITH clause; add a SELECT over p(node, d, used).

def or_join(engine, start, hi):
    """Undirected trails with an OR in the join condition instead of a UNION ALL of both directions."""
    init, add, ok = guard(engine, "trail", "e.id")
    join = "CROSS JOIN" if engine == "sqlite" else "JOIN"
    sql = (f"WITH RECURSIVE p(node, d, used) AS (SELECT CAST(? AS BIGINT), 0, {init} UNION ALL "
           f"SELECT CASE WHEN e.src = p.node THEN e.dst ELSE e.src END, p.d + 1, {add} FROM p "
           f"{join} edge e ON (e.src = p.node OR e.dst = p.node) WHERE p.d < {hi} AND {ok}) ")
    return sql, [start]


def two_terms(start, hi):
    """SQLite only: one recursive term per direction."""
    parts = []
    for here, nxt, extra in (("src", "dst", ""), ("dst", "src", " AND e.src <> e.dst")):
        parts.append(f"SELECT e.{nxt}, p.d + 1, p.used || e.id || ',' FROM p CROSS JOIN edge e ON e.{here} = p.node "
                     f"WHERE p.d < {hi} AND instr(p.used, ',' || e.id || ',') = 0{extra}")
    sql = ("WITH RECURSIVE p(node, d, used) AS (SELECT CAST(? AS BIGINT), 0, ',' UNION ALL " + " UNION ALL ".join(parts)
           + ") ")
    return sql, [start]


def with_groups(statement, lo):
    sql, params = statement
    return sql + f"SELECT node, d, count(*) FROM p WHERE d >= {lo} GROUP BY node, d", params


def with_count(statement):
    sql, params = statement
    return sql + "SELECT count(*) FROM p", params


# --- forms that return only the set of end nodes ---------------------------------------------

def reach_depth(start, lo, hi, direction="out"):
    """UNION on (node, depth): at most nodes x depth rows. Returns end nodes."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE p(node, d) AS (SELECT CAST(? AS BIGINT), 0 UNION "
           f"SELECT e.{nxt}, p.d + 1 FROM p JOIN {table} e ON e.{here} = p.node WHERE p.d < {hi}) "
           f"SELECT DISTINCT node FROM p WHERE d >= {lo}")
    return sql, [start]


def reach_unbounded(start, direction="out"):
    """`*1..` as a set: UNION on the node only, no depth bound. Terminates on any graph."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE r(node) AS (SELECT e.{nxt} FROM {table} e WHERE e.{here} = ? UNION "
           f"SELECT e.{nxt} FROM r JOIN {table} e ON e.{here} = r.node) SELECT node FROM r")
    return sql, [start]


def closed_trail(start, hi):
    """Undirected `*1..hi`: does a trail of length 1..hi come back to the start? (0 or 1 row)

    Leave by each relationship of the start node in turn and search back without that relationship."""
    sql = (f"WITH RECURSIVE r(node, first, d) AS (SELECT e.b, e.id, 1 FROM {SYM} e WHERE e.a = ? UNION "
           f"SELECT e.b, r.first, r.d + 1 FROM r JOIN {SYM} e ON e.a = r.node AND e.id <> r.first WHERE r.d < {hi}) "
           "SELECT 1 FROM r WHERE node = ? LIMIT 1")
    return sql, [start, start]


# --- two relationship patterns in one MATCH ---------------------------------------------------

def var_then_fixed(engine, start, hi, exclude=True):
    """(s)-[*1..hi]->()-[r]->(end): r must not be one of the relationships of the variable part."""
    sql, params = recursive(engine, "trail", start, hi)
    cond = {"sqlite": "instr(p.used, ',' || e.id || ',') = 0",
            "duckdb": "NOT list_contains(p.used, e.id)",
            "postgres": "e.id <> ALL(p.used)"}[engine]
    where = f"p.d >= 1 AND {cond}" if exclude else "p.d >= 1"
    return sql + f"SELECT e.dst, p.d + 1, count(*) FROM p JOIN edge e ON e.src = p.node WHERE {where} GROUP BY e.dst, p.d + 1", params


def two_var(engine, start, hi):
    """(s)-[*1..hi]->()-[*1..hi]->(end): the two variable parts must not share a relationship."""
    first, params = recursive(engine, "trail", start, hi)
    disjoint = {
        "sqlite": "NOT EXISTS (SELECT 1 FROM json_each('[' || trim(p.used, ',') || ']') x "
                  "JOIN json_each('[' || trim(q.used, ',') || ']') y ON x.value = y.value)",
        "duckdb": "NOT list_has_any(p.used, q.used)",
        "postgres": "NOT (p.used && q.used)",
    }[engine]
    init, add, ok = guard(engine, "trail", "e.id")
    second = (f", q(mid, node, d, used) AS (SELECT m.node, m.node, 0, {init} FROM (SELECT DISTINCT node FROM p WHERE d >= 1) m UNION ALL "
              f"SELECT p.mid, e.dst, p.d + 1, {add} FROM q p JOIN edge e ON e.src = p.node WHERE p.d < {hi} AND {ok}) ")
    sql = first.rstrip() + second + (
        f"SELECT q.node, p.d + q.d, count(*) FROM p JOIN q ON q.mid = p.node WHERE p.d >= 1 AND q.d >= 1 AND {disjoint} "
        "GROUP BY q.node, p.d + q.d")
    return sql, params


# --- shortest paths, single statements --------------------------------------------------------

def shortest_min(start, end, cap, direction="out"):
    """Length only: explore (node, depth) to the cap, then take the minimum."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE p(node, d) AS (SELECT CAST(? AS BIGINT), 0 UNION "
           f"SELECT e.{nxt}, p.d + 1 FROM p JOIN {table} e ON e.{here} = p.node WHERE p.d < {cap}) "
           "SELECT min(d) FROM p WHERE node = ?")
    return sql, [start, end]


def shortest_limit(start, end, cap, direction="out"):
    """Length only: stop at the first row that reaches the end (relies on level by level evaluation)."""
    sql, params = shortest_min(start, end, cap, direction)
    return sql.replace("SELECT min(d) FROM p WHERE node = ?", "SELECT d FROM p WHERE node = ? LIMIT 1"), params


def shortest_path_all_prefixes(engine, start, end, cap, direction="out"):
    """The path itself, the naive way: enumerate trails and keep the shortest one that arrives."""
    sql, params = recursive(engine, "trail", start, cap, direction)
    return sql + "SELECT d, used FROM p WHERE node = ? ORDER BY d LIMIT 1", params + [end]


def shortest_path_parents(engine, start, end, cap, direction="out", plain_join=False):
    """The path itself in one statement: distances by UNION on (node, depth), one parent
    relationship per node, then walk the parents back from the end. Returns (length, ids).

    The parent step joins the distance table to itself through the relationships. Written as
    y.d = x.d + 1, PostgreSQL joins the two copies on that condition first (it can only guess
    how many rows they have); y.d - x.d = 1 gives it no join key between them. plain_join keeps
    the first spelling so that the difference can be measured."""
    table, here, nxt = _step(direction)
    one_deeper = "y.d = x.d + 1" if plain_join else "y.d - x.d = 1"
    init, prepend = {
        "sqlite": ("''", "q.eid || ',' || b.used"),
        "duckdb": ("CAST([] AS BIGINT[])", "list_prepend(q.eid, b.used)"),
        "postgres": ("CAST(ARRAY[] AS BIGINT[])", "q.eid || b.used"),
    }[engine]
    sql = (f"WITH RECURSIVE p(node, d) AS (SELECT CAST(? AS BIGINT), 0 UNION "
           f"SELECT e.{nxt}, p.d + 1 FROM p JOIN {table} e ON e.{here} = p.node WHERE p.d < {cap}), "
           "dist AS MATERIALIZED (SELECT node, min(d) AS d FROM p GROUP BY node), "
           f"par AS MATERIALIZED (SELECT y.node, min(e.id) AS eid FROM dist x JOIN {table} e ON e.{here} = x.node "
           f"JOIN dist y ON y.node = e.{nxt} AND {one_deeper} GROUP BY y.node), "
           f"q AS MATERIALIZED (SELECT par.node, par.eid, e.{here} AS prev FROM par JOIN {table} e ON e.id = par.eid AND e.{nxt} = par.node), "
           f"b(node, used, len) AS (SELECT node, {init}, d FROM dist WHERE node = ? UNION ALL "
           f"SELECT q.prev, {prepend}, b.len FROM b JOIN q ON q.node = b.node) "
           "SELECT len, used FROM b WHERE node = ?")
    return sql, [start, end, start]


def shortest_path_usingkey(start, end, cap, direction="out"):
    """DuckDB: one row per node (USING KEY) with its parent, stop when the end has been reached."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE s(node, d, prev, eid) USING KEY (node) AS ("
           f"SELECT CAST(? AS BIGINT), 0, CAST(NULL AS BIGINT), CAST(NULL AS BIGINT) UNION "
           f"SELECT e.{nxt}, s.d + 1, s.node, e.id FROM s JOIN {table} e ON e.{here} = s.node "
           f"WHERE s.d < {cap} AND e.{nxt} NOT IN (SELECT node FROM recurring.s) "
           "AND NOT EXISTS (SELECT 1 FROM recurring.s WHERE node = ?)), "
           "b(node, used, len) AS (SELECT node, CAST([] AS BIGINT[]), d FROM s WHERE node = ? UNION ALL "
           "SELECT s.prev, list_prepend(s.eid, b.used), b.len FROM b JOIN s ON s.node = b.node WHERE s.eid IS NOT NULL) "
           "SELECT len, used FROM b WHERE node = ?")
    return sql, [start, end, end, start]


def all_shortest_count_usingkey(start, cap, direction="out"):
    """DuckDB: count every shortest path per end node without listing them (aggregate per level)."""
    table, here, nxt = _step(direction)
    sql = (f"WITH RECURSIVE s(node, d, c) USING KEY (node) AS (SELECT CAST(? AS BIGINT), 0, CAST(1 AS HUGEINT) UNION "
           f"SELECT e.{nxt}, s.d + 1, sum(s.c) FROM s JOIN {table} e ON e.{here} = s.node "
           f"WHERE s.d < {cap} AND e.{nxt} NOT IN (SELECT node FROM recurring.s) GROUP BY e.{nxt}, s.d + 1) "
           "SELECT node, d, c FROM s")
    return sql, [start]


# --- shortest paths driven by the host --------------------------------------------------------

def bidirectional(engine, start, end, cap, direction="out"):
    """Breadth-first search from both ends, one INSERT per level, always the smaller side.
    Returns (length, relationship ids) or None. `engine` is an engines.Engine."""
    if start == end:
        return 0, []
    for side, root in (("fw", start), ("bw", end)):
        engine.run(f"DROP TABLE IF EXISTS {side}")
        engine.run(f"CREATE TEMP TABLE {side}(node BIGINT PRIMARY KEY, d INTEGER NOT NULL, eid BIGINT)")
        engine.run(f"INSERT INTO {side} VALUES (?, 0, NULL)", (root,))
    depth, size = {"fw": 0, "bw": 0}, {"fw": 1, "bw": 1}
    while depth["fw"] + depth["bw"] < cap:
        side = "fw" if size["fw"] <= size["bw"] else "bw"
        other = "bw" if side == "fw" else "fw"
        if direction == "out":
            table, here, nxt = ("edge", "src", "dst") if side == "fw" else ("edge", "dst", "src")
        else:
            table, here, nxt = SYM, "a", "b"
        d = depth[side] + 1
        join = "CROSS JOIN" if engine.name == "sqlite" else "JOIN"  # SQLite: the frontier must drive
        new = engine.run(
            f"INSERT INTO {side} SELECT e.{nxt}, {d}, min(e.id) FROM {side} f {join} {table} e ON e.{here} = f.node "
            f"WHERE f.d = {d - 1} AND NOT EXISTS (SELECT 1 FROM {side} v WHERE v.node = e.{nxt}) GROUP BY e.{nxt} RETURNING node")
        depth[side], size[side] = d, len(new)
        if not new:
            return None
        meet = engine.run(f"SELECT a.node, a.d + b.d FROM {side} a JOIN {other} b ON b.node = a.node WHERE a.d = {d} "
                          "ORDER BY a.d + b.d, a.node LIMIT 1")
        if meet:
            node, length = meet[0]
            return length, _walk_back(engine, "fw", node, direction)[::-1] + _walk_back(engine, "bw", node, direction)
    return None


def _walk_back(engine, side, node, direction):
    """Relationship ids from `node` to the root of one side of the search."""
    ids = []
    while True:
        eid = engine.run(f"SELECT eid FROM {side} WHERE node = ?", (node,))[0][0]
        if eid is None:
            return ids
        a, b = engine.run("SELECT src, dst FROM edge WHERE id = ?", (eid,))[0]
        ids.append(eid)
        if direction == "out":
            node = a if side == "fw" else b
        else:
            node = a if node == b else b
