"""A recording SQLite connection, the in-memory graph model, and the comparison between them.

Every design runs its hand-written SQL through `DB.run`, so statement counts, schema changes,
query plan table accesses, virtual machine steps and changed rows come from one place.
"""

import json
from collections import Counter

import apsw

SQLITE_VERSION = apsw.sqlitelibversion()


class Refused(Exception):
    """The compiler of a design refuses a statement."""


class CypherError(Exception):
    """An error that Cypher itself requires, for example DELETE of a connected node."""


class DB:
    def __init__(self, path=":memory:", foreign_keys=True):
        # No statement cache: the counters of a prepared statement then cover one execution.
        self.con = apsw.Connection(path, statementcachesize=0)
        self.log = None
        self._steps = 0
        self.memory = 0  # largest prepared statement since the caller last set this to zero
        self.con.trace_v2(apsw.SQLITE_TRACE_PROFILE, self._profile)
        if foreign_keys:
            self.run("PRAGMA foreign_keys = ON")

    def _profile(self, event):
        self._steps += event["stmt_status"]["SQLITE_STMTSTATUS_VM_STEP"]
        self.memory = max(self.memory, event["stmt_status"]["SQLITE_STMTSTATUS_MEMUSED"])

    @property
    def steps(self):
        return self._steps

    def reset(self):
        self._steps = self.memory = 0

    def run(self, sql, params=()):
        loops = 0
        word = sql.lstrip().split(None, 1)[0].upper()
        ddl = word in ("CREATE", "ALTER", "DROP")
        if self.log is not None and word in ("SELECT", "WITH", "INSERT", "UPDATE", "DELETE"):
            for row in self.con.execute("EXPLAIN QUERY PLAN " + sql, params):
                detail = row[3]
                if detail.startswith(("SCAN", "SEARCH")) and detail != "SCAN CONSTANT ROW":
                    loops += 1
        self._steps = 0
        before = self.con.total_changes()
        rows = list(self.con.execute(sql, params))
        if self.log is not None:
            self.log.append(
                {
                    "sql": " ".join(sql.split()),
                    "params": list(params),
                    "ddl": ddl,
                    "loops": loops,
                    "vm_steps": self._steps,
                    "changed": self.con.total_changes() - before,
                }
            )
        return rows

    def one(self, sql, params=()):
        rows = self.run(sql, params)
        return rows[0] if rows else None

    def columns(self, table):
        """Catalog reads of a compiler, not counted as statements."""
        return [r[1] for r in self.con.execute(f"PRAGMA table_info({q(table)})")]

    def peek(self, sql, params=()):
        """Reads of the checker itself, never counted."""
        return list(self.con.execute(sql, params))

    def transaction(self, work):
        """One Cypher statement is one transaction, DDL included."""
        self.con.execute("BEGIN IMMEDIATE")
        try:
            result = work()
            self.con.execute("COMMIT")
            return result
        except BaseException:
            if self.con.in_transaction:
                self.con.execute("ROLLBACK")
            raise


def q(name):
    """An identifier. Names chosen by a model end up here, so they are always quoted."""
    return '"' + name.replace('"', '""') + '"'


def lit(text):
    """A text literal, for the places where SQLite takes no parameter (trigger bodies)."""
    return "'" + text.replace("'", "''") + "'"


# --- the in-memory model ----------------------------------------------------


class Graph:
    def __init__(self):
        self.nodes = {}  # id -> (set of labels, dict of properties)
        self.edges = {}  # id -> (type, source, destination, dict of properties)
        self._next = 0

    def node(self, labels, **props):
        self._next += 1
        self.nodes[self._next] = (set(labels), {k: v for k, v in props.items() if v is not None})
        return self._next

    def rel(self, type_, source, destination, **props):
        self._next += 1
        self.edges[self._next] = (type_, source, destination, dict(props))
        return self._next

    def match(self, label=None, **props):
        return [
            i
            for i, (labels, have) in self.nodes.items()
            if (label is None or label in labels) and all(have.get(k) == v for k, v in props.items())
        ]

    def out(self, node, type_=None):
        return [(i, e) for i, e in self.edges.items() if e[1] == node and type_ in (None, e[0])]

    def into(self, node, type_=None):
        return [(i, e) for i, e in self.edges.items() if e[2] == node and type_ in (None, e[0])]

    def around(self, node):
        """Undirected step: each relationship once, a self loop once."""
        for i, (_, source, destination, _) in self.edges.items():
            if source == node:
                yield i, destination
            elif destination == node:
                yield i, source

    def trails(self, start, low, high, step):
        """End node of every path of low..high steps that uses no relationship twice."""
        ends = []

        def walk(node, depth, used):
            if depth >= low:
                ends.append(node)
            if depth == high:
                return
            for edge, other in step(node):
                if edge not in used:
                    walk(other, depth + 1, used | {edge})

        walk(start, 0, frozenset())
        return ends

    @staticmethod
    def assign(target, **props):
        for key, value in props.items():
            if value is None:
                target.pop(key, None)
            else:
                target[key] = value

    def detach_delete(self, node):
        self.edges = {i: e for i, e in self.edges.items() if node not in (e[1], e[2])}
        del self.nodes[node]

    def delete(self, node):
        if any(node in (e[1], e[2]) for e in self.edges.values()):
            raise CypherError("node still has relationships")
        del self.nodes[node]


# --- canonical form, so that identities of different designs can be compared --


def tag(value):
    """A value with its type: true is not 1, and the text '0.95' is not 0.95."""
    if value is None:
        return ("null", "")
    if isinstance(value, bool):
        return ("bool", str(value))
    if isinstance(value, int):
        return ("int", str(value))
    if isinstance(value, float):
        return ("float", repr(value))
    if isinstance(value, str):
        return ("str", value)
    if isinstance(value, (list, tuple, set)):
        return ("list", json.dumps([tag(v) for v in value]))
    raise TypeError(type(value))


def node_form(labels, props):
    return json.dumps([sorted(labels), sorted((k, tag(v)) for k, v in props.items() if v is not None)])


def forms(nodes, edges):
    """Multisets of nodes and relationships. A relationship to a missing node is 'dangling'."""
    by_id = {i: node_form(labels, props) for i, (labels, props) in nodes.items()}
    node_bag = Counter(by_id.values())
    edge_bag = Counter(
        json.dumps(
            [
                type_,
                by_id.get(source, "dangling"),
                by_id.get(destination, "dangling"),
                sorted((k, tag(v)) for k, v in props.items() if v is not None),
            ]
        )
        for type_, source, destination, props in edges
    )
    return node_bag, edge_bag


def graph_difference(model, nodes, edges):
    """Empty when the database holds the same graph as the model."""
    want = forms(model.nodes, model.edges.values())
    have = forms(nodes, edges)
    out = []
    for kind, w, h in zip(("node", "relationship"), want, have):
        out += [f"missing {kind}: {x}" for x in (w - h).elements()]
        out += [f"extra {kind}: {x}" for x in (h - w).elements()]
    return out


def rows_form(rows, ordered):
    shaped = [
        json.dumps([tag(sorted(v) if isinstance(v, (list, set)) else v) for v in row]) for row in rows
    ]
    return shaped if ordered else sorted(shaped)
