"""One small interface over SQLite (apsw), DuckDB and PostgreSQL (psycopg) for the path experiments.

Every engine gets the same two tables, node(id) and edge(id, src, dst), with indexes on both
directions. `run` takes SQL with `?` placeholders and enforces a time limit through the engine's own
interrupt call (SQLite, DuckDB) or statement_timeout (PostgreSQL).

PostgreSQL connection: the environment variable HDB37_PG (a libpq string) or the default below.
"""

import os
import threading
import time

PG_DEFAULT = "host=127.0.0.1 port=55437 user=postgres password=hdb37 dbname=postgres"
MEMORY = "3GB"


class Stopped(Exception):
    """The statement did not finish: time limit, memory, temporary disk, or recursion limit."""

    def __init__(self, reason, detail=""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


class Engine:
    name = ""

    def __init__(self):
        self.version = ""
        self._fired = False

    def load(self, graph):
        raise NotImplementedError

    def _execute(self, sql, params):
        raise NotImplementedError

    def interrupt(self):
        raise NotImplementedError

    def recover(self):
        pass

    def run(self, sql, params=(), limit_s=30.0):
        self._fired = False

        def fire():
            self._fired = True
            self.interrupt()

        timer = threading.Timer(limit_s, fire)
        timer.start()
        try:
            return self._execute(sql, tuple(params))
        except Exception as exc:  # noqa: BLE001
            self.recover()
            text = f"{type(exc).__name__}: {str(exc).strip().splitlines()[0][:200] if str(exc).strip() else ''}"
            low = text.lower()
            if self._fired or "statement timeout" in low:
                raise Stopped("time limit", text) from exc
            if "temp_file_limit" in low or "temporary file size" in low or "max_temp_directory_size" in low:
                raise Stopped("temporary disk limit", text) from exc
            if "out of memory" in low or "outofmemory" in low or "nomem" in low:
                raise Stopped("memory limit", text) from exc
            raise Stopped("error", text) from exc
        finally:
            timer.cancel()

    def timed(self, sql, params=(), limit_s=30.0):
        start = time.perf_counter()
        rows = self.run(sql, params, limit_s)
        return rows, (time.perf_counter() - start) * 1000


class Sqlite(Engine):
    name = "sqlite"

    def __init__(self):
        super().__init__()
        import apsw

        self.apsw = apsw
        self.c = apsw.Connection(":memory:")
        self.version = apsw.sqlitelibversion()
        self._execute(f"PRAGMA cache_size=-{256 * 1024}", ())
        self._execute(f"PRAGMA hard_heap_limit={3 * 1024**3}", ())

    def load(self, graph):
        for stmt in ("DROP TABLE IF EXISTS edge", "DROP TABLE IF EXISTS node",
                     "CREATE TABLE node(id INTEGER PRIMARY KEY)",
                     "CREATE TABLE edge(id INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL)"):
            self._execute(stmt, ())
        with self.c:
            self.c.executemany("INSERT INTO node VALUES (?)", [(i,) for i in range(graph.n)])
            self.c.executemany("INSERT INTO edge VALUES (?,?,?)", graph.edges)
        for stmt in ("CREATE INDEX edge_src ON edge(src, dst)", "CREATE INDEX edge_dst ON edge(dst, src)", "ANALYZE"):
            self._execute(stmt, ())

    def _execute(self, sql, params):
        return [tuple(r) for r in self.c.cursor().execute(sql, params)]

    def interrupt(self):
        self.c.interrupt()

    def vm_steps(self, sql, params=(), limit_s=30.0):
        """Rows and the number of SQLite virtual machine steps (a work count that ignores load)."""
        seen = {}

        def profile(event):
            status = event.get("stmt_status")
            if status:
                seen["steps"] = status["SQLITE_STMTSTATUS_VM_STEP"]

        self.c.trace_v2(self.apsw.SQLITE_TRACE_PROFILE, profile)
        try:
            rows = self.run(sql, params, limit_s)
        finally:
            self.c.trace_v2(0, None)
        return rows, seen.get("steps")


class Duck(Engine):
    name = "duckdb"

    def __init__(self):
        super().__init__()
        import duckdb

        self.c = duckdb.connect(":memory:", config={"threads": 4, "memory_limit": MEMORY})
        self.version = duckdb.__version__

    def load(self, graph):
        for stmt in ("DROP TABLE IF EXISTS edge", "DROP TABLE IF EXISTS node",
                     "CREATE TABLE node(id BIGINT PRIMARY KEY)",
                     "CREATE TABLE edge(id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL)"):
            self.c.execute(stmt)
        n = graph.n
        self.c.execute(f"INSERT INTO node SELECT range FROM range({n})")
        ids, srcs, dsts = (list(col) for col in zip(*graph.edges))
        self.c.execute("INSERT INTO edge SELECT unnest($1::BIGINT[]), unnest($2::BIGINT[]), unnest($3::BIGINT[])",
                       [ids, srcs, dsts])
        self.c.execute("CREATE INDEX edge_src ON edge(src)")
        self.c.execute("CREATE INDEX edge_dst ON edge(dst)")

    def _execute(self, sql, params):
        cur = self.c.execute(sql, list(params))
        return cur.fetchall()

    def interrupt(self):
        self.c.interrupt()


class Postgres(Engine):
    name = "postgres"

    def __init__(self):
        super().__init__()
        import psycopg

        self.c = psycopg.connect(os.environ.get("HDB37_PG", PG_DEFAULT), autocommit=True)
        self.version = self.c.execute("SHOW server_version").fetchone()[0].split()[0]

    def load(self, graph):
        for stmt in ("DROP TABLE IF EXISTS edge", "DROP TABLE IF EXISTS node",
                     "CREATE TABLE node(id BIGINT PRIMARY KEY)",
                     "CREATE TABLE edge(id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL)"):
            self.c.execute(stmt)
        with self.c.cursor().copy("COPY node FROM STDIN") as cp:
            for i in range(graph.n):
                cp.write_row((i,))
        with self.c.cursor().copy("COPY edge FROM STDIN") as cp:
            for row in graph.edges:
                cp.write_row(row)
        for stmt in ("CREATE INDEX edge_src ON edge(src, dst)", "CREATE INDEX edge_dst ON edge(dst, src)",
                     "VACUUM ANALYZE node", "VACUUM ANALYZE edge"):
            self.c.execute(stmt)

    @staticmethod
    def translate(sql):
        return sql.replace("%", "%%").replace("?", "%s")

    def run(self, sql, params=(), limit_s=30.0):
        self.c.execute(f"SET statement_timeout = {int(limit_s * 1000)}")
        # The client side timer is a second line of defence only.
        return super().run(sql, params, limit_s + 5)

    def _execute(self, sql, params):
        cur = self.c.execute(self.translate(sql), params) if params else self.c.execute(sql)
        return cur.fetchall() if cur.description else []

    def interrupt(self):
        self.c.cancel()


ENGINES = {"sqlite": Sqlite, "duckdb": Duck, "postgres": Postgres}


def open_engines(names=("sqlite", "duckdb", "postgres")):
    return [ENGINES[n]() for n in names]
