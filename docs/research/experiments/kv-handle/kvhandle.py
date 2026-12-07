# Throwaway prototype of the `kv(namespace)` handle of humemdb#383. Not for merge.
"""Key-value handle over a HumemDB (SQLite) connection.

Keys and values are
`str` or `bytes`. A namespace is a plain string; handles with different namespaces
share one table and never see each other's keys.

    from kvhandle import kv
    h = kv(conn, "agent1")          # conn: a humemdb connection or a path
    h.put("user:7", "Ada")          # insert or replace
    h.get("user:7")                 # b'Ada'   (None if missing or expired)
    h.put("tok", "x", ttl=60)       # expires after 60 seconds
    h.scan("user:")                 # [b'user:7', ...] sorted, only live keys
    h.incr("hits")                  # atomic counter, returns the new int
    h.sweep()                       # physically delete expired keys, returns count
    h.delete("user:7")              # returns True if a live key was removed

Each thread should open its own connection and its own handle.
"""

import functools
import time

CALLS = []  # (method, error_class_name or None, error_text or None), read by the harness

_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, "
    "expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
)
_PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
    "DO UPDATE SET v=excluded.v, expires=excluded.expires"
)


def _rec(name):
    def deco(fn):
        def wrapper(*a, **kw):
            try:
                out = fn(*a, **kw)
            except Exception as e:  # noqa: BLE001
                CALLS.append((name, type(e).__name__, str(e)))
                raise
            CALLS.append((name, None, None))
            return out

        return functools.wraps(fn)(wrapper)

    return deco


def _b(x, what):
    if isinstance(x, bytes):
        return x
    if isinstance(x, str):
        return x.encode("utf-8")
    raise TypeError(
        f"{what} must be str or bytes, got {type(x).__name__}; convert it first, "
        f"for example {what}=str({what}) or json.dumps(...) for structured values"
    )


class KV:
    """Key-value handle for one namespace. Create it with `kv(conn, namespace)`."""

    def __init__(self, conn, namespace):
        if not isinstance(namespace, str) or not namespace:
            raise ValueError("namespace must be a non-empty str, for example kv(conn, 'agent1')")
        if isinstance(conn, str):
            import humemdb

            conn = humemdb.connect(conn)
        self._c = getattr(conn, "_raw", conn)
        self._ns = namespace
        self._c.execute(_SCHEMA)

    @_rec("get")
    def get(self, key):
        """Return the value of `key` as bytes, or None if the key is missing or expired."""
        r = self._c.execute(
            "SELECT v FROM kv WHERE ns=? AND k=? AND (expires IS NULL OR expires > ?)",
            (self._ns, _b(key, "key"), time.time()),
        ).fetchall()
        if not r:
            return None
        v = r[0][0]
        return v if isinstance(v, bytes) else str(v).encode()

    @_rec("put")
    def put(self, key, value, ttl=None):
        """Store `value` under `key`, replacing any old value and expiry.

        `ttl` is the lifetime in seconds (a positive number); None means never expires.
        """
        if ttl is not None:
            if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or ttl <= 0:
                raise ValueError(
                    f"ttl must be a positive number of seconds, got {ttl!r}; "
                    "omit ttl (or pass None) for a key that never expires"
                )
        exp = None if ttl is None else time.time() + ttl
        self._c.execute(_PUT, (self._ns, _b(key, "key"), _b(value, "value"), exp))

    @_rec("delete")
    def delete(self, key):
        """Delete `key`. Return True if a live key was removed, False if there was none."""
        now = time.time()
        r = self._c.execute(
            "DELETE FROM kv WHERE ns=? AND k=? AND (expires IS NULL OR expires > ?) RETURNING 1",
            (self._ns, _b(key, "key"), now),
        ).fetchall()
        self._c.execute("DELETE FROM kv WHERE ns=? AND k=?", (self._ns, _b(key, "key")))
        return bool(r)

    @_rec("scan")
    def scan(self, prefix=""):
        """Return the live keys that start with `prefix`, as a sorted list of bytes.

        The prefix is matched literally (no wildcards). `scan("")` lists every live key
        of the namespace.
        """
        p = _b(prefix, "prefix")
        now = time.time()
        sql = "SELECT k FROM kv WHERE ns=? AND k>=? "
        args = [self._ns, p]
        q = bytearray(p)
        while q and q[-1] == 0xFF:
            q.pop()
        if q:
            q[-1] += 1
            sql += "AND k<? "
            args.append(bytes(q))
        sql += "AND (expires IS NULL OR expires > ?) ORDER BY k"
        args.append(now)
        return [bytes(r[0]) if not isinstance(r[0], str) else r[0].encode()
                for r in self._c.execute(sql, args).fetchall()]

    @_rec("sweep")
    def sweep(self):
        """Physically delete the expired keys of this namespace. Return how many."""
        r = self._c.execute(
            "DELETE FROM kv WHERE ns=? AND expires IS NOT NULL AND expires <= ? RETURNING 1",
            (self._ns, time.time()),
        ).fetchall()
        return len(r)

    @_rec("incr")
    def incr(self, key, by=1):
        """Add `by` (default 1) to the integer at `key` and return the new value.

        A missing or expired key counts as 0. The update is atomic, also across threads
        and connections. If the value at `key` is not an integer, raise ValueError.
        """
        if isinstance(by, bool) or not isinstance(by, int):
            raise TypeError(f"by must be an int, got {type(by).__name__}; pass an int such as by=1")
        k = _b(key, "key")
        now = time.time()
        try:
            r = self._c.execute(
                "INSERT INTO kv VALUES (?,?,?,NULL) ON CONFLICT (ns,k) DO UPDATE SET "
                "v = CASE WHEN expires IS NOT NULL AND expires <= ? THEN excluded.v "
                "WHEN CAST(CAST(CAST(kv.v AS INTEGER) AS TEXT) AS BLOB) = CAST(kv.v AS BLOB) "
                "THEN CAST(kv.v AS INTEGER) + excluded.v ELSE abs(-9223372036854775807-1) END, "
                "expires = CASE WHEN expires IS NOT NULL AND expires <= ? THEN NULL ELSE expires END "
                "RETURNING v",
                (self._ns, k, by, now, now),
            ).fetchall()
        except Exception as e:
            raise ValueError(
                f"incr failed on key {key!r}: {e}; if the value is not an integer, "
                "delete the key or put an integer string first"
            ) from e
        return int(r[0][0])


def kv(conn, namespace):
    """Open the handle of `namespace` on `conn` (a humemdb connection or a database path)."""
    CALLS.append(("kv", None, None))
    return KV(conn, namespace)
