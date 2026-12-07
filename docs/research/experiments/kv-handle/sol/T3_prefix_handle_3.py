from kvhandle import kv

NAMESPACE = "agent1"

KEYS = [
    "user:",
    "user:1",
    "user:a%b",
    "user:~z",
    "user:\xff",
    "user:\U0010ffff",
    "user;1",
    "User:1",
    "user_1",
    "usr:1",
    "user9",
    "use",
    "a;b",
    "a;b1",
    "a;b%x",
    "a;b\U0010ffff",
    "a;c",
    "a:b",
    "a;",
]


def _decode_sorted(raw_keys):
    # Sort by UTF-8 bytes explicitly, then decode back to str.
    encoded = sorted(
        (k if isinstance(k, bytes) else k.encode("utf-8")) for k in raw_keys
    )
    return [k.decode("utf-8") for k in encoded]


def solve(connect):
    conn = connect()
    try:
        h = kv(conn, NAMESPACE)
        for key in KEYS:
            h.put(key, "x")
        user_keys = _decode_sorted(h.scan("user:"))
        a_keys = _decode_sorted(h.scan("a;b"))
        return [user_keys, a_keys]
    finally:
        close = getattr(conn, "close", None)
        if close is not None:
            close()
