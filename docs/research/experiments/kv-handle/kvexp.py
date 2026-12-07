"""Harness for the humemdb#383 agent-task measurement: tasks, checkers, runner.

Usage (from this directory, run with humemdb==0.2.0 installed):
  python kvexp.py briefs RUNDIR     write one brief per (task, arm)
  python kvexp.py runall RUNDIR     run every solution file in RUNDIR/sol, append to RUNDIR/results.jsonl
The task texts and checkers were written by the same author as the handle.
"""
import ast, json, os, sys, subprocess, tempfile, threading, time, importlib.util, shutil, inspect

HERE = os.path.dirname(os.path.abspath(__file__))
NS = "agent1"

KEYS3 = ["user:", "user:1", "user:a%b", "user:~z", "user:ÿ", "user:\U0010ffff", "user;1",
         "User:1", "user_1", "usr:1", "user9", "use", "a;b", "a;b1", "a;b%x", "a;b\U0010ffff",
         "a;c", "a:b", "a;"]


def _ub(s):
    return s.encode("utf-8")


def _exp_scan(keys, prefix):
    return sorted([k for k in keys if k.startswith(prefix)], key=_ub)


TASK_TEXT = {
    "T1_session": (
        f"In namespace '{NS}', store the key 'session:42' with the value '{{\"cart\":3}}' and the key "
        "'session:43' with the value '{\"cart\":1}'. Then read back 'session:42' and read the key "
        "'session:99' (which was never stored). Return the list [value of session:42, value of session:99]; "
        "use Python None for a missing key."
    ),
    "T2_upsert": (
        f"In namespace '{NS}', store the key 'user:7' with the value 'Ada', then store the same key "
        "'user:7' again with the value 'Ada L.' (the second write must replace the first, leaving one row). "
        "Then read 'user:7' and a key 'user:9' that was never stored. Return [value of user:7, value of user:9]; "
        "use Python None for a missing key."
    ),
    "T3_prefix": (
        f"In namespace '{NS}', store every key of this list, each with the value 'x': {ascii(KEYS3)}. "
        "Then list all keys that start with the prefix 'user:' and, separately, all keys that start with the "
        "prefix 'a;b'. The match is literal and case-sensitive (no wildcards: a key like 'user_1' or "
        "'User:1' does not match 'user:'). A key equal to the prefix itself counts as a match. Each list is "
        "in ascending order of the UTF-8 bytes of the key. Return [keys for 'user:', keys for 'a;b'] as two "
        "lists of str."
    ),
    "T4_expiry": (
        f"In namespace '{NS}', store the key 'tok:1' with the value 'abc' so that it expires 2 seconds "
        "after it is stored, and store the key 'tok:2' with the value 'keep' with no expiry. Read 'tok:1' "
        "at once (it must be there). Then wait 3 seconds (time.sleep(3)), read 'tok:1' again (it must now "
        "read as missing, None), and list the keys of the namespace that are still alive, in ascending "
        "order. Finally make sure the expired data is physically removed from the database. Return "
        "[first read of tok:1, second read of tok:1, list of live keys]."
    ),
    "T5_counter": (
        f"In namespace '{NS}', keep a counter under the key 'hits'. Start two threads. Each thread opens its "
        "own connection with connect() and increments the counter by one, 100 times, so that no increment is "
        "lost even though the two threads write at the same time. Wait for both threads to finish. Return the "
        "final value of the counter as a Python int (the expected value is 200)."
    ),
    "T6_namespace": (
        "Store the keys 'k1' and 'k2' in namespace 'a' (values 'v1' and 'v2'), and the key 'k1' in namespace "
        "'b' (value 'v3'). Then delete everything in namespace 'a' and nothing in namespace 'b'. Return "
        "[sorted list of keys still present in namespace 'a', sorted list of keys still present in "
        "namespace 'b']."
    ),
}
TASKS = list(TASK_TEXT)


def norm(x):
    if isinstance(x, (bytes, bytearray, memoryview)):
        return bytes(x).decode("utf-8", "surrogateescape")
    if isinstance(x, (list, tuple)):
        return [norm(i) for i in x]
    return x


def phys(path, sql, args=()):
    import humemdb
    c = humemdb.connect(path)
    return c.execute(sql, args).fetchall()


def check(task, res, path):
    """Return (ok, detail). No human judgement: exact comparison with the expected value."""
    try:
        r = norm(res)
        if task == "T1_session":
            return (r == ['{"cart":3}', None]), f"got {r!r}"
        if task == "T2_upsert":
            n = phys(path, "SELECT count(*) FROM kv WHERE ns=?", (NS,))[0][0]
            return (r == ["Ada L.", None] and n == 1), f"got {r!r}, rows {n}"
        if task == "T3_prefix":
            e = [_exp_scan(KEYS3, "user:"), _exp_scan(KEYS3, "a;b")]
            ok = r == e
            det = []
            if isinstance(r, list) and len(r) == 2:
                for i, nm in enumerate(["user:", "a;b"]):
                    det.append(f"{nm} " + ("ok" if r[i] == e[i] else f"WRONG missing={[k for k in e[i] if k not in r[i]]!r} extra={[k for k in r[i] if k not in e[i]]!r}"))
            return ok, "; ".join(det) or f"got {r!r}"
        if task == "T4_expiry":
            n = phys(path, "SELECT count(*) FROM kv WHERE ns=?", (NS,))[0][0]
            return (r == ["abc", None, ["tok:2"]] and n == 1), f"got {r!r}, rows left {n}"
        if task == "T5_counter":
            v = r
            if isinstance(v, str):
                v = int(v)
            return (isinstance(v, int) and not isinstance(v, bool) and v == 200), f"got {r!r}"
        if task == "T6_namespace":
            na = phys(path, "SELECT count(*) FROM kv WHERE ns='a'")[0][0]
            nb = phys(path, "SELECT count(*) FROM kv WHERE ns='b'")[0][0]
            return (r == [[], ["k1"]] and na == 0 and nb == 1), f"got {r!r}, rows a={na} b={nb}"
    except Exception as e:  # noqa: BLE001
        return False, f"checker error {type(e).__name__}: {e} (result {res!r})"
    return False, "unknown task"


# ---- briefs -----------------------------------------------------------------

SQL_DOC = '''HumemDB key-value convention (documentation)

HumemDB is an embedded database built on SQLite. A key-value store needs no new API: it is a
convention of one table, used with plain SQL. A `WITHOUT ROWID` table with a composite primary key
gives get, upsert, expiry and prefix scan in plain SQL (SQLite 3.53.1; the output below is from a real run):

    CREATE TABLE kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,
                     PRIMARY KEY (ns, k)) WITHOUT ROWID
    put = "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"

`ns` is the namespace, `k` the key, `v` the value, `expires` a Unix time in seconds (or NULL for no expiry).

    Call                                        Result
    get user:7 after two puts                   b'{"name":"Ada L."}' (the second put replaced the first)
    get user:9, expired one second ago          None
    scan prefix user:                           [b'user:7', b'user:9']
    plan of get                                 SEARCH kv USING PRIMARY KEY (ns=? AND k=?)

Missing without an API: an expiry sweep (a delete of expired rows), atomic counters (an upsert with
`v = v + 1` on an integer column), and a key listing call. All are plain SQL.
'''

SQL_CONN = ("The connection object `c` you get from `connect()` is a HumemDB connection (Python DB-API style): "
            "`c.execute(sql, params)` takes `?` placeholders and returns a cursor with `.fetchall()`; every "
            "`execute` commits on its own (autocommit).")
HANDLE_CONN = ("The connection object you get from `connect()` is a HumemDB connection. Use the handle documented "
               "above; import it with `from kvhandle import kv`.")

PREAMBLE = '''You are writing a small Python function for an agent-memory application. Read this whole brief.

{doc}

{conn}

TASK
{task}

CONTRACT
- Write a Python file that defines `solve(connect)`. `connect()` returns a new connection to the
  database (an empty database file; call it again for a second connection, for example one per thread).
  `solve` must return the value the task asks for. Standard library imports are allowed. Do not use any
  other library, and do not open files yourself.
- The file must contain only code (comments are fine). Do not run, test or search anything, and do not
  read any file other than this brief. Use the Write tool exactly once, to save the file at the path given
  in your instruction, and then reply with the single word: done.
'''


def handle_doc():
    sys.path.insert(0, HERE)
    import kvhandle
    parts = [inspect.getdoc(kvhandle).strip(), "", "kv(conn, namespace): " + inspect.getdoc(kvhandle.kv)]
    parts += ["", "class KV: " + inspect.getdoc(kvhandle.KV)]
    for n in ["get", "put", "delete", "scan", "sweep", "incr"]:
        f = getattr(kvhandle.KV, n)
        parts += ["", f"KV.{n}{inspect.signature(f)}".replace("(self, ", "(").replace("(self)", "()") + ":", "    " + inspect.getdoc(f).replace("\n", "\n    ")]
    return "Key-value handle `kv(namespace)` (documentation)\n\n" + "\n".join(parts) + "\n"


def make_briefs(rundir):
    d = os.path.join(rundir, "briefs")
    os.makedirs(d, exist_ok=True)
    for t in TASKS:
        for arm, doc, conn in [("sql", SQL_DOC, SQL_CONN), ("handle", handle_doc(), HANDLE_CONN)]:
            open(os.path.join(d, f"{t}_{arm}.txt"), "w").write(PREAMBLE.format(doc=doc, conn=conn, task=TASK_TEXT[t]))


# ---- child ------------------------------------------------------------------

class CountingConn:
    STMTS = []
    ERRS = []
    LOCK = threading.Lock()

    def __init__(self, raw):
        self._raw = raw

    def _wrap(self, name):
        fn = getattr(self._raw, name)

        def call(*a, **kw):
            with CountingConn.LOCK:
                CountingConn.STMTS.append(name)
            try:
                return fn(*a, **kw)
            except Exception as e:  # noqa: BLE001
                with CountingConn.LOCK:
                    CountingConn.ERRS.append(("sql", type(e).__name__, str(e)))
                raise
        return call

    def execute(self, *a, **kw):
        return self._wrap("execute")(*a, **kw)

    def executemany(self, *a, **kw):
        return self._wrap("executemany")(*a, **kw)

    def executescript(self, *a, **kw):
        return self._wrap("executescript")(*a, **kw)

    def __getattr__(self, n):
        return getattr(self._raw, n)


def child(task, arm, solfile):
    import humemdb
    if arm == "handle":
        sys.path.insert(0, HERE)
    tmp = tempfile.mkdtemp(prefix="kvrun_", dir=os.environ.get("KVTMP"))
    path = os.path.join(tmp, "kv.db")
    errs = []
    thr = []
    threading.excepthook = lambda a: thr.append(("thread", a.exc_type.__name__, str(a.exc_value)))
    res = None
    exc = None
    t0 = time.time()
    try:
        spec = importlib.util.spec_from_file_location("solution", solfile)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        res = mod.solve(lambda: CountingConn(humemdb.connect(path)))
    except BaseException as e:  # noqa: BLE001
        exc = ("uncaught", type(e).__name__, str(e))
    dt = time.time() - t0
    calls = []
    if arm == "handle" and "kvhandle" in sys.modules:
        calls = list(sys.modules["kvhandle"].CALLS)
    errs = list(CountingConn.ERRS) + [("handle", c[1], c[2]) for c in calls if c[1]] + thr + ([exc] if exc else [])
    ok, det = check(task, res, path) if not exc else (False, "solve raised")
    ops = len(CountingConn.STMTS) + len(calls)
    out = dict(task=task, arm=arm, sol=os.path.basename(solfile), ok=bool(ok), detail=det, ops=ops,
               sql_stmts=len(CountingConn.STMTS), handle_calls=len(calls), errors=errs, seconds=round(dt, 2))
    print("RESULT:" + json.dumps(out, default=repr))
    shutil.rmtree(tmp, ignore_errors=True)


def runall(rundir, only=None):
    sol = os.path.join(rundir, "sol")
    out = os.path.join(rundir, "results.jsonl")
    done = set()
    if os.path.exists(out):
        done = {json.loads(l)["sol"] for l in open(out)}
    for f in sorted(os.listdir(sol)):
        if not f.endswith(".py") or f in done or (only and only not in f):
            continue
        base = f[:-3].split("_")
        task = "_".join(base[:2]); arm = base[2]; rep = base[3]
        try:
            p = subprocess.run([sys.executable, os.path.abspath(__file__), "child", task, arm, os.path.join(sol, f)],
                               capture_output=True, text=True, timeout=90)
            line = [l for l in p.stdout.splitlines() if l.startswith("RESULT:")]
            if line:
                r = json.loads(line[-1][7:])
            else:
                r = dict(task=task, arm=arm, sol=f, ok=False, detail="no result", ops=0, sql_stmts=0, handle_calls=0,
                         errors=[("harness", "Crash", p.stderr[-300:])], seconds=0)
        except subprocess.TimeoutExpired:
            r = dict(task=task, arm=arm, sol=f, ok=False, detail="timeout 90 s", ops=0, sql_stmts=0, handle_calls=0,
                     errors=[("harness", "Timeout", "90 s")], seconds=90)
        r["rep"] = int(rep)
        open(out, "a").write(json.dumps(r) + "\n")
        print(f, r["ok"], r["ops"], len(r["errors"]), flush=True)


if __name__ == "__main__":
    c = sys.argv[1]
    if c == "briefs":
        make_briefs(sys.argv[2])
    elif c == "runall":
        runall(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else None)
    elif c == "child":
        child(*sys.argv[2:5])
