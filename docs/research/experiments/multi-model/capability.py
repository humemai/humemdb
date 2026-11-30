"""Small checks of what SQLite gives, for docs/research/multi-model-demand.md.

    uv run --no-project python -I docs/research/experiments/multi-model/capability.py WORKDIR [section ...]

Sections: build, fts_cjk, fts_scale, geo, timeseries, json, kv, hybrid (default: all).
Only the standard library and the SQLite that Python carries are used. Nothing is
downloaded. Files are written to WORKDIR and removed at the end. Output goes to stdout.
Synthetic data: the figures show the shape of the cost, not what a real corpus gives.
"""

import json
import math
import os
import pathlib
import random
import sqlite3
import statistics
import struct
import sys
import time
import zlib

WORK = pathlib.Path(sys.argv[1])
SECTIONS = sys.argv[2:] or ["build", "fts_cjk", "fts_scale", "geo", "timeseries", "json", "kv", "hybrid"]
random.seed(20261130)


def say(*parts):
    print(*parts, flush=True)


def connect(name, sync="OFF"):
    path = WORK / name
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(str(path) + suffix)
        except FileNotFoundError:
            pass
    db = sqlite3.connect(path, isolation_level=None)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute(f"PRAGMA synchronous={sync}")
    return db


def median_ms(fn, runs=5):
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        fn()
        times.append((time.perf_counter() - start) * 1000)
    return round(statistics.median(times), 2)


def size_mb(db_name):
    path = WORK / db_name
    return round(os.path.getsize(path) / 1e6, 1)


def build():
    db = sqlite3.connect(":memory:")
    say("## build")
    say("python", sys.version.split()[0], "sqlite", sqlite3.sqlite_version)
    options = [row[0] for row in db.execute("PRAGMA compile_options")]
    for name in ("ENABLE_FTS5", "ENABLE_RTREE", "ENABLE_GEOPOLY", "ENABLE_MATH_FUNCTIONS", "ENABLE_PERCENTILE", "ENABLE_STAT4", "ENABLE_DBSTAT_VTAB"):
        say(name, name in options)
    probes = {
        "json_extract": "select json_extract('{\"a\":1}','$.a')",
        "jsonb": "select typeof(jsonb('{\"a\":1}'))",
        "timediff": "select timediff('2026-11-30 12:00:00','2026-11-30 11:00:00')",
        "unixepoch subsec": "select unixepoch('2026-11-30 12:00:00.250','subsec')",
        "generate_series": "select count(*) from generate_series(1,3)",
        "median": "select median(x) from (select 1 x union select 3)",
        "sin": "select sin(1.0)",
    }
    for name, sql in probes.items():
        try:
            say(name, "->", db.execute(sql).fetchone())
        except sqlite3.Error as exc:
            say(name, "-> error:", exc)
    for module in ("fts5", "rtree", "geopoly"):
        try:
            db.execute(f"create virtual table probe_{module} using {module}(a)" if module != "rtree" else "create virtual table probe_rtree using rtree(id,a,b)")
            say("module", module, "present")
        except sqlite3.Error as exc:
            say("module", module, "absent:", exc)
    try:
        db.enable_load_extension(True)
        say("load_extension: allowed by this Python")
    except (AttributeError, sqlite3.Error) as exc:
        say("load_extension: not available in this Python:", exc)


def fts_cjk():
    say("## fts_cjk")
    docs = [
        ("zh", "我喜欢在北京工作"),
        ("zh", "数据库是一种存储数据的系统"),
        ("zh", "北京大学位于北京市海淀区"),
        ("ko", "서울에서 일하는 개발자"),
        ("ko", "서울은 대한민국의 수도입니다"),
        ("ko", "데이터베이스는 데이터를 저장하는 시스템입니다"),
        ("ko", "메모리 시스템을 만들고 있습니다"),
        ("ja", "東京で働くエンジニア"),
        ("ja", "データベースはデータを保存するシステムです"),
        ("en", "The running dogs were jumping over fences"),
        ("en", "A database stores data and indexes the data"),
        ("en", "Memory systems store facts about users"),
    ]
    tokenizers = {
        "unicode61": "unicode61",
        "porter": "porter unicode61",
        "trigram": "trigram",
        "ascii": "ascii",
    }
    queries = [
        ("zh", "北京", "2-character Chinese word inside a sentence"),
        ("zh", "北京*", "same, as a prefix query"),
        ("zh", "数据库", "3-character Chinese word"),
        ("ko", "서울", "2-syllable Korean noun with particles attached in the text"),
        ("ko", "서울*", "same, as a prefix query"),
        ("ko", "데이터베이스", "6-syllable Korean noun"),
        ("ko", "데이터", "3-syllable prefix of a longer word"),
        ("ja", "東京", "2-character Japanese word"),
        ("en", "run", "English stem"),
        ("en", "data", "English word, twice in one document"),
        ("en", '"memory systems"', "English phrase"),
    ]
    for tok_name, tok in tokenizers.items():
        db = sqlite3.connect(":memory:")
        db.execute(f"create virtual table t using fts5(body, tokenize='{tok}')")
        db.executemany("insert into t(body) values (?)", [(d[1],) for d in docs])
        for lang, q, note in queries:
            try:
                hits = db.execute("select count(*) from t where t match ?", (q,)).fetchone()[0]
            except sqlite3.Error as exc:
                hits = f"error {exc}"
            expected = sum(1 for d in docs if d[0] == lang and q.strip('"*') in d[1]) if lang != "en" else None
            say(f"tokenizer={tok_name:9s} query={q!r:18s} hits={hits} (substring in text: {expected}) # {note}")
        if tok_name == "trigram":
            for q in ("%北京%", "%서울%"):
                hits = db.execute("select count(*) from t where body like ?", (q,)).fetchone()[0]
                plan = " | ".join(r[3] for r in db.execute("explain query plan select count(*) from t where body like ?", (q,)))
                say(f"tokenizer=trigram LIKE {q!r} hits={hits} plan: {plan}")
    # what unicode61 makes of the Chinese text
    db = sqlite3.connect(":memory:")
    db.execute("create virtual table t using fts5(body, tokenize='unicode61')")
    db.execute("create virtual table v using fts5vocab(t, 'row')")
    db.executemany("insert into t(body) values (?)", [(d[1],) for d in docs if d[0] in ("zh", "ko")])
    say("unicode61 tokens for zh and ko docs:", [r[0] for r in db.execute("select term from v order by term")])


def zipf_cum(vocab):
    total = 0.0
    cum = []
    for rank in range(1, vocab + 1):
        total += 1.0 / rank
        cum.append(total)
    return cum


def fts_scale():
    say("## fts_scale (synthetic Zipf text, 100000-word vocabulary, 40 words per document)")
    vocab = 100_000
    words = [f"w{i}" for i in range(1, vocab + 1)]
    cum = zipf_cum(vocab)
    db = connect("fts.db")
    db.execute("create virtual table t using fts5(body)")
    tri = connect("fts_tri.db")
    tri.execute("create virtual table t using fts5(body, tokenize='trigram')")

    def load(conn, start, stop, keep=None):
        conn.execute("begin")
        rows = []
        for i in range(start, stop):
            rows.append((" ".join(random.choices(words, cum_weights=cum, k=40)),))
            if len(rows) == 20_000:
                conn.executemany("insert into t(body) values (?)", rows)
                if keep is not None:
                    keep.extend(rows)
                rows = []
        if rows:
            conn.executemany("insert into t(body) values (?)", rows)
        conn.execute("commit")

    def queries(conn, label):
        cases = [
            ("rare term (rank 90000)", "w90000"),
            ("rank-5000 term", "w5000"),
            ("rank-100 term", "w100"),
            ("rank-1 term (in most documents)", "w1"),
            ("AND of ranks 50 and 60", "w50 AND w60"),
            ("phrase of ranks 3 and 4", '"w3 w4"'),
            ("prefix w12*", "w12*"),
        ]
        for name, q in cases:
            sql = "select rowid from t where t match ? order by rank limit 10"
            count = conn.execute("select count(*) from t where t match ?", (q,)).fetchone()[0]
            ms = median_ms(lambda: conn.execute(sql, (q,)).fetchall(), 3)
            say(f"{label} docs={n_docs[0]:>9,} {name:36s} matches={count:>9,} top10 by rank: {ms:>9} ms")

    n_docs = [0]
    for target in (100_000, 1_000_000):
        start = time.perf_counter()
        load(db, n_docs[0], target)
        took = time.perf_counter() - start
        n_docs[0] = target
        say(f"load to {target:,} docs: {took:.1f} s; db {size_mb('fts.db')} MB (WAL included after checkpoint below)")
        db.execute("pragma wal_checkpoint(truncate)")
        say(f"  file after checkpoint: {size_mb('fts.db')} MB")
        queries(db, "unicode61")
        if target == 100_000:
            # the same text in a trigram index, for size and speed
            rows = [(r[0],) for r in db.execute("select body from t limit 100000")]
            start = time.perf_counter()
            tri.execute("begin")
            tri.executemany("insert into t(body) values (?)", rows)
            tri.execute("commit")
            tri.execute("pragma wal_checkpoint(truncate)")
            say(f"trigram index of the same 100,000 docs: {time.perf_counter() - start:.1f} s, {size_mb('fts_tri.db')} MB (unicode61: see above)")
            for name, q in (("trigram substring 'w5000'", "w5000"), ("trigram substring 'w1 w2'", "w1 w2")):
                ms = median_ms(lambda: tri.execute("select rowid from t where t match ? order by rank limit 10", (q,)).fetchall(), 3)
                say(f"trigram docs=100,000 {name}: {ms} ms")
    # optimize cost
    start = time.perf_counter()
    db.execute("insert into t(t) values('optimize')")
    say(f"optimize at 1,000,000 docs: {time.perf_counter() - start:.1f} s")
    db.execute("pragma wal_checkpoint(truncate)")
    say(f"file after optimize: {size_mb('fts.db')} MB")
    queries(db, "unicode61+opt")
    for name in ("fts.db", "fts_tri.db"):
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(str(WORK / name) + suffix)
            except FileNotFoundError:
                pass


def geo():
    say("## geo")
    db = connect("geo.db")
    db.execute("create table pts(id integer primary key, lat real, lon real)")
    db.execute("create index pts_lat_lon on pts(lat, lon)")
    db.execute("create virtual table rt using rtree(id, minlon, maxlon, minlat, maxlat)")
    n = 1_000_000
    # clustered like cities: 200 centres, normal spread of 0.5 degrees
    centres = [(random.uniform(-60, 70), random.uniform(-170, 170)) for _ in range(200)]
    rows = []
    for i in range(1, n + 1):
        clat, clon = random.choice(centres)
        rows.append((i, clat + random.gauss(0, 0.5), clon + random.gauss(0, 0.5)))
    start = time.perf_counter()
    db.execute("begin")
    db.executemany("insert into pts values (?,?,?)", rows)
    t_plain = time.perf_counter() - start
    start = time.perf_counter()
    db.executemany("insert into rt values (?,?,?,?,?)", [(i, lo, lo, la, la) for i, la, lo in rows])
    t_rt = time.perf_counter() - start
    db.execute("commit")
    db.execute("pragma wal_checkpoint(truncate)")
    say(f"load 1,000,000 points: table+index {t_plain:.1f} s, rtree {t_rt:.1f} s; file {size_mb('geo.db')} MB")
    sizes = {r[0]: r[1] for r in db.execute("select name, sum(pgsize) from dbstat where name in ('pts','pts_lat_lon') or name like 'rt_%' group by name")}
    say("bytes by object:", {k: v for k, v in sizes.items()})
    q_rt = "select count(*) from rt where minlat>=? and maxlat<=? and minlon>=? and maxlon<=?"
    q_idx = "select count(*) from pts where lat between ? and ? and lon between ? and ?"
    say("plans:", " | ".join(r[3] for r in db.execute("explain query plan " + q_rt, (0, 1, 0, 1))), "||", " | ".join(r[3] for r in db.execute("explain query plan " + q_idx, (0, 1, 0, 1))))
    for half in (0.05, 0.5, 2.0):
        boxes = []
        for clat, clon in centres[:100]:
            boxes.append((clat - half, clat + half, clon - half * 1.4, clon + half * 1.4))
        for label, sql in (("rtree", q_rt), ("b-tree on (lat, lon)", q_idx)):
            counts = [db.execute(sql, b).fetchone()[0] for b in boxes]
            start = time.perf_counter()
            for _ in range(3):
                for b in boxes:
                    db.execute(sql, b).fetchall()
            per = (time.perf_counter() - start) / (3 * len(boxes)) * 1e6
            say(f"box of +-{half} degrees around 100 city centres, {label}: {per:,.0f} microseconds per query, {statistics.mean(counts):,.0f} points per box on average")
    sparse = [(-89.0 + i * 0.01, -88.9 + i * 0.01, 0.0, 0.1) for i in range(100)]
    for label, sql in (("rtree", q_rt), ("b-tree on (lat, lon)", q_idx)):
        start = time.perf_counter()
        for b in sparse:
            db.execute(sql, b).fetchall()
        say(f"empty boxes near the south pole, {label}: {(time.perf_counter() - start) / len(sparse) * 1e6:,.0f} microseconds per query")
    clat, clon = centres[0]
    # radius query with a distance function (needs SQL math functions)
    try:
        dist = ("select count(*) from rt join pts using(id) where minlat>=? and maxlat<=? and minlon>=? and maxlon<=? "
                "and 6371.0*2*asin(sqrt(pow(sin(radians(lat-?)/2),2)+cos(radians(?))*cos(radians(lat))*pow(sin(radians(lon-?)/2),2)))<=?")
        args = (clat - 0.1, clat + 0.1, clon - 0.15, clon + 0.15, clat, clat, clon, 10.0)
        got = db.execute(dist, args).fetchone()[0]
        say(f"10 km radius via bounding box and haversine in SQL: {got} matches,", median_ms(lambda: db.execute(dist, args).fetchall(), 20), "ms (needs SQLite math functions)")
    except sqlite3.Error as exc:
        say("haversine in SQL failed:", exc)
    # float32 rounding of R*Tree coordinates
    db.execute("create virtual table rr using rtree(id, x0, x1, y0, y1)")
    db.execute("insert into rr values (1, 4.895168123456, 4.895168123456, 52.370216123456, 52.370216123456)")
    say("rtree stores 4.895168123456 as", db.execute("select x0, x1 from rr").fetchone(), "and 52.370216123456 as", db.execute("select y0, y1 from rr").fetchone())
    # Geopoly
    try:
        db.execute("create virtual table gp using geopoly(name)")
        db.execute("begin")
        polys = []
        for i in range(100_000):
            x, y = random.uniform(0, 1000), random.uniform(0, 1000)
            polys.append((f"p{i}", f"[[{x},{y}],[{x+5},{y}],[{x+5},{y+5}],[{x},{y+5}],[{x},{y}]]"))
        db.executemany("insert into gp(name, _shape) values (?,?)", polys)
        db.execute("commit")
        probe = "[[100,100],[140,100],[140,140],[100,140],[100,100]]"
        n_ov = db.execute("select count(*) from gp where geopoly_overlap(_shape, ?)", (probe,)).fetchone()[0]
        say(f"geopoly: 100,000 squares, overlap query matches {n_ov},", median_ms(lambda: db.execute("select count(*) from gp where geopoly_overlap(_shape, ?)", (probe,)).fetchall(), 10), "ms")
        say("geopoly plan:", " | ".join(r[3] for r in db.execute("explain query plan select count(*) from gp where geopoly_overlap(_shape, ?)", (probe,))))
    except sqlite3.Error as exc:
        say("geopoly failed:", exc)
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(str(WORK / "geo.db") + suffix)
        except FileNotFoundError:
            pass


def timeseries():
    say("## timeseries (1,000,000 points: 100 series x 10,000 points, one point per 10 s)")
    n_series, per = 100, 10_000
    t0 = 1_767_225_600  # 2026-01-01 00:00:00 UTC
    rows = []
    for s in range(n_series):
        v = 20.0
        for k in range(per):
            v += random.gauss(0, 0.05)
            rows.append((s, t0 + 10 * k, round(v, 2)))
    layouts = {
        "rowid table + index(series, ts)": ("create table m(series integer, ts integer, v real)", "create index m_i on m(series, ts)"),
        "WITHOUT ROWID, primary key (series, ts)": ("create table m(series integer, ts integer, v real, primary key(series, ts)) without rowid", None),
        "STRICT WITHOUT ROWID": ("create table m(series integer, ts integer, v real, primary key(series, ts)) strict, without rowid", None),
    }
    for name, (ddl, idx) in layouts.items():
        db = connect("ts.db")
        db.execute(ddl)
        if idx:
            db.execute(idx)
        start = time.perf_counter()
        db.execute("begin")
        db.executemany("insert into m values (?,?,?)", rows)
        db.execute("commit")
        took = time.perf_counter() - start
        db.execute("pragma wal_checkpoint(truncate)")
        mb = size_mb("ts.db")
        say(f"{name}: load {took:.1f} s, file {mb} MB, {mb * 1e6 / len(rows):.1f} bytes per point")
    # chunked, compressed copy of the same points (application-level compression, one row per series per hour)
    start = time.perf_counter()
    db = connect("ts_chunk.db")
    db.execute("create table c(series integer, hour integer, payload blob, primary key(series, hour)) without rowid")
    db.execute("begin")
    by_series = {}
    for s, ts, v in rows:
        by_series.setdefault(s, []).append((ts, int(round(v * 100))))
    raw_bytes = 0
    for s, pts in by_series.items():
        for i in range(0, len(pts), 360):
            chunk = pts[i:i + 360]
            vals = [c[1] for c in chunk]
            deltas = [vals[0]] + [vals[j] - vals[j - 1] for j in range(1, len(vals))]
            blob = zlib.compress(struct.pack(f"<{len(deltas)}i", *deltas), 6)
            raw_bytes += 4 * len(deltas)
            db.execute("insert into c values (?,?,?)", (s, chunk[0][0], blob))
    db.execute("commit")
    db.execute("pragma wal_checkpoint(truncate)")
    mb = size_mb("ts_chunk.db")
    say(f"hourly chunks, delta-coded int32 values then zlib: file {mb} MB, {mb * 1e6 / len(rows):.2f} bytes per point (timestamps implied by position; 0.01 resolution), {time.perf_counter() - start:.1f} s")
    os.remove(WORK / "ts_chunk.db")
    for suffix in ("-wal", "-shm"):
        try:
            os.remove(str(WORK / "ts_chunk.db") + suffix)
        except FileNotFoundError:
            pass
    # queries on the WITHOUT ROWID layout
    db = connect("ts.db")
    db.execute("create table m(series integer, ts integer, v real, primary key(series, ts)) without rowid")
    db.execute("begin")
    db.executemany("insert into m values (?,?,?)", rows)
    db.execute("commit")
    day = (3, t0 + 20_000, t0 + 20_000 + 3600 * 6)
    q = "select ts / 300 * 300 as b, avg(v), min(v), max(v) from m where series=? and ts>=? and ts<? group by b"
    say("5-minute buckets of one series over 6 hours:", median_ms(lambda: db.execute(q, day).fetchall(), 20), "ms,", len(db.execute(q, day).fetchall()), "buckets")
    qa = "select series, ts / 300 * 300 as b, avg(v) from m group by series, b"
    say("5-minute buckets of all 1,000,000 points:", median_ms(lambda: db.execute(qa).fetchall(), 3), "ms")
    qs = "select series, strftime('%Y-%m-%d %H:%M', ts, 'unixepoch'), avg(v) from m group by 1, 2"
    qi = "select series, ts / 60 * 60, avg(v) from m group by 1, 2"
    say("1-minute buckets with strftime:", median_ms(lambda: db.execute(qs).fetchall(), 3), "ms; with integer division:", median_ms(lambda: db.execute(qi).fetchall(), 3), "ms")
    ql = "select series, max(ts), v from m group by series"
    say("latest point of each of 100 series:", median_ms(lambda: db.execute(ql).fetchall(), 5), "ms; plan:", " | ".join(r[3] for r in db.execute("explain query plan " + ql)))
    # as-of join: 100,000 probe events against 1,000,000 points
    db.execute("create table ev(id integer primary key, series integer, ts integer)")
    probes = [(i, random.randrange(n_series), t0 + random.randrange(10 * per)) for i in range(100_000)]
    db.executemany("insert into ev values (?,?,?)", probes)
    asof = ("select e.id, (select v from m where m.series=e.series and m.ts<=e.ts order by m.ts desc limit 1) from ev e")
    say("as-of join, 100,000 events against 1,000,000 points, correlated subquery:", median_ms(lambda: db.execute(asof).fetchall(), 3), "ms; plan:", " | ".join(r[3] for r in db.execute("explain query plan " + asof)))
    win = "select series, ts, avg(v) over (partition by series order by ts range between 300 preceding and current row) from m"
    say("moving average over 300 s, window function over 1,000,000 rows:", median_ms(lambda: db.execute(win).fetchall(), 1), "ms")
    try:
        qp = "select series, median(v) from m group by series"
        say("median per series (percentile function in this build):", median_ms(lambda: db.execute(qp).fetchall(), 3), "ms")
    except sqlite3.Error as exc:
        say("median failed:", exc)
    # retention
    db.execute("pragma wal_checkpoint(truncate)")
    before = size_mb("ts.db")
    start = time.perf_counter()
    db.execute("delete from m where ts < ?", (t0 + 10 * 3000,))
    took = time.perf_counter() - start
    db.execute("pragma wal_checkpoint(truncate)")
    say(f"retention: DELETE the oldest 30% of rows: {took:.2f} s; file {before} MB -> {size_mb('ts.db')} MB (freelist pages {db.execute('pragma freelist_count').fetchone()[0]})")
    start = time.perf_counter()
    db.execute("vacuum")
    say(f"VACUUM afterwards: {time.perf_counter() - start:.1f} s; file {size_mb('ts.db')} MB")
    # table per month: DROP TABLE instead of DELETE
    db2 = connect("ts2.db")
    db2.execute("create table m1(series integer, ts integer, v real, primary key(series, ts)) without rowid")
    db2.execute("begin")
    db2.executemany("insert into m1 values (?,?,?)", rows[:300_000])
    db2.execute("commit")
    start = time.perf_counter()
    db2.execute("drop table m1")
    say(f"retention by dropping a 300,000-row table: {time.perf_counter() - start:.3f} s")
    for name in ("ts.db", "ts2.db"):
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(str(WORK / name) + suffix)
            except FileNotFoundError:
                pass


def json_checks():
    say("## json (500,000 documents)")
    db = connect("json.db")
    db.execute("create table d(id integer primary key, doc text)")
    kinds = ["fact", "event", "note", "task", "preference"]
    rows = [(i, json.dumps({"user": i % 1000, "kind": random.choice(kinds), "score": random.random(), "tags": ["a", "b", str(i % 50)]})) for i in range(500_000)]
    db.execute("begin")
    db.executemany("insert into d values (?,?)", rows)
    db.execute("commit")
    q1 = "select count(*) from d where json_extract(doc,'$.user') = 7"
    q2 = "select count(*) from d where doc->>'$.user' = 7"
    say("no index, json_extract:", median_ms(lambda: db.execute(q1).fetchall(), 3), "ms; ->> operator:", median_ms(lambda: db.execute(q2).fetchall(), 3), "ms")
    db.execute("create index d_user on d(json_extract(doc,'$.user'))")
    say("expression index on json_extract: json_extract query", median_ms(lambda: db.execute(q1).fetchall(), 20), "ms; plan:", " | ".join(r[3] for r in db.execute("explain query plan " + q1)))
    say("  same index, ->> query", median_ms(lambda: db.execute(q2).fetchall(), 20), "ms; plan:", " | ".join(r[3] for r in db.execute("explain query plan " + q2)))
    q3 = "select count(*) from d, json_each(d.doc, '$.tags') j where j.value = '7' and d.id < 50000"
    say("tag lookup with json_each over 50,000 rows (no inverted index exists):", median_ms(lambda: db.execute(q3).fetchall(), 3), "ms")
    db.execute("create table b(id integer primary key, doc blob)")
    db.execute("insert into b select id, jsonb(doc) from d")
    db.execute("pragma wal_checkpoint(truncate)")
    q4 = "select count(*) from b where doc->>'$.kind' = 'fact'"
    q5 = "select count(*) from d where doc->>'$.kind' = 'fact'"
    say("scan for one key: text JSON", median_ms(lambda: db.execute(q5).fetchall(), 3), "ms; JSONB", median_ms(lambda: db.execute(q4).fetchall(), 3), "ms")
    for name in ("d", "b"):
        say(f"bytes of table {name}:", db.execute("select sum(pgsize) from dbstat where name=?", (name,)).fetchone()[0])
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(str(WORK / "json.db") + suffix)
        except FileNotFoundError:
            pass


def kv():
    say("## kv")
    db = connect("kv.db", sync="NORMAL")
    db.execute("create table kv(k text primary key, v blob) without rowid")
    n = 1_000_000
    start = time.perf_counter()
    db.execute("begin")
    db.executemany("insert or replace into kv values (?,?)", ((f"key:{i:08d}", b"x" * 100) for i in range(n)))
    db.execute("commit")
    say(f"1,000,000 upserts in one transaction: {n / (time.perf_counter() - start):,.0f} per second")
    keys = [f"key:{random.randrange(n):08d}" for _ in range(200_000)]
    start = time.perf_counter()
    for k in keys:
        db.execute("select v from kv where k=?", (k,)).fetchone()
    say(f"200,000 point reads: {len(keys) / (time.perf_counter() - start):,.0f} per second")
    start = time.perf_counter()
    for k in keys[:20_000]:
        db.execute("insert or replace into kv values (?,?)", (k, b"y" * 100))
    say(f"20,000 upserts, one commit each (WAL, synchronous=NORMAL): {20_000 / (time.perf_counter() - start):,.0f} per second")
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(str(WORK / "kv.db") + suffix)
        except FileNotFoundError:
            pass


def hybrid():
    say("## hybrid (keyword and vector in one statement, reciprocal rank fusion; the vector arm is a stand-in function)")
    db = sqlite3.connect(":memory:")
    db.create_function("cosine_dist", 2, lambda a, b: 1 - sum(x * y for x, y in zip(json.loads(a), json.loads(b))))
    db.execute("create table docs(id integer primary key, body text, emb text)")
    db.execute("create virtual table fts using fts5(body, content='docs', content_rowid='id')")
    for i in range(1000):
        vec = [random.random() for _ in range(4)]
        norm = math.sqrt(sum(x * x for x in vec))
        body = f"w{i % 37} w{i % 11} item{i}"
        db.execute("insert into docs values (?,?,?)", (i, body, json.dumps([x / norm for x in vec])))
        db.execute("insert into fts(rowid, body) values (?,?)", (i, body))
    sql = """
    with kw as (select rowid as id, row_number() over (order by rank) as r from fts where fts match :q order by rank limit 50),
         vc as (select id, row_number() over (order by cosine_dist(emb, :v)) as r from docs order by cosine_dist(emb, :v) limit 50)
    select coalesce(kw.id, vc.id) as id, coalesce(1.0/(60+kw.r), 0) + coalesce(1.0/(60+vc.r), 0) as score
    from kw full outer join vc on kw.id = vc.id order by score desc limit 5"""
    rows = db.execute(sql, {"q": "w3", "v": json.dumps([0.5, 0.5, 0.5, 0.5])}).fetchall()
    say("RRF statement runs on this build; top rows:", rows[:3])


SECTION_FUNCS = {"build": build, "fts_cjk": fts_cjk, "fts_scale": fts_scale, "geo": geo, "timeseries": timeseries, "json": json_checks, "kv": kv, "hybrid": hybrid}

if __name__ == "__main__":
    WORK.mkdir(parents=True, exist_ok=True)
    for section in SECTIONS:
        SECTION_FUNCS[section]()
