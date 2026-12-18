"""The four schemas, their fixed data, and the 60 tasks of the SQL-extras count (issue #697).

Data come from one seeded generator, so every host builds the same rows. Each task has a plain
description that names no syntax, and a reference statement written in SQLite's SQL. The reference
answer is what that statement returns on the fixed data (computed by run_sql.py, never typed).
"""

import random

R = random.Random(697)


def _ts(day0, n, step_s):
    """n unique 'YYYY-MM-DD HH:MM:SS' strings from day0 (a (y, m, d) tuple) on, step_s apart."""
    import datetime as dt

    t = dt.datetime(*day0)
    out = []
    for _ in range(n):
        t += dt.timedelta(seconds=R.randint(step_s // 2, step_s * 2))
        out.append(t.strftime("%Y-%m-%d %H:%M:%S"))
    return out


# ---------------------------------------------------------------- memory
MEMORY_DDL = """CREATE TABLE memories (
  id INTEGER PRIMARY KEY, agent TEXT, kind TEXT, content TEXT,
  importance REAL, created_at TEXT, tags TEXT);
CREATE TABLE recalls (
  id INTEGER PRIMARY KEY, memory_id INTEGER REFERENCES memories(id),
  recalled_at TEXT, score REAL);
-- created_at and recalled_at are 'YYYY-MM-DD HH:MM:SS' text; tags is a JSON array text such as '["db","infra"]'"""


def memory_rows():
    agents = ["ada", "bo", "cy"]
    kinds = ["fact", "episode", "preference", "todo"]
    words = ["Postgres", "postgres", "POSTGRES", "SQLite", "sqlite", "DuckDB", "vector", "graph", "Rust", "python", "deploy", "billing", "user", "agent"]
    tagset = ["db", "infra", "ui", "rust", "ml", "ops"]
    stamps = _ts((2026, 1, 1), 40, 4 * 86400)
    imps = R.sample(range(10, 100), 40)
    mem = []
    for i in range(40):
        c = " ".join(R.choice(words) for _ in range(4))
        tg = R.sample(tagset, R.randint(0, 3))
        mem.append((i + 1, agents[i % 3] if i < 36 else agents[R.randint(0, 2)], R.choice(kinds), c, imps[i] / 100, stamps[i], None if not tg else str(tg).replace("'", '"')))
    rs = _ts((2026, 2, 1), 60, 2 * 86400)
    rec = [(i + 1, R.choice(range(1, 31)), rs[i], R.randint(1, 999) / 1000) for i in range(60)]
    return mem, rec


# ---------------------------------------------------------------- events
EVENTS_DDL = """CREATE TABLE users (
  id INTEGER PRIMARY KEY, name TEXT, plan TEXT, country TEXT, signup_at TEXT);
CREATE TABLE events (
  id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id), name TEXT,
  ts TEXT, amount REAL, props TEXT);
-- signup_at and ts are 'YYYY-MM-DD HH:MM:SS' text; props is JSON text such as '{"source":"mobile"}';
-- name is one of 'login', 'purchase', 'refund', 'view'; amount is set for purchase and refund only"""


def events_rows():
    names = ["Alice", "Bob", "Carla", "Dmitri", "Eli", "Fatima", "Gus", "Hana", "Ines", "Jun", "Kofi", "Lila", "Mo", "Nia", "Omar", "Pia", "Quinn", "Rosa", "Sam", "Tia", "Uma", "Vik", "Wen", "Xia", "Yara", "Zed", "Aline", "Elias", "Lia", "Alan"]
    plans = ["free", "pro", "team"]
    ctry = ["nl", "us", "kr"]
    su = _ts((2025, 12, 1), 30, 2 * 86400)
    users = [(i + 1, names[i], plans[R.randint(0, 2)], ctry[R.randint(0, 2)], su[i][:10] + " 00:00:00") for i in range(30)]
    ts = _ts((2026, 1, 5), 120, 12 * 3600)
    ev = []
    for i in range(120):
        nm = R.choice(["login", "purchase", "purchase", "refund", "view", "view", "view"])
        amt = round(R.randint(500, 20000) / 100, 2) if nm in ("purchase", "refund") else None
        props = '{"source":"%s","v":%d}' % (R.choice(["web", "mobile", "api"]), R.randint(1, 3))
        ev.append((i + 1, R.randint(1, 30), nm, ts[i], amt, props))
    return users, ev


# ---------------------------------------------------------------- time series
TS_DDL = """CREATE TABLE sensors (id INTEGER PRIMARY KEY, site TEXT, kind TEXT);
CREATE TABLE readings (sensor_id INTEGER REFERENCES sensors(id), ts INTEGER, value REAL, PRIMARY KEY (sensor_id, ts));
CREATE TABLE trades (id INTEGER PRIMARY KEY, sym TEXT, ts INTEGER, qty INTEGER);
CREATE TABLE quotes (sym TEXT, ts INTEGER, price REAL, PRIMARY KEY (sym, ts));
-- ts columns are Unix seconds (UTC); value is a number between 0 and 120"""

T0 = 1767225600  # 2026-01-01 00:00:00 UTC


def ts_rows():
    kinds = ["temp", "humidity", "pressure"]
    sens = [(1, "north", "temp"), (2, "north", "humidity"), (3, "south", "temp"), (4, "south", "pressure"), (5, "south", "humidity"), (6, "north", "pressure")]
    rd = []
    for sid in range(1, 7):
        t = T0
        for _ in range(24 if sid != 6 else 5):
            t += R.randint(30, 400)
            rd.append((sid, t, round(R.uniform(0, 120), 3)))
    syms = ["AAA", "BBB", "CCC"]
    q = {}
    for s in syms:
        t = T0
        for _ in range(14):
            t += R.randint(100, 900)
            q[(s, t)] = round(R.uniform(10, 50), 2)
    quotes = [(s, t, p) for (s, t), p in sorted(q.items())]
    tr = sorted((R.choice(syms), T0 + R.randint(0, 8000)) for _ in range(20))
    trades = [(i + 1, s, t, R.randint(1, 100)) for i, (s, t) in enumerate(tr)]
    return sens, rd, trades, quotes


# ---------------------------------------------------------------- graph tables
GRAPH_DDL = """CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT, city TEXT, age INTEGER);
CREATE TABLE company (id INTEGER PRIMARY KEY, name TEXT, industry TEXT);
CREATE TABLE knows (src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), since INTEGER, PRIMARY KEY (src, dst));
CREATE TABLE works_at (person_id INTEGER REFERENCES person(id), company_id INTEGER REFERENCES company(id), role TEXT, PRIMARY KEY (person_id, company_id));
-- knows is a directed relationship (src knows dst); since is a year"""


def graph_rows():
    names = ["Ada", "Bo", "Cy", "Di", "Eve", "Flo", "Gil", "Hal", "Ivy", "Jo", "Kai", "Lou", "Max", "Ned", "Oli", "Pam", "Quin", "Rex", "Sue", "Tom", "Una", "Vic", "Wyn", "Xan", "Yuri"]
    cities = ["Delft", "Seoul", "Austin", "Oslo"]
    ages = R.sample(range(20, 70), 25)
    pers = [(i + 1, names[i], cities[R.randint(0, 3)], ages[i]) for i in range(25)]
    comp = [(1, "Acme", "tools"), (2, "Globex", "energy"), (3, "Initech", "software"), (4, "Umbra", "software")]
    edges = set()
    while len(edges) < 45:
        a, b = R.randint(1, 25), R.randint(1, 25)
        if a != b:
            edges.add((a, b))
    for a, b in [(1, 2), (2, 1), (4, 5), (5, 4)]:
        edges.add((a, b))
    knows = [(a, b, R.randint(2020, 2024)) for a, b in sorted(edges)]
    works = [(p, R.randint(1, 4), R.choice(["eng", "ops", "sales"])) for p in range(1, 20) if p % 5 != 0]
    return pers, comp, knows, works


def build(conn):
    """Create every table and insert the fixed rows on a DB-API connection (SQLite dialect)."""
    for ddl in (MEMORY_DDL, EVENTS_DDL, TS_DDL, GRAPH_DDL):
        conn.executescript(ddl)
    mem, rec = memory_rows()
    users, ev = events_rows()
    sens, rd, trades, quotes = ts_rows()
    pers, comp, knows, works = graph_rows()
    for tbl, rows in [("memories", mem), ("recalls", rec), ("users", users), ("events", ev), ("sensors", sens), ("readings", rd), ("trades", trades), ("quotes", quotes), ("person", pers), ("company", comp), ("knows", knows), ("works_at", works)]:
        q = ",".join("?" * len(rows[0]))
        conn.executemany(f"INSERT INTO {tbl} VALUES ({q})", rows)


SCHEMAS = {"memory": MEMORY_DDL, "events": EVENTS_DDL, "timeseries": TS_DDL, "graph": GRAPH_DDL}

# (id, schema, description, reference SQL, ordered)
T = []


def t(id_, schema, text, sql, ordered=True):
    T.append(dict(id=id_, schema=schema, text=text, ref=" ".join(sql.split()), ordered=ordered))


# memory ---------------------------------------------------------------------------------
t("m01", "memory", "Find the memories whose content mentions postgres, whatever the letter case. Return id, ordered by id.", "SELECT id FROM memories WHERE lower(content) LIKE '%postgres%' ORDER BY id")
t("m02", "memory", "For each agent, the id of its most recent memory by created_at. Return agent, id, ordered by agent.", "SELECT agent, id FROM memories m WHERE created_at = (SELECT max(created_at) FROM memories WHERE agent = m.agent) ORDER BY agent")
t("m03", "memory", "One row per agent with the number of its memories of each kind, in columns agent, fact, episode, preference, todo (0 when there are none). Ordered by agent.", "SELECT agent, sum(kind='fact'), sum(kind='episode'), sum(kind='preference'), sum(kind='todo') FROM memories GROUP BY agent ORDER BY agent")
t("m04", "memory", "The average importance, rounded to 3 decimals, for each agent and kind, plus one subtotal row for each agent (kind NULL) and one grand total row (agent and kind NULL). Columns agent, kind, avg_importance. No particular order.", "SELECT agent, kind, round(avg(importance),3) FROM memories GROUP BY agent, kind UNION ALL SELECT agent, NULL, round(avg(importance),3) FROM memories GROUP BY agent UNION ALL SELECT NULL, NULL, round(avg(importance),3) FROM memories", False)
t("m05", "memory", "The number of memories with importance above 0.5, for each agent and kind that has any. Columns agent, kind, n. Ordered by agent, then kind.", "SELECT agent, kind, count(*) FROM memories WHERE importance > 0.5 GROUP BY agent, kind ORDER BY agent, kind")
t("m06", "memory", "All columns of memories except content and tags, for agent 'ada', ordered by id.", "SELECT id, agent, kind, importance, created_at FROM memories WHERE agent = 'ada' ORDER BY id")
t("m07", "memory", "For memories with importance of at least 0.9: id and the importance as a whole number of percent (cut off, not rounded; 0.97 is 97). Columns id, pct. Ordered by id.", "SELECT id, CAST(importance*100 AS INTEGER) FROM memories WHERE importance >= 0.9 ORDER BY id")
t("m08", "memory", "The 3 memories recalled most often. Columns id, n (the number of recalls). Ties go to the smaller id. Ordered by n descending, then id.", "SELECT memory_id, count(*) n FROM recalls GROUP BY memory_id ORDER BY n DESC, memory_id LIMIT 3")
t("m09", "memory", "The number of memories created on each calendar date in March 2026, for dates that have any. Columns day (as YYYY-MM-DD), n. Ordered by day.", "SELECT date(created_at), count(*) FROM memories WHERE created_at >= '2026-03-01' AND created_at < '2026-04-01' GROUP BY 1 ORDER BY 1")
t("m10", "memory", "Each tag of each memory as its own row, for memories that have tags. Columns id, tag. Ordered by id, then tag.", "SELECT m.id, j.value FROM memories m, json_each(m.tags) j WHERE m.tags IS NOT NULL ORDER BY m.id, j.value")
t("m11", "memory", "For each agent, one text with the ids of its 'todo' memories in ascending order, joined by commas (for example 3,7,12). Agents with no todo are left out. Columns agent, ids. Ordered by agent.", "SELECT agent, group_concat(id, ',') FROM (SELECT agent, id FROM memories WHERE kind='todo' ORDER BY id) GROUP BY agent ORDER BY agent")
t("m12", "memory", "The ids of memories that were never recalled. Ordered by id.", "SELECT id FROM memories WHERE NOT EXISTS (SELECT 1 FROM recalls WHERE memory_id = memories.id) ORDER BY id")
t("m13", "memory", "The ids of memories recalled at least once, each id once. Ordered by id.", "SELECT id FROM memories WHERE EXISTS (SELECT 1 FROM recalls WHERE memory_id = memories.id) ORDER BY id")
t("m14", "memory", "For each memory that has been recalled, the score of its latest recall by recalled_at. Columns memory_id, score. Ordered by memory_id.", "SELECT memory_id, score FROM recalls r WHERE recalled_at = (SELECT max(recalled_at) FROM recalls WHERE memory_id = r.memory_id) ORDER BY memory_id")
t("m15", "memory", "The median importance of each agent's memories, rounded to 3 decimals (with an even count, the mean of the two middle values). Columns agent, median. Ordered by agent.", "SELECT agent, round(avg(importance),3) FROM (SELECT agent, importance, row_number() OVER (PARTITION BY agent ORDER BY importance) rn, count(*) OVER (PARTITION BY agent) c FROM memories) WHERE rn IN ((c+1)/2, (c+2)/2) GROUP BY agent ORDER BY agent")

# events ---------------------------------------------------------------------------------
t("e01", "events", "Users whose name contains the letters 'li' in any letter case. Return id, ordered by id.", "SELECT id FROM users WHERE lower(name) LIKE '%li%' ORDER BY id")
t("e02", "events", "Total purchase amount for each calendar date of ts, for dates with purchases. Columns day (YYYY-MM-DD), total rounded to 2 decimals. Ordered by day.", "SELECT date(ts), round(sum(amount),2) FROM events WHERE name='purchase' GROUP BY 1 ORDER BY 1")
t("e03", "events", "The number of events in each calendar month. Columns month (as YYYY-MM), n. Ordered by month.", "SELECT strftime('%Y-%m', ts), count(*) FROM events GROUP BY 1 ORDER BY 1")
t("e04", "events", "The first event (earliest ts) of each user who has events. Columns user_id, name, ts. Ordered by user_id.", "SELECT user_id, name, ts FROM events e WHERE ts = (SELECT min(ts) FROM events WHERE user_id = e.user_id) ORDER BY user_id")
t("e05", "events", "For each purchase, the running total of that user's purchase amounts up to and including it, in order of ts. Columns id, user_id, running (rounded to 2 decimals). Ordered by user_id, then ts.", "SELECT id, user_id, round(sum(amount) OVER (PARTITION BY user_id ORDER BY ts),2) FROM events WHERE name='purchase' ORDER BY user_id, ts")
t("e06", "events", "One row per plan with the number of users of each country, in columns plan, nl, us, kr (0 when none). Ordered by plan.", "SELECT plan, sum(country='nl'), sum(country='us'), sum(country='kr') FROM users GROUP BY plan ORDER BY plan")
t("e07", "events", "The number of users for each plan and country, plus a row for each plan alone (country NULL), a row for each country alone (plan NULL), and a row for all users (both NULL). Columns plan, country, n. No particular order.", "SELECT plan, country, count(*) FROM users GROUP BY plan, country UNION ALL SELECT plan, NULL, count(*) FROM users GROUP BY plan UNION ALL SELECT NULL, country, count(*) FROM users GROUP BY country UNION ALL SELECT NULL, NULL, count(*) FROM users", False)
t("e08", "events", "The ids of events whose props has the field source equal to 'mobile'. Ordered by id.", "SELECT id FROM events WHERE json_extract(props, '$.source') = 'mobile' ORDER BY id")
t("e09", "events", "For each purchase event, the amount as text with exactly two decimals and a dollar sign in front, such as $12.50. Columns id, label. Ordered by id.", "SELECT id, '$' || printf('%.2f', amount) FROM events WHERE name='purchase' ORDER BY id")
t("e10", "events", "For each user with at least one purchase, the number of calendar days between the date of signup_at and the date of their first purchase. Columns user_id, days. Ordered by user_id.", "SELECT u.id, CAST(julianday(date(min(e.ts))) - julianday(date(u.signup_at)) AS INTEGER) FROM users u JOIN events e ON e.user_id = u.id AND e.name='purchase' GROUP BY u.id ORDER BY u.id")
t("e11", "events", "The number of events of each name in the 7 days before 2026-03-15 00:00:00 (from 2026-03-08 00:00:00 up to, not including, 2026-03-15 00:00:00). Columns name, n. Ordered by name.", "SELECT name, count(*) FROM events WHERE ts >= '2026-03-08 00:00:00' AND ts < '2026-03-15 00:00:00' GROUP BY name ORDER BY name")
t("e12", "events", "The ids of users who have no events at all. Ordered by id.", "SELECT id FROM users WHERE NOT EXISTS (SELECT 1 FROM events WHERE user_id = users.id) ORDER BY id")
t("e13", "events", "For each plan, the user with the highest total purchase amount among users of that plan who purchased. Columns plan, user_id, total (rounded to 2 decimals). Ordered by plan.", "SELECT plan, user_id, total FROM (SELECT u.plan plan, e.user_id user_id, round(sum(e.amount),2) total, row_number() OVER (PARTITION BY u.plan ORDER BY sum(e.amount) DESC) rn FROM events e JOIN users u ON u.id = e.user_id WHERE e.name='purchase' GROUP BY u.plan, e.user_id) WHERE rn = 1 ORDER BY plan")
t("e14", "events", "For each event name, its share of all events as a percentage rounded to 1 decimal. Columns name, pct. Ordered by name.", "SELECT name, round(count(*)*100.0/(SELECT count(*) FROM events),1) FROM events GROUP BY name ORDER BY name")
t("e15", "events", "For each event, the name of the previous event of the same user by ts (NULL for the user's first event). Columns id, prev_name. Ordered by id.", "SELECT id, lag(name) OVER (PARTITION BY user_id ORDER BY ts) FROM events ORDER BY id")

# time series ----------------------------------------------------------------------------
t("t01", "timeseries", "For each trade, the price of the latest quote of the same symbol at or before the trade's ts. Trades with no such quote are left out. Columns id, price. Ordered by id.", "SELECT t.id, (SELECT price FROM quotes q WHERE q.sym=t.sym AND q.ts<=t.ts ORDER BY q.ts DESC LIMIT 1) FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym=t.sym AND q.ts<=t.ts) ORDER BY t.id")
t("t02", "timeseries", "For each trade, the price of the latest quote of the same symbol at or before the trade's ts. Trades with no such quote stay in the result, with price NULL. Columns id, price. Ordered by id.", "SELECT t.id, (SELECT price FROM quotes q WHERE q.sym=t.sym AND q.ts<=t.ts ORDER BY q.ts DESC LIMIT 1) FROM trades t ORDER BY t.id")
t("t03", "timeseries", "The average value of each sensor in each 10-minute bucket (buckets start at multiples of 600 seconds on the Unix clock). Columns sensor_id, bucket_start (Unix seconds), avg_value rounded to 2 decimals. Ordered by sensor_id, bucket_start.", "SELECT sensor_id, ts/600*600, round(avg(value),2) FROM readings GROUP BY 1,2 ORDER BY 1,2")
t("t04", "timeseries", "For each sensor, its highest value and the ts at which it happened (the earliest ts if tied). Columns sensor_id, ts, value. Ordered by sensor_id.", "SELECT sensor_id, min(ts), value FROM readings r WHERE value = (SELECT max(value) FROM readings WHERE sensor_id = r.sensor_id) GROUP BY sensor_id, value ORDER BY sensor_id")
t("t05", "timeseries", "For each reading, the average of its value and the values of the two readings before it for the same sensor. Only rows that have two earlier readings. Columns sensor_id, ts, avg3 rounded to 3 decimals. Ordered by sensor_id, ts.", "SELECT sensor_id, ts, a FROM (SELECT sensor_id, ts, round(avg(value) OVER w,3) a, count(*) OVER w c FROM readings WINDOW w AS (PARTITION BY sensor_id ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)) WHERE c = 3 ORDER BY 1,2")
t("t06", "timeseries", "The number of readings of each sensor in each hour of the day (0 to 23, UTC). Columns sensor_id, hour, n. Ordered by sensor_id, hour.", "SELECT sensor_id, CAST(strftime('%H', ts, 'unixepoch') AS INTEGER), count(*) FROM readings GROUP BY 1,2 ORDER BY 1,2")
t("t07", "timeseries", "Readings that come more than 90 seconds after the previous reading of the same sensor. Columns sensor_id, ts, gap (seconds). Ordered by sensor_id, ts.", "SELECT sensor_id, ts, gap FROM (SELECT sensor_id, ts, ts - lag(ts) OVER (PARTITION BY sensor_id ORDER BY ts) gap FROM readings) WHERE gap > 90 ORDER BY 1,2")
t("t08", "timeseries", "For each site, the sensor with the highest average value over all its readings. Columns site, sensor_id. Ordered by site.", "SELECT site, sensor_id FROM (SELECT s.site site, s.id sensor_id, row_number() OVER (PARTITION BY s.site ORDER BY avg(r.value) DESC) rn FROM sensors s JOIN readings r ON r.sensor_id = s.id GROUP BY s.site, s.id) WHERE rn = 1 ORDER BY site")
t("t09", "timeseries", "The readings of sensor 1 with the value limited to between 10 and 90 (values below 10 become 10, values above 90 become 90). Columns ts, limited. Ordered by ts.", "SELECT ts, max(10, min(90, value)) FROM readings WHERE sensor_id = 1 ORDER BY ts")
t("t10", "timeseries", "One row per site with the sum of readings values for each sensor kind, in columns site, temp, humidity, pressure (NULL or 0 when none), each rounded to 2 decimals. Ordered by site.", "SELECT s.site, round(sum(CASE WHEN s.kind='temp' THEN r.value END),2), round(sum(CASE WHEN s.kind='humidity' THEN r.value END),2), round(sum(CASE WHEN s.kind='pressure' THEN r.value END),2) FROM sensors s JOIN readings r ON r.sensor_id = s.id GROUP BY s.site ORDER BY s.site")
t("t11", "timeseries", "The last reading of each sensor that has readings. Columns sensor_id, ts, value. Ordered by sensor_id.", "SELECT sensor_id, ts, value FROM readings r WHERE ts = (SELECT max(ts) FROM readings WHERE sensor_id = r.sensor_id) ORDER BY sensor_id")
t("t12", "timeseries", "A row for every hour start from 1767225600 to 1767243600 (6 rows, 3600 seconds apart) with the number of readings of sensor 1 in that hour, 0 when none. Columns hour_start, n. Ordered by hour_start.", "WITH RECURSIVE h(x) AS (SELECT 1767225600 UNION ALL SELECT x+3600 FROM h WHERE x < 1767243600) SELECT x, (SELECT count(*) FROM readings WHERE sensor_id=1 AND ts>=x AND ts<x+3600) FROM h ORDER BY x")
t("t13", "timeseries", "For sensor 2, the percent change of each reading from the previous reading (value minus previous, divided by previous, times 100), rounded to 2 decimals, for readings that have a previous one. Columns ts, pct. Ordered by ts.", "SELECT ts, round((value - p)*100.0/p,2) FROM (SELECT ts, value, lag(value) OVER (ORDER BY ts) p FROM readings WHERE sensor_id = 2) WHERE p IS NOT NULL ORDER BY ts")
t("t14", "timeseries", "For each sensor, the number of its readings whose value is above that sensor's own average. Columns sensor_id, n. Ordered by sensor_id.", "SELECT sensor_id, count(*) FROM readings r WHERE value > (SELECT avg(value) FROM readings WHERE sensor_id = r.sensor_id) GROUP BY sensor_id ORDER BY sensor_id")
t("t15", "timeseries", "The ids of sensors with no readings after Unix second 1767229200. Ordered by id.", "SELECT id FROM sensors s WHERE NOT EXISTS (SELECT 1 FROM readings WHERE sensor_id = s.id AND ts > 1767229200) ORDER BY id")

# graph tables ---------------------------------------------------------------------------
t("g01", "graph", "The names of the people that person 1 knows directly. Ordered by name.", "SELECT p.name FROM knows k JOIN person p ON p.id = k.dst WHERE k.src = 1 ORDER BY p.name")
t("g02", "graph", "The ids of people reachable from person 1 in exactly two knows steps who are neither person 1 nor someone person 1 knows directly. Ordered by id.", "SELECT DISTINCT b.dst FROM knows a JOIN knows b ON b.src = a.dst WHERE a.src = 1 AND b.dst <> 1 AND b.dst NOT IN (SELECT dst FROM knows WHERE src = 1) ORDER BY 1")
t("g03", "graph", "The ids of all people reachable from person 1 by following knows any number of steps, not counting person 1. Ordered by id.", "WITH RECURSIVE r(id) AS (SELECT dst FROM knows WHERE src = 1 UNION SELECT k.dst FROM knows k JOIN r ON k.src = r.id) SELECT id FROM r WHERE id <> 1 ORDER BY id")
t("g04", "graph", "For each person, the number of people they know (out) and the number of people who know them (in), 0 when none. Columns id, out_deg, in_deg. Ordered by id.", "SELECT p.id, (SELECT count(*) FROM knows WHERE src=p.id), (SELECT count(*) FROM knows WHERE dst=p.id) FROM person p ORDER BY p.id")
t("g05", "graph", "Pairs of people who know each other (both directions exist), each pair once, with the smaller id first. Columns a, b. Ordered by a, b.", "SELECT k.src, k.dst FROM knows k JOIN knows k2 ON k2.src = k.dst AND k2.dst = k.src WHERE k.src < k.dst ORDER BY 1,2")
t("g06", "graph", "The ids of people that both person 1 and person 3 know directly. Ordered by id.", "SELECT a.dst FROM knows a JOIN knows b ON a.dst = b.dst WHERE a.src = 1 AND b.src = 3 ORDER BY 1")
t("g07", "graph", "The smallest number of knows steps from person 1 to person 9, as one row with one column steps (NULL when person 9 cannot be reached).", "WITH RECURSIVE r(id, d) AS (SELECT 1, 0 UNION SELECT k.dst, r.d+1 FROM knows k JOIN r ON k.src = r.id WHERE r.d < 30) SELECT min(d) FROM r WHERE id = 9")
t("g08", "graph", "For each city, the number of people and their average age rounded to 1 decimal. Columns city, n, avg_age. Ordered by city.", "SELECT city, count(*), round(avg(age),1) FROM person GROUP BY city ORDER BY city")
t("g09", "graph", "For each company that has employees, its oldest employee. Columns company, person. Ordered by company.", "SELECT c.name, p.name FROM company c JOIN works_at w ON w.company_id = c.id JOIN person p ON p.id = w.person_id WHERE p.age = (SELECT max(p2.age) FROM works_at w2 JOIN person p2 ON p2.id = w2.person_id WHERE w2.company_id = c.id) ORDER BY c.name")
t("g10", "graph", "The ids of people who work at no company. Ordered by id.", "SELECT id FROM person p WHERE NOT EXISTS (SELECT 1 FROM works_at WHERE person_id = p.id) ORDER BY id")
t("g11", "graph", "The ids of people who know at least one person who works at the company named 'Acme', each id once. Ordered by id.", "SELECT DISTINCT k.src FROM knows k JOIN works_at w ON w.person_id = k.dst JOIN company c ON c.id = w.company_id WHERE c.name = 'Acme' ORDER BY 1")
t("g12", "graph", "For each person who knows anyone, the names of the people they know, in alphabetical order, joined by ', '. Columns id, friends. Ordered by id.", "SELECT id, group_concat(name, ', ') FROM (SELECT k.src id, p.name name FROM knows k JOIN person p ON p.id = k.dst ORDER BY k.src, p.name) GROUP BY id ORDER BY id")
t("g13", "graph", "The ids of people who are older than the average age of the people in their own city. Ordered by id.", "SELECT id FROM person p WHERE age > (SELECT avg(age) FROM person WHERE city = p.city) ORDER BY id")
t("g14", "graph", "Pairs (a, b) where a knows b and both live in the same city. Columns a, b (person ids). Ordered by a, b.", "SELECT k.src, k.dst FROM knows k JOIN person x ON x.id = k.src JOIN person y ON y.id = k.dst WHERE x.city = y.city ORDER BY 1,2")
t("g15", "graph", "One row with the number of knows edges for each since year, in columns y2020, y2021, y2022, y2023, y2024 (0 when none).", "SELECT sum(since=2020), sum(since=2021), sum(since=2022), sum(since=2023), sum(since=2024) FROM knows")

assert len(T) == 60 and len({x["id"] for x in T}) == 60
