//! The statement shapes of the study of how often the automatic choice is wrong (humemdb#616).
//!
//! `route-calibration shapes-make <db> <rows>` writes the fixture of `make` with a wide table and a graph added.
//! `route-calibration shapes <db> <rows> <i>/<n> <duckdb-threads> <rep> <out.jsonl>` measures every n-th shape from
//! the i-th on both engines and through the router, each on a freshly opened database, so that nothing the router
//! learned of one shape reaches the next. One JSON object per shape, with what features are made of: the statement,
//! SQLite's plan, the rule's estimate and the size of the result. No change waits for the copy.
//!
//! Every value is written into the text: no two statements share a text. Which statements are one shape, and in which
//! part of the split a shape is, `regret/split.py` says.
//!
//! `route-calibration shapes-load <db> <setup.sql>` and a sixth argument of `shapes`, a file of
//! `family<TAB>name<TAB>statement` lines, measure statements that are not generated here (TPC-H, and the statements a
//! model wrote for the agent tasks), and `shapes-list <rows>` prints the generated ones.
//!
//! Raw values, not summaries, go into each line: every timed call of each arm, the first call of each, the rows of
//! SQLite's plan, what the plan and the estimate cost to get, and the memory peak of each arm.

use super::{R, json, make_with, median, samples};
use humemdb::{Database, Engine, Value};
use std::io::Write;
use std::time::Instant;

pub struct Shape {
    pub family: String,
    pub name: String,
    pub text: String,
    pub cypher: bool,
}

const TOPICS: i64 = 1000;

/// The tables beside those of `make`: a wide one, and a graph of people and topics.
pub fn make(path: &str, n: i64) -> R<()> {
    let numbers = |k: i64| {
        format!("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {k})")
    };
    let people = (n / 10).max(100);
    make_with(
        path,
        n,
        &format!(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, grp INTEGER, code INTEGER, ts TEXT, status TEXT, amount REAL, qty INTEGER, flag INTEGER, region TEXT, title TEXT, body TEXT, c1 INTEGER, c2 INTEGER, c3 REAL, c4 TEXT, c5 TEXT);
             {events} INSERT INTO events SELECT i, i * 7919 % 1000, i * 104729 % {n},
                 datetime(1700000000 + i * 53 % 31000000, 'unixepoch'),
                 CASE i % 5 WHEN 0 THEN 'open' WHEN 1 THEN 'closed' WHEN 2 THEN 'failed' WHEN 3 THEN 'queued' ELSE 'done' END,
                 (i * 7907 % 100003) / 100.0, i * 17 % 50, i % 2, 'region-' || (i % 12),
                 'event ' || (i * 31 % 100000) || ' of the run', printf('%.200c', 'x') || i,
                 i % 7, i % 101, (i % 977) / 7.0, 'tag-' || (i % 300), printf('%.40c', 'y') FROM s;
             CREATE INDEX events_grp ON events (grp, code);
             CREATE INDEX events_code ON events (code);
             CREATE NODE TABLE person(id INT64, name STRING, age INT64, city STRING, PRIMARY KEY (id));
             CREATE NODE TABLE topic(id INT64, label STRING, PRIMARY KEY (id));
             CREATE REL TABLE knows(FROM person TO person, since INT64);
             CREATE REL TABLE likes(FROM person TO topic, weight INT64);
             {persons} INSERT INTO person SELECT i, 'person-' || i, 18 + i * 7 % 60, 'city-' || (i % 100) FROM s;
             {topics} INSERT INTO topic SELECT i, 'topic-' || i FROM s;
             {knows} INSERT INTO knows (src, dst, since) SELECT (i - 1) / 5 + 1, (i * 7919 + (i % 5) * 13) % {people} + 1, 2000 + i % 25 FROM s;
             {likes} INSERT INTO likes (src, dst, weight) SELECT (i - 1) / 3 + 1, (i * 104729) % {TOPICS} + 1, i % 10 FROM s;",
            events = numbers(n / 2),
            persons = numbers(people),
            topics = numbers(TOPICS),
            knows = numbers(people * 5),
            likes = numbers(people * 3),
        ),
    )
}

/// The shapes for a fixture of `n` rows.
pub fn shapes(n: i64) -> Vec<Shape> {
    let mut out: Vec<Shape> = Vec::new();
    let mut add = |family: &'static str, name: String, text: String| {
        out.push(Shape {
            family: family.to_string(),
            name,
            cypher: text.starts_with("MATCH"),
            text,
        });
    };
    let events = n / 2;
    let sessions = n / 50 + 1;

    // lookups: by key, by an index, by a column with none, and lists of keys
    let lists = [
        ("one", "id"),
        ("few", "id, agent, importance"),
        (
            "all",
            "id, agent, session, created, day, kind, importance, hits, content",
        ),
    ];
    for (w, cols) in lists {
        add(
            "lookup",
            format!("pk_{w}"),
            format!("SELECT {cols} FROM memories WHERE id = {}", n / 3),
        );
        add(
            "lookup",
            format!("session_eq_{w}"),
            format!(
                "SELECT {cols} FROM memories WHERE session = {} ORDER BY created, id",
                sessions / 3
            ),
        );
        add(
            "lookup",
            format!("noindex_eq_{w}"),
            format!(
                "SELECT {cols} FROM memories WHERE created = {} ORDER BY id",
                1_700_000_000 + 37 * (n / 2)
            ),
        );
    }
    for k in [10, 100, 1000] {
        let ids: Vec<String> = (1..=k)
            .map(|i| (i * 7919 % events + 1).to_string())
            .collect();
        add(
            "lookup",
            format!("in_{k}"),
            format!(
                "SELECT id, status, amount FROM events WHERE id IN ({}) ORDER BY id",
                ids.join(", ")
            ),
        );
    }
    add(
        "lookup",
        "code_eq".into(),
        format!(
            "SELECT id, title, amount FROM events WHERE code = {} ORDER BY id",
            n / 7
        ),
    );
    add(
        "lookup",
        "grp_code_eq".into(),
        "SELECT count(*), sum(amount) FROM events WHERE grp = 17 AND code < 100000".into(),
    );

    // ranges of a share of a table: on the key, on an index, and on a column with none
    let shares: [(&str, f64); 6] = [
        ("s0001", 0.0001),
        ("s001", 0.001),
        ("s01", 0.01),
        ("s10", 0.1),
        ("s50", 0.5),
        ("s90", 0.9),
    ];
    let aggs = [
        ("count", "count(*)"),
        ("sum", "count(*), sum(qty)"),
        ("three", "count(*), avg(amount), min(ts), max(title)"),
    ];
    for (s, share) in shares {
        let k = ((events as f64 * share) as i64).max(1);
        let c = ((n as f64 * share) as i64).max(1);
        for (a, agg) in aggs {
            add(
                "range_key",
                format!("{s}_{a}"),
                format!(
                    "SELECT {agg} FROM events WHERE id BETWEEN {} AND {}",
                    events - k,
                    events
                ),
            );
            add(
                "range_index",
                format!("{s}_{a}"),
                format!("SELECT {agg} FROM events WHERE code < {c}"),
            );
            add(
                "range_scan",
                format!("{s}_{a}"),
                format!("SELECT {agg} FROM events WHERE c3 < {:.4}", share * 139.6),
            );
        }
        add(
            "range_rows",
            format!("{s}_key"),
            format!(
                "SELECT id, status, amount FROM events WHERE id > {} AND id <= {} ORDER BY id",
                events - k.min(100_000),
                events
            ),
        );
        add(
            "range_rows",
            format!("{s}_index"),
            format!(
                "SELECT code, id FROM events WHERE code < {} ORDER BY code, id",
                c.min(100_000)
            ),
        );
    }

    // grouped reads: keys of few to many values, several lists of aggregates, several filters
    let keys = [
        ("two", "flag", "events"),
        ("kind", "status", "events"),
        ("region", "region", "events"),
        ("code101", "c2", "events"),
        ("grp1000", "grp", "events"),
        ("month", "strftime('%Y-%m', ts)", "events"),
        ("prefix", "substr(title, 1, 9)", "events"),
        ("two_keys", "region, status", "events"),
        ("many", "code / 10", "events"),
    ];
    let lists = [
        ("count", "count(*)"),
        ("sums", "count(*), sum(amount), sum(qty)"),
        ("stats", "avg(amount), min(amount), max(amount), avg(c3)"),
        ("distinct", "count(DISTINCT c4)"),
        (
            "filter",
            "count(*) FILTER (WHERE amount > 500), sum(qty) FILTER (WHERE flag = 1)",
        ),
    ];
    let filters = [
        ("all", String::new()),
        ("half", "WHERE flag = 1 ".into()),
        ("fifth", "WHERE status = 'open' ".into()),
        ("indexed", format!("WHERE code < {} ", n / 100)),
        ("grp", "WHERE grp = 5 ".into()),
    ];
    for (i, (k, key, table)) in keys.iter().enumerate() {
        for (j, (l, list)) in lists.iter().enumerate() {
            // the whole table for every pair, and one filter in turn for each pair
            let (f, filter) = &filters[0];
            add(
                "group",
                format!("{k}_{l}_{f}"),
                format!("SELECT {key}, {list} FROM {table} {filter}GROUP BY {key} ORDER BY {key}"),
            );
            let (f, filter) = &filters[1 + (i + j) % 4];
            add(
                "group",
                format!("{k}_{l}_{f}"),
                format!("SELECT {key}, {list} FROM {table} {filter}GROUP BY {key} ORDER BY {key}"),
            );
        }
    }
    for (l, list) in lists {
        add(
            "aggregate",
            format!("memories_{l}"),
            format!(
                "SELECT {} FROM memories",
                list.replace("amount", "importance")
                    .replace("qty", "hits")
                    .replace("c3", "day")
                    .replace("c4", "kind")
                    .replace("flag = 1", "day < 15")
            ),
        );
        add(
            "aggregate",
            format!("events_{l}"),
            format!("SELECT {list} FROM events"),
        );
    }
    add(
        "aggregate",
        "count_covered".into(),
        "SELECT count(*) FROM events".into(),
    );
    add(
        "aggregate",
        "max_index".into(),
        "SELECT max(code), min(code) FROM events".into(),
    );
    add(
        "aggregate",
        "covered_group".into(),
        "SELECT grp, count(*), max(code) FROM events GROUP BY grp ORDER BY grp".into(),
    );
    add("aggregate", "having".into(), "SELECT grp, count(*) FROM events GROUP BY grp HAVING sum(amount) > 1000 ORDER BY count(*) DESC, grp LIMIT 20".into());

    // ORDER BY, with an index that gives the order and without, over several limits
    for limit in [1, 10, 100, 1000] {
        add(
            "order",
            format!("key_{limit}"),
            format!("SELECT id, status, amount FROM events ORDER BY id DESC LIMIT {limit}"),
        );
        add(
            "order",
            format!("index_{limit}"),
            format!("SELECT code, id, title FROM events ORDER BY code, id LIMIT {limit}"),
        );
        add(
            "order",
            format!("none_{limit}"),
            format!("SELECT id, status, amount FROM events ORDER BY amount DESC, id LIMIT {limit}"),
        );
        add(
            "order",
            format!("none_wide_{limit}"),
            format!("SELECT * FROM events ORDER BY c3, id LIMIT {limit}"),
        );
        add(
            "order",
            format!("filtered_{limit}"),
            format!(
                "SELECT id, ts FROM events WHERE status = 'failed' ORDER BY ts DESC, id LIMIT {limit}"
            ),
        );
        add(
            "order",
            format!("grp_{limit}"),
            format!("SELECT id, code FROM events WHERE grp = 42 ORDER BY code, id LIMIT {limit}"),
        );
        add(
            "order",
            format!("rare_{limit}"),
            format!(
                "SELECT id, code FROM events WHERE c1 = 3 AND c2 = 5 ORDER BY id DESC LIMIT {limit}"
            ),
        );
    }
    add(
        "order",
        "sort_all_narrow".into(),
        format!(
            "SELECT id FROM events WHERE code < {} ORDER BY amount, id",
            (n / 5).min(200_000)
        ),
    );

    // LIKE, strftime, and other functions on every row
    let functions = [
        ("like_prefix", "title LIKE 'event 12%'"),
        ("like_contains", "title LIKE '%77 of%'"),
        ("like_long", "body LIKE '%x1234%'"),
        ("like_none", "title LIKE 'zzz%'"),
        ("strftime_eq", "strftime('%m', ts) = '03'"),
        ("date_range", "ts >= '2024-03-01' AND ts < '2024-04-01'"),
        ("date_fn", "date(ts) = '2024-03-15'"),
        ("substr", "substr(c4, 5) = '17'"),
        ("length", "length(title) > 22"),
        ("lower", "lower(status) = 'failed'"),
        ("arithmetic", "(qty * amount) % 97 < 3"),
        ("case", "CASE WHEN flag = 1 THEN amount ELSE c3 END > 900"),
        ("in_text", "region IN ('region-1', 'region-5', 'region-9')"),
        ("or", "qty = 7 OR c2 = 11"),
    ];
    for (f, cond) in functions {
        add(
            "function",
            format!("{f}_count"),
            format!("SELECT count(*) FROM events WHERE {cond}"),
        );
        add(
            "function",
            format!("{f}_group"),
            format!(
                "SELECT region, count(*), sum(amount) FROM events WHERE {cond} GROUP BY region ORDER BY region"
            ),
        );
        add(
            "function",
            format!("{f}_first"),
            format!("SELECT id, title FROM events WHERE {cond} ORDER BY id LIMIT 10"),
        );
    }

    // joins of two and three tables, whole or selective
    let wheres = [
        ("all", String::new()),
        ("session", format!("WHERE m.session = {} ", sessions / 5)),
        ("key1k", "WHERE m.id <= 1000 ".into()),
        ("tenth", format!("WHERE m.id > {} ", n - n / 10)),
        ("fact", "WHERE m.kind = 'fact' ".into()),
        ("hot", "WHERE m.hits > 8 ".into()),
    ];
    for (w, cond) in &wheres {
        add(
            "join",
            format!("agent_team_{w}"),
            format!(
                "SELECT a.team, count(*), sum(m.importance) FROM memories m JOIN agents a ON a.name = m.agent {cond}GROUP BY a.team ORDER BY a.team"
            ),
        );
        add(
            "join",
            format!("notes_{w}"),
            format!(
                "SELECT m.kind, count(*), sum(x.score) FROM memories m JOIN notes x ON x.memory_id = m.id {cond}GROUP BY m.kind ORDER BY m.kind"
            ),
        );
        add(
            "join",
            format!("three_{w}"),
            format!(
                "SELECT a.team, x.tag, count(*) FROM memories m JOIN agents a ON a.name = m.agent JOIN notes x ON x.memory_id = m.id {cond}GROUP BY a.team, x.tag ORDER BY a.team, x.tag"
            ),
        );
        add(
            "join",
            format!("rows_{w}"),
            format!(
                "SELECT m.id, x.id, x.score FROM memories m JOIN notes x ON x.memory_id = m.id {cond}ORDER BY m.id, x.id LIMIT 100"
            ),
        );
        let and = if cond.is_empty() {
            "WHERE".to_string()
        } else {
            format!("{cond}AND")
        };
        add(
            "join",
            format!("exists_{w}"),
            format!(
                "SELECT count(*) FROM memories m {and} EXISTS (SELECT 1 FROM notes x WHERE x.memory_id = m.id AND x.score > 50)"
            ),
        );
        add(
            "join",
            format!("not_exists_{w}"),
            format!(
                "SELECT count(*) FROM memories m {and} NOT EXISTS (SELECT 1 FROM notes x WHERE x.memory_id = m.id)"
            ),
        );
        add(
            "join",
            format!("left_{w}"),
            format!(
                "SELECT count(*), count(x.id), max(x.score) FROM memories m LEFT JOIN notes x ON x.memory_id = m.id {cond}"
            ),
        );
    }
    for k in [10, 1000] {
        add(
            "join",
            format!("metrics_memories_{k}"),
            format!(
                "SELECT m.kind, count(*), avg(s.value) FROM metrics s JOIN memories m ON m.id = s.id WHERE s.id <= {k} GROUP BY m.kind ORDER BY m.kind"
            ),
        );
    }
    add("join", "metrics_memories_all".into(), "SELECT m.kind, count(*), avg(s.value) FROM metrics s JOIN memories m ON m.id = s.id GROUP BY m.kind ORDER BY m.kind".into());
    add("join", "subquery_per_agent".into(), "SELECT a.id, (SELECT count(*) FROM metrics s WHERE s.sensor = a.id) AS c FROM agents a WHERE a.id < 20 ORDER BY a.id".into());
    add("join", "in_subquery".into(), "SELECT count(*), sum(importance) FROM memories WHERE id IN (SELECT memory_id FROM notes WHERE score > 95)".into());

    // windows
    let sources = [
        ("events_all", "events", String::new(), "grp", "amount"),
        (
            "events_tenth",
            "events",
            format!("WHERE code < {} ", n / 10),
            "region",
            "amount",
        ),
        (
            "events_grp",
            "events",
            "WHERE grp = 7 ".into(),
            "status",
            "amount",
        ),
        (
            "memories_all",
            "memories",
            String::new(),
            "agent",
            "importance",
        ),
        (
            "memories_session",
            "memories",
            format!("WHERE session = {} ", sessions / 7),
            "kind",
            "importance",
        ),
        (
            "metrics_sensor",
            "metrics",
            "WHERE sensor = 9 ".into(),
            "sensor",
            "value",
        ),
    ];
    for (s, table, cond, part, value) in &sources {
        let calls = [
            (
                "row_number",
                format!("row_number() OVER (PARTITION BY {part} ORDER BY {value} DESC, id)"),
            ),
            (
                "rank",
                format!("rank() OVER (PARTITION BY {part} ORDER BY {value})"),
            ),
            (
                "running",
                format!(
                    "sum({value}) OVER (PARTITION BY {part} ORDER BY id ROWS UNBOUNDED PRECEDING)"
                ),
            ),
            (
                "lag",
                format!("{value} - lag({value}) OVER (PARTITION BY {part} ORDER BY id)"),
            ),
            ("global", "row_number() OVER (ORDER BY id)".to_string()),
        ];
        for (c, call) in &calls {
            add(
                "window",
                format!("{s}_{c}_agg"),
                format!("SELECT count(*), max(v) FROM (SELECT {call} AS v FROM {table} {cond}) q"),
            );
        }
        add(
            "window",
            format!("{s}_top"),
            format!(
                "SELECT {part}, id FROM (SELECT {part}, id, row_number() OVER (PARTITION BY {part} ORDER BY {value} DESC, id) AS r FROM {table} {cond}) q WHERE r <= 2 ORDER BY {part}, id"
            ),
        );
    }

    // set operations, DISTINCT, and CTEs
    for (w, cond) in [
        ("all", String::new()),
        ("tenth", format!("AND code < {} ", n / 10)),
        ("grp", "AND grp = 3 ".into()),
    ] {
        add(
            "set",
            format!("union_{w}"),
            format!(
                "SELECT c2 FROM events WHERE amount > 900 {cond}UNION SELECT c2 FROM events WHERE qty = 1 {cond}ORDER BY 1"
            ),
        );
        add(
            "set",
            format!("union_all_{w}"),
            format!(
                "SELECT count(*), sum(amount) FROM (SELECT amount FROM events WHERE qty = 2 {cond}UNION ALL SELECT amount FROM events WHERE qty = 3 {cond}) q"
            ),
        );
        add(
            "set",
            format!("intersect_{w}"),
            format!(
                "SELECT grp FROM events WHERE flag = 1 {cond}INTERSECT SELECT grp FROM events WHERE status = 'done' {cond}ORDER BY 1"
            ),
        );
        add(
            "set",
            format!("except_{w}"),
            format!(
                "SELECT grp FROM events WHERE flag = 1 {cond}EXCEPT SELECT grp FROM events WHERE status = 'done' {cond}ORDER BY 1"
            ),
        );
        add(
            "set",
            format!("distinct_{w}"),
            format!("SELECT DISTINCT region, status FROM events WHERE 1 = 1 {cond}ORDER BY 1, 2"),
        );
        add(
            "set",
            format!("cte_{w}"),
            format!(
                "WITH x AS (SELECT grp, sum(amount) AS s FROM events WHERE flag = 0 {cond}GROUP BY grp) SELECT count(*), max(s), avg(s) FROM x"
            ),
        );
    }

    // Cypher: nodes, their neighbours, and aggregates over the graph
    let people = (n / 10).max(100);
    let one = people / 3;
    let shares = [
        ("one", format!("p.id = {one}")),
        ("h100", "p.id <= 100".to_string()),
        ("tenth", format!("p.id <= {}", people / 10)),
        ("city", "p.city = 'city-7'".to_string()),
        ("age", "p.age > 60".to_string()),
        ("all", "p.id > 0".to_string()),
    ];
    for (w, cond) in &shares {
        add(
            "cypher_node",
            format!("props_{w}"),
            format!(
                "MATCH (p:person) WHERE {cond} RETURN p.id, p.name, p.age ORDER BY p.id LIMIT 100"
            ),
        );
        add(
            "cypher_node",
            format!("by_city_{w}"),
            format!(
                "MATCH (p:person) WHERE {cond} RETURN p.city, count(*), avg(p.age) ORDER BY p.city"
            ),
        );
        add(
            "cypher_hop",
            format!("names_{w}"),
            format!(
                "MATCH (p:person)-[:knows]->(q:person) WHERE {cond} RETURN p.id, q.id, q.name ORDER BY p.id, q.id LIMIT 100"
            ),
        );
        add(
            "cypher_hop",
            format!("degree_{w}"),
            format!(
                "MATCH (p:person)-[:knows]->(q:person) WHERE {cond} RETURN p.id, count(q) AS d ORDER BY d DESC, p.id LIMIT 10"
            ),
        );
        add(
            "cypher_hop",
            format!("group_{w}"),
            format!(
                "MATCH (p:person)-[k:knows]->(q:person) WHERE {cond} RETURN q.city, count(*), max(k.since) ORDER BY q.city"
            ),
        );
        add(
            "cypher_hop",
            format!("likes_{w}"),
            format!(
                "MATCH (p:person)-[l:likes]->(t:topic) WHERE {cond} RETURN t.label, sum(l.weight) AS s ORDER BY s DESC, t.label LIMIT 10"
            ),
        );
        add(
            "cypher_path",
            format!("two_count_{w}"),
            format!(
                "MATCH (p:person)-[:knows]->(q:person)-[:knows]->(r:person) WHERE {cond} RETURN count(*)"
            ),
        );
        add(
            "cypher_path",
            format!("two_group_{w}"),
            format!(
                "MATCH (p:person)-[:knows]->(q:person)-[:knows]->(r:person) WHERE {cond} RETURN r.city, count(DISTINCT p.id) ORDER BY r.city"
            ),
        );
        add(
            "cypher_path",
            format!("friends_topics_{w}"),
            format!(
                "MATCH (p:person)-[:knows]->(q:person)-[:likes]->(t:topic) WHERE {cond} RETURN t.label, count(*) AS c ORDER BY c DESC, t.label LIMIT 10"
            ),
        );
    }
    add(
        "cypher_node",
        "count_person".into(),
        "MATCH (p:person) RETURN count(*)".into(),
    );
    add(
        "cypher_hop",
        "count_knows".into(),
        "MATCH (:person)-[k:knows]->(:person) RETURN count(k)".into(),
    );
    add(
        "cypher_hop",
        "count_by_since".into(),
        "MATCH (:person)-[k:knows]->(:person) RETURN k.since, count(*) ORDER BY k.since".into(),
    );
    add(
        "cypher_path",
        "var_two".into(),
        format!("MATCH (p:person {{id: {one}}})-[:knows*1..2]->(q:person) RETURN count(*)"),
    );
    add(
        "cypher_path",
        "three_from_one".into(),
        format!(
            "MATCH (p:person {{id: {one}}})-[:knows]->()-[:knows]->()-[:knows]->(q:person) RETURN q.city, count(*) ORDER BY q.city"
        ),
    );
    out
}

/// The statements of a file of `family<TAB>name<TAB>statement` lines.
pub fn from_file(path: &str) -> R<Vec<Shape>> {
    std::fs::read_to_string(path)?
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let mut parts = l.splitn(3, '\t');
            let (Some(family), Some(name), Some(text)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(format!("not family, name, and statement: {l}").into());
            };
            Ok(Shape {
                family: family.into(),
                name: name.into(),
                text: text.into(),
                cypher: text.trim_start().starts_with("MATCH"),
            })
        })
        .collect()
}

/// A database from a file of statements, one a line, and its copy.
pub fn load(path: &str, setup: &str) -> R<()> {
    let db = Database::open(path)?;
    for line in std::fs::read_to_string(setup)?
        .lines()
        .filter(|l| !l.trim().is_empty())
    {
        db.execute_batch(line).map_err(|e| format!("{e}: {line}"))?;
    }
    db.execute_batch("ANALYZE")?;
    let started = Instant::now();
    ask_copy(&db)?;
    println!("copy_ready_ns {}", started.elapsed().as_nanos());
    Ok(())
}

/// A read of the copy, which builds it where there is none: of the first of the fixture's own tables.
fn ask_copy(db: &Database) -> R<()> {
    let tables = db.query_on(
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%humemdb%' LIMIT 1",
        &[],
        Engine::Sqlite,
    )?;
    let table = match tables.rows.to_values().first().map(|r| r[0].clone()) {
        Some(Value::Text(t)) => t.to_string(),
        other => return Err(format!("no table: {other:?}").into()),
    };
    let copy = db.query_on(
        &format!("SELECT count(*) FROM \"{table}\""),
        &[],
        Engine::DuckDb,
    )?;
    if copy.engine != Engine::DuckDb {
        return Err(format!("the copy does not answer: {}", copy.reason).into());
    }
    Ok(())
}

/// `sql` with each `?N` written as `?`, and how many there are: the values are all in the text, so any will do.
fn positional(sql: &str) -> (String, usize) {
    let (mut out, mut count, mut quoted) = (String::new(), 0, false);
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(c);
        quoted ^= c == '\'';
        if c == '?' && !quoted {
            count += 1;
            while chars.peek().is_some_and(char::is_ascii_digit) {
                chars.next();
            }
        }
    }
    (out, count)
}

struct Answer {
    ns: f64,
    engine: &'static str,
    reason: String,
    rows: Vec<String>,
    cols: usize,
    /// The memory peak at the end of the call, before the harness makes text of the rows.
    peak_kb: u64,
}

/// One call. `forced` names the engine; without it the router chooses.
fn call(db: &Database, shape: &Shape, forced: Option<Engine>) -> R<Answer> {
    let started = Instant::now();
    let (rows, reason) = match (shape.cypher, forced) {
        (false, None) => {
            let r = db.query_routed(&shape.text, &[])?;
            (r.rows, r.reason.into_owned())
        }
        (false, Some(e)) => {
            let r = db.query_on(&shape.text, &[], e)?;
            (r.rows, r.reason.into_owned())
        }
        (true, None) => (db.cypher(&shape.text, &[])?, String::new()),
        (true, Some(e)) => {
            let r = db.cypher_on(&shape.text, &[], e)?;
            (r.rows, r.reason.into_owned())
        }
    };
    let ns = started.elapsed().as_nanos() as f64;
    let peak_kb = status_kb("VmHWM");
    let engine = rows.engine();
    let values = rows.to_values();
    Ok(Answer {
        ns,
        engine,
        reason,
        peak_kb,
        cols: values.first().map_or(0, Vec::len),
        rows: values.iter().map(|r| format!("{r:?}")).collect(),
    })
}

/// Whether the order of the rows is part of the answer: an `ORDER BY` outside every pair of parentheses (that of a
/// window or a subquery orders no result).
fn ordered(text: &str) -> bool {
    let (mut outer, mut depth) = (String::new(), 0_i32);
    for c in text.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            c if depth == 0 => outer.push(c),
            _ => {}
        }
    }
    outer.contains("ORDER BY")
}

/// The rows as the statement promises them: in order with `ORDER BY`, as a set without.
fn answer(shape: &Shape, rows: &[String]) -> Vec<String> {
    let mut rows = rows.to_vec();
    if !ordered(&shape.text) {
        rows.sort();
    }
    rows
}

/// A value of `/proc/self/status` in KiB; 0 where there is none.
fn status_kb(key: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix(key)?.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}

/// Starts the memory peak again at what is resident now (Linux), and says what that is.
fn reset_peak() -> u64 {
    // without the reset the peak is that of the process, which `rss_kb` beside it shows
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    status_kb("VmRSS")
}

struct Arm {
    median: f64,
    first: f64,
    times: Vec<f64>,
    engine: &'static str,
    same: bool,
    rss_kb: u64,
    peak_kb: u64,
}

impl Arm {
    fn json(&self, name: &str) -> String {
        let times: Vec<String> = self.times.iter().map(|t| format!("{t:.0}")).collect();
        format!(
            "\"{name}_ns\":{:.0},\"{name}_first_ns\":{:.0},\"{name}_times\":[{}],\"{name}_rss_kb\":{},\"{name}_peak_kb\":{}",
            self.median,
            self.first,
            times.join(","),
            self.rss_kb,
            self.peak_kb
        )
    }
}

/// The times of one arm: a call that warms it, then the timed ones, and whether every call gave `want`.
fn arm(db: &Database, shape: &Shape, forced: Option<Engine>, want: &[String]) -> R<Arm> {
    let rss_kb = reset_peak();
    let first = call(db, shape, forced)?;
    let mut same = answer(shape, &first.rows) == want;
    let (mut times, mut on_copy) = (Vec::new(), 0);
    for _ in 0..samples(first.ns) {
        let next = call(db, shape, forced)?;
        same &= answer(shape, &next.rows) == want;
        on_copy += usize::from(next.engine == "duckdb");
        times.push(next.ns);
    }
    let engine = if on_copy * 2 > times.len() {
        "duckdb"
    } else {
        "sqlite"
    };
    Ok(Arm {
        median: median(times.clone()),
        first: first.ns,
        times,
        engine,
        same,
        rss_kb,
        // the first call's: later ones stand on the text that the harness made of the rows before them
        peak_kb: first.peak_kb,
    })
}

/// What SQLite's virtual machine did for one run of `sql`, whatever the machine: steps, rows stepped over in full
/// scans, sorts, and rows put into indexes it made for the statement. `null` where plain SQLite cannot run the text
/// (the SQL of a Cypher read may call functions of HumemDB's connection).
fn work(path: &str, sql: &str, params: usize) -> String {
    use rusqlite::StatementStatus::{AutoIndex, FullscanStep, Sort, VmStep};
    let counted = || -> rusqlite::Result<String> {
        let c = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let mut st = c.prepare(sql)?;
        {
            let mut rows = st.query(rusqlite::params_from_iter(std::iter::repeat_n(
                1_i64, params,
            )))?;
            while rows.next()?.is_some() {}
        }
        Ok(format!(
            "{{\"vm_steps\":{},\"fullscan_steps\":{},\"sorts\":{},\"autoindex\":{}}}",
            st.get_status(VmStep),
            st.get_status(FullscanStep),
            st.get_status(Sort),
            st.get_status(AutoIndex)
        ))
    };
    counted().unwrap_or_else(|_| "null".into())
}

/// A read that the router keeps from the copy, run on the copy all the same: its time, and whether DuckDB's answer is
/// SQLite's. It says what the safety rules cost. `null` where DuckDB does not take the text.
fn unsafe_duck(
    db: &Database,
    shape: &Shape,
    sql: &str,
    params: &[Value],
    want: &[String],
) -> String {
    let run = || -> R<String> {
        let mut times = Vec::new();
        let mut rows = Vec::new();
        let started = Instant::now();
        db.analytical_internal(sql, params)?;
        for _ in 0..samples(started.elapsed().as_nanos() as f64).min(9) {
            let started = Instant::now();
            let got = db.analytical_internal(sql, params)?;
            times.push(started.elapsed().as_nanos() as f64);
            rows = got.to_values().iter().map(|r| format!("{r:?}")).collect();
        }
        Ok(format!(
            "{{\"ns\":{:.0},\"same\":{}}}",
            median(times),
            answer(shape, &rows) == want
        ))
    };
    run().unwrap_or_else(|_| "null".into())
}

/// The time of the first call of `f` and the median of 20 more, ns.
fn cost(mut f: impl FnMut() -> R<()>) -> R<(f64, f64)> {
    let mut times = Vec::new();
    for _ in 0..21 {
        let started = Instant::now();
        f()?;
        times.push(started.elapsed().as_nanos() as f64);
    }
    Ok((times[0], median(times.split_off(1))))
}

/// A fixed read on each engine, the same on every machine and fixture: what a model needs to move between machines.
fn machine(path: &str, threads: u32) -> R<(f64, f64)> {
    const LITE: &str = "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 200000) SELECT i % 100, count(*), sum(i) FROM s GROUP BY 1";
    let db = open(path, threads)?;
    let lite = cost(|| {
        db.query_on(LITE, &[], Engine::Sqlite)?;
        Ok(())
    })?;
    let duck = cost(|| {
        db.analytical_internal(
            "SELECT i % 100, count(*), sum(i) FROM range(5000000) t(i) GROUP BY 1",
            &[],
        )?;
        Ok(())
    })?;
    Ok((lite.1, duck.1))
}

fn open(path: &str, threads: u32) -> R<Database> {
    let db = Database::open(path)?;
    ask_copy(&db)?;
    db.analytical_internal(&format!("SET threads = {threads}"), &[])?;
    let set = db
        .analytical_internal("SELECT current_setting('threads')", &[])?
        .to_values()[0][0]
        .clone();
    if !matches!(set, Value::Integer(t) if t == i64::from(threads)) {
        return Err(format!("DuckDB has {set:?} threads, not {threads}").into());
    }
    Ok(db)
}

fn measure(path: &str, shape: &Shape, threads: u32) -> R<String> {
    let db = open(path, threads)?;
    // what SQLite runs: for Cypher the SQL of its one query step
    let (sql, params) = if shape.cypher {
        let explain = db.explain(&shape.text, &[])?;
        let steps: Vec<&String> = explain
            .steps
            .iter()
            .filter_map(|s| s.sql.as_ref())
            .collect();
        let [one] = steps.as_slice() else {
            return Err(format!("{} SQL steps, not one", steps.len()).into());
        };
        let (sql, count) = positional(one);
        (sql, vec![Value::Integer(1); count])
    } else {
        (shape.text.clone(), Vec::new())
    };
    // what it costs to get the plan and the estimate, before anything else has seen the statement
    let explain = format!("EXPLAIN QUERY PLAN {sql}");
    let mut rows = Vec::new();
    let (plan_first, plan_ns) = cost(|| {
        rows = db
            .query_on(&explain, &params, Engine::Sqlite)?
            .rows
            .to_values();
        Ok(())
    })?;
    // each row of the plan: its id, its parent, and its text
    let plan: Vec<String> = rows
        .iter()
        .map(|r| match (r.first(), r.get(1), r.last()) {
            (Some(Value::Integer(id)), Some(Value::Integer(parent)), Some(Value::Text(t))) => {
                format!("[{id},{parent},{}]", json(t))
            }
            _ => json(&format!("{r:?}")),
        })
        .collect();
    let mut estimate = String::new();
    let (estimate_first, estimate_ns) = cost(|| {
        estimate = db.route_estimate(&sql, &params)?;
        Ok(())
    })?;
    // the router's first read comes first: no forced call of this statement has been seen by it
    let first = call(&db, shape, None)?;
    let want = answer(shape, &first.rows);
    let bytes: usize = first.rows.iter().map(String::len).sum();
    let routed = arm(&db, shape, None, &want)?;
    // each forced engine on a handle of its own, so that its first call is the first of the statement there
    let lite = arm(&open(path, threads)?, shape, Some(Engine::Sqlite), &want)?;
    let other = open(path, threads)?;
    let tried = arm(&other, shape, Some(Engine::DuckDb), &want)?;
    // a read that the copy refuses runs on SQLite, whatever was asked for
    let eligible = tried.engine == "duckdb";
    let duck = eligible.then_some(tried);
    let why = call(&other, shape, Some(Engine::DuckDb))?.reason;
    let equal = routed.same && lite.same && duck.as_ref().is_none_or(|d| d.same);
    let counters = work(path, &sql, params.len());
    let refused = if eligible {
        "null".to_string()
    } else {
        unsafe_duck(&db, shape, &sql, &params, &want)
    };
    // a read that the copy refuses has no time there
    let duck_json = duck
        .as_ref()
        .map_or_else(|| "\"duckdb_ns\":null".to_string(), |d| d.json("duckdb"));
    Ok(format!(
        "\"eligible\":{eligible},\"equal\":{equal},\"work\":{counters},\"refused_duckdb\":{refused},{},{duck_json},{},\"engine\":\"{}\",\"first_engine\":\"{}\",\"first_ns\":{:.0},\"plan_first_ns\":{plan_first:.0},\"plan_ns\":{plan_ns:.0},\"estimate_first_ns\":{estimate_first:.0},\"estimate_ns\":{estimate_ns:.0},\"result_rows\":{},\"result_cols\":{},\"result_bytes\":{bytes},\"sql\":{},\"plan\":[{}],\"estimate\":{},\"first_reason\":{},\"duckdb_reason\":{}",
        lite.json("sqlite"),
        routed.json("routed"),
        routed.engine,
        first.engine,
        first.ns,
        first.rows.len(),
        first.cols,
        json(&sql),
        plan.join(","),
        json(&estimate),
        json(&first.reason),
        json(&why),
    ))
}

/// Measure every `of`-th statement from `from` on. One that fails is written with its error, and the run goes on.
pub fn run(
    path: &str,
    n: i64,
    (from, of): (usize, usize),
    threads: u32,
    rep: u32,
    out: &str,
    list: Vec<Shape>,
) -> R<()> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)?;
    let (mut done, mut failed, mut different, mut copied) = (0, 0, 0, 0);
    let (calib_lite, calib_duck) = machine(path, threads)?;
    for shape in list.iter().skip(from).step_by(of) {
        let started = Instant::now();
        let body = match measure(path, shape, threads) {
            Ok(body) => {
                done += 1;
                different += usize::from(body.contains("\"equal\":false"));
                copied += usize::from(body.contains("\"eligible\":true"));
                body
            }
            Err(e) => {
                failed += 1;
                format!("\"error\":{}", json(&e.to_string()))
            }
        };
        writeln!(
            file,
            "{{\"rows\":{n},\"threads\":{threads},\"rep\":{rep},\"pending\":0,\"calib_sqlite_ns\":{calib_lite:.0},\"calib_duckdb_ns\":{calib_duck:.0},\"family\":{},\"query\":{},\"cypher\":{},\"text\":{},\"took_s\":{:.2},{body}}}",
            json(&shape.family),
            json(&shape.name),
            shape.cypher,
            json(&shape.text),
            started.elapsed().as_secs_f64(),
        )?;
    }
    println!(
        "statements measured {done}, answered by the copy too {copied}, failed {failed}, with another answer {different}"
    );
    Ok(())
}
