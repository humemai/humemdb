//! Calibration study of `Database::query`'s automatic choice of engine (humemdb#616).
//!
//! `route-calibration make <db> <rows>` writes the fixture and builds its DuckDB copy.
//!
//! `route-calibration run <db> <rows> <group> <duckdb-threads> <rep> <out.jsonl>` measures the reads of one group
//! (`point`, `agg`, `joinwin`, or `held`, the reads that the fit does not see) and appends one JSON object per read:
//! the rule's estimate, the time on SQLite and on the copy, what `query_routed` chose and took, and whether the three
//! answers are equal. A read whose answers differ fails the run. `summarize.py` fits the constants and judges the rule.
//!
//! No change waits for the copy: the price of a catch-up is another study (`src/bin/catchup_large.rs`, #688).

use humemdb::{Database, Engine, Value};
use std::io::Write;
use std::time::Instant;

mod shapes;

type R<T> = Result<T, Box<dyn std::error::Error>>;

struct Read {
    set: &'static str,
    class: &'static str,
    name: &'static str,
    sql: &'static str,
    params: Vec<Value>,
}

/// Which group of claims a class belongs to.
fn group(read: &Read) -> &'static str {
    match (read.set, read.class) {
        ("held", _) => "held",
        (_, "lookup" | "range") => "point",
        (_, "group" | "setop") => "agg",
        _ => "joinwin",
    }
}

/// The reads for a fixture of `n` rows. The `held` set is never fitted on: other statements, two of its tables are
/// read by no fitted statement in the same way.
#[rustfmt::skip]
fn reads(n: i64) -> Vec<Read> {
    let i = Value::Integer;
    let r = |set, class, name, sql, params| Read { set, class, name, sql, params };
    let f = |class, name, sql, params| r("fit", class, name, sql, params);
    let h = |class, name, sql, params| r("held", class, name, sql, params);
    vec![
        f("lookup", "memory_by_id", "SELECT agent, importance FROM memories WHERE id = ?", vec![i(n / 2)]),
        f("lookup", "session_count", "SELECT count(*) FROM memories WHERE session = ?", vec![i(7)]),
        f("lookup", "agent_by_name", "SELECT id, team FROM agents WHERE name = 'agent-500'", vec![]),
        f("range", "ids_1000", "SELECT count(*), sum(importance) FROM memories WHERE id BETWEEN ? AND ?", vec![i(n / 2), i(n / 2 + 999)]),
        f("range", "newest_quarter", "SELECT count(*), avg(importance) FROM memories WHERE id > ?", vec![i(n - n / 4)]),
        f("range", "newest_10", "SELECT id, agent, content FROM memories ORDER BY id DESC LIMIT 10", vec![]),
        f("range", "session_recent", "SELECT id, content FROM memories WHERE session = ? ORDER BY created DESC, id DESC LIMIT 20", vec![i(7)]),

        f("group", "count_all", "SELECT count(*) FROM memories", vec![]),
        f("group", "by_agent", "SELECT agent, count(*), sum(importance) FROM memories GROUP BY agent ORDER BY agent", vec![]),
        f("group", "by_kind_day", "SELECT kind, day, count(*), avg(importance), max(hits) FROM memories GROUP BY kind, day ORDER BY kind, day", vec![]),
        f("group", "filter", "SELECT agent, count(*) FILTER (WHERE importance > 0.5), sum(importance) FILTER (WHERE hits > 3) FROM memories GROUP BY agent ORDER BY agent", vec![]),
        f("group", "where_few", "SELECT kind, count(*) FROM memories WHERE hits > 8 GROUP BY kind ORDER BY kind", vec![]),
        f("group", "by_month", "SELECT strftime('%Y-%m', created, 'unixepoch') AS m, count(*), sum(hits) FROM memories GROUP BY 1 ORDER BY 1", vec![]),

        f("setop", "union", "SELECT agent FROM memories WHERE importance > 0.9 UNION SELECT agent FROM memories WHERE hits > 8 ORDER BY 1", vec![]),
        f("setop", "intersect", "SELECT agent FROM memories WHERE kind = 'fact' INTERSECT SELECT agent FROM memories WHERE hits = 0 ORDER BY 1", vec![]),
        f("setop", "except_by_id", "SELECT count(*) FROM (SELECT id FROM memories WHERE hits = 1 EXCEPT SELECT memory_id FROM notes) q", vec![]),
        f("setop", "with_union_all", "WITH x AS (SELECT agent, importance FROM memories WHERE day < 10) SELECT 'a' AS part, count(*), sum(importance) FROM x UNION ALL SELECT 'b', count(*), max(importance) FROM x WHERE importance > 0.5 ORDER BY 1", vec![]),

        f("join", "by_team", "SELECT a.team, count(*), sum(m.importance) FROM memories m JOIN agents a ON a.name = m.agent GROUP BY a.team ORDER BY a.team", vec![]),
        f("join", "notes_by_kind", "SELECT m.kind, count(*), sum(x.score) FROM notes x JOIN memories m ON m.id = x.memory_id GROUP BY m.kind ORDER BY m.kind", vec![]),
        f("join", "with_a_note", "SELECT count(*) FROM memories m WHERE EXISTS (SELECT 1 FROM notes x WHERE x.memory_id = m.id AND x.score > 50)", vec![]),
        f("join", "session_notes", "SELECT m.id, x.score FROM memories m JOIN notes x ON x.memory_id = m.id WHERE m.session = ? ORDER BY m.id, x.id", vec![i(7)]),

        f("window", "newest_per_agent", "SELECT agent, id FROM (SELECT agent, id, row_number() OVER (PARTITION BY agent ORDER BY created DESC, id DESC) AS rn FROM memories) q WHERE rn = 1 ORDER BY agent", vec![]),
        f("window", "number_all", "SELECT count(*), max(rn) FROM (SELECT row_number() OVER (ORDER BY created, id) AS rn FROM memories) q", vec![]),
        f("window", "gap_to_previous", "SELECT agent, max(gap) FROM (SELECT agent, created - lag(created) OVER (PARTITION BY agent ORDER BY created, id) AS gap FROM memories) q GROUP BY agent ORDER BY agent", vec![]),
        f("window", "running_total", "SELECT count(*), max(t) FROM (SELECT sum(importance) OVER (PARTITION BY agent ORDER BY id ROWS UNBOUNDED PRECEDING) AS t FROM memories) q", vec![]),
        f("window", "top3", "SELECT agent, id FROM (SELECT agent, id, rank() OVER (PARTITION BY agent ORDER BY importance DESC) AS r FROM memories) q WHERE r <= 3 ORDER BY agent, id", vec![]),

        h("lookup", "metric_by_id", "SELECT sensor, value FROM metrics WHERE id = ?", vec![i(n / 4)]),
        h("lookup", "notes_of_memory", "SELECT id, score, tag FROM notes WHERE memory_id = ? ORDER BY id", vec![i(98)]),
        h("range", "sensor_window", "SELECT count(*), min(value), max(value) FROM metrics WHERE sensor = ? AND ts BETWEEN ? AND ?", vec![i(3), i(1_700_000_000), i(1_700_000_000 + n / 8)]),
        h("range", "sensor_latest", "SELECT ts, value FROM metrics WHERE sensor = ? ORDER BY ts DESC LIMIT 5", vec![i(3)]),
        h("group", "by_sensor", "SELECT sensor, count(*), avg(value), min(ts) FROM metrics GROUP BY sensor ORDER BY sensor", vec![]),
        h("group", "by_hour", "SELECT ts / 3600 AS hour, max(value), min(value), sum(value) FROM metrics GROUP BY 1 ORDER BY 1", vec![]),
        h("group", "frequent_tags", "SELECT tag, count(*), sum(score) FROM notes GROUP BY tag HAVING count(*) > 1 ORDER BY count(*) DESC, tag", vec![]),
        h("setop", "both_extremes", "SELECT sensor FROM metrics WHERE value > 900 INTERSECT SELECT sensor FROM metrics WHERE value < 100 ORDER BY 1", vec![]),
        h("setop", "scored_or_important", "SELECT count(*) FROM (SELECT memory_id FROM notes WHERE score > 90 UNION SELECT id FROM memories WHERE importance > 0.99) q", vec![]),
        h("join", "notes_by_team", "SELECT a.team, count(*), max(x.score) FROM notes x JOIN memories m ON m.id = x.memory_id JOIN agents a ON a.name = m.agent GROUP BY a.team ORDER BY a.team", vec![]),
        h("join", "metrics_by_team", "SELECT a.team, count(*), sum(s.value) FROM metrics s JOIN agents a ON a.id = s.sensor + 1 GROUP BY a.team ORDER BY a.team", vec![]),
        h("window", "sensor_running_sum", "SELECT count(*), max(t) FROM (SELECT sum(value) OVER (PARTITION BY sensor ORDER BY ts, id ROWS UNBOUNDED PRECEDING) AS t FROM metrics) q", vec![]),
        h("window", "next_score", "SELECT tag, max(step) FROM (SELECT tag, lead(score) OVER (PARTITION BY tag ORDER BY id) - score AS step FROM notes) q GROUP BY tag ORDER BY tag", vec![]),
        h("window", "agents_dense_rank", "SELECT agent, total, dense_rank() OVER (ORDER BY total DESC) AS r FROM (SELECT agent, sum(hits) AS total FROM memories GROUP BY agent) q ORDER BY agent", vec![]),
    ]
}

/// The fixture, deterministic: the same rows on every host.
fn make(path: &str, n: i64) -> R<()> {
    make_with(path, n, "")
}

/// [`make`] with the tables of `more` added before the copy is built.
fn make_with(path: &str, n: i64, more: &str) -> R<()> {
    let db = Database::open(path)?;
    let numbers = |k: i64| {
        format!("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {k})")
    };
    db.execute_batch(&format!(
        "CREATE TABLE memories (id INTEGER PRIMARY KEY, agent TEXT, session INTEGER, created INTEGER, day INTEGER, kind TEXT, importance REAL, hits INTEGER, content TEXT);
         CREATE TABLE agents (id INTEGER PRIMARY KEY, name TEXT UNIQUE, team INTEGER);
         CREATE TABLE notes (id INTEGER PRIMARY KEY, memory_id INTEGER, score INTEGER, tag TEXT);
         CREATE TABLE metrics (id INTEGER PRIMARY KEY, sensor INTEGER, ts INTEGER, value REAL);
         {all} INSERT INTO memories SELECT i, 'agent-' || (i * 7919 % 1000), i * 131 % {sessions}, 1700000000 + i * 37 % 10000019, i * 31 % 30,
             CASE i % 4 WHEN 0 THEN 'fact' WHEN 1 THEN 'event' WHEN 2 THEN 'task' ELSE 'note' END,
             (i * 7907 % 10007) / 10007.0, i * 13 % 10, 'the user said something worth keeping, number ' || i FROM s;
         {agents} INSERT INTO agents SELECT i, 'agent-' || (i - 1), i % 17 FROM s;
         {quarter} INSERT INTO notes SELECT i, i * 97 % {n} + 1, i * 7907 % 101, 'tag-' || (i % 50) FROM s;
         {half} INSERT INTO metrics SELECT i, i % 200, 1700000000 + i, (i * 7919 % 10000) / 10.0 FROM s;
         CREATE INDEX memories_session ON memories (session, created);
         CREATE INDEX notes_memory ON notes (memory_id);
         CREATE INDEX metrics_sensor ON metrics (sensor, ts);
         {more}
         ANALYZE;",
        all = numbers(n),
        agents = numbers(1000),
        quarter = numbers(n / 4),
        half = numbers(n / 2),
        sessions = n / 50 + 1,
    ))?;
    let copy = db.query_on("SELECT count(*) FROM agents", &[], Engine::DuckDb)?;
    if copy.engine != Engine::DuckDb {
        return Err(format!("the copy was not built: {}", copy.reason).into());
    }
    Ok(())
}

fn json(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// One call: its time in ns, its answer as text, the engine, and the reason.
fn call(db: &Database, read: &Read, engine: Option<Engine>) -> R<(f64, String, Engine, String)> {
    let started = Instant::now();
    let routed = match engine {
        Some(e) => db.query_on(read.sql, &read.params, e)?,
        None => db.query_routed(read.sql, &read.params)?,
    };
    let ns = started.elapsed().as_nanos() as f64;
    Ok((
        ns,
        format!("{:?}", routed.rows.to_values()),
        routed.engine,
        routed.reason.into_owned(),
    ))
}

/// How many timed calls follow a first call of `ns`.
fn samples(ns: f64) -> usize {
    match ns {
        t if t > 1e9 => 1,
        t if t > 5e7 => 3,
        t if t > 1e6 => 9,
        _ => 200,
    }
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

/// The median time of a forced engine, after one call that warms it; the engine that answered, the answer, and whether
/// every timed call gave it too (compared outside the timed interval).
fn forced(db: &Database, read: &Read, engine: Engine) -> R<(f64, String, Engine, String, bool)> {
    let (first, answer, ran, reason) = call(db, read, Some(engine))?;
    let (mut times, mut same) = (Vec::new(), true);
    for _ in 0..samples(first) {
        let (ns, again, e, _) = call(db, read, Some(engine))?;
        if e != ran {
            return Err(format!(
                "{}: the forced engine changed from {ran:?} to {e:?}",
                read.name
            )
            .into());
        }
        same &= again == answer;
        times.push(ns);
    }
    Ok((median(times), answer, ran, reason, same))
}

fn run(path: &str, n: i64, wanted: &str, threads: u32, rep: u32, out: &str) -> R<()> {
    let db = Database::open(path)?;
    let copy = db.query_on("SELECT count(*) FROM agents", &[], Engine::DuckDb)?;
    if copy.engine != Engine::DuckDb {
        return Err(format!("the copy does not answer: {}", copy.reason).into());
    }
    // DuckDB's own setting, on the copy's connection; the value read back is what every line records
    db.analytical_internal(&format!("SET threads = {threads}"), &[])?;
    let set = db
        .analytical_internal("SELECT current_setting('threads')", &[])?
        .to_values()[0][0]
        .clone();
    if !matches!(set, Value::Integer(t) if t == i64::from(threads)) {
        return Err(format!("DuckDB has {set:?} threads, not {threads}").into());
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)?;
    let mut different = Vec::new();
    let chosen: Vec<Read> = reads(n)
        .into_iter()
        .filter(|r| wanted == "all" || group(r) == wanted)
        .collect();
    if chosen.is_empty() {
        return Err(format!("no read in group {wanted}").into());
    }
    for read in &chosen {
        let estimate = db.route_estimate(read.sql, &read.params)?;
        // the routed calls come first: no forced call of this statement has been seen by the router
        let (first_ns, first_answer, first_engine, first_reason) = call(&db, read, None)?;
        let (mut times, mut on_copy, mut routed_same) = (Vec::new(), 0, true);
        for _ in 0..samples(first_ns) {
            let (ns, answer, e, _) = call(&db, read, None)?;
            times.push(ns);
            on_copy += usize::from(e == Engine::DuckDb);
            routed_same &= answer == first_answer;
        }
        // the router may change its mind between calls: the engine of most of them
        let engine = if on_copy * 2 > times.len() {
            Engine::DuckDb
        } else {
            Engine::Sqlite
        };
        let (lite_ns, lite, _, _, lite_same) = forced(&db, read, Engine::Sqlite)?;
        let (duck_ns, duck, duck_ran, duck_reason, duck_same) = forced(&db, read, Engine::DuckDb)?;
        let eligible = duck_ran == Engine::DuckDb;
        let equal = routed_same && lite_same && duck_same && lite == duck && lite == first_answer;
        if !equal {
            different.push(read.name);
        }
        writeln!(
            file,
            "{{\"rows\":{n},\"threads\":{threads},\"rep\":{rep},\"set\":\"{}\",\"class\":\"{}\",\"query\":\"{}\",\"eligible\":{eligible},\"equal\":{equal},\"sqlite_ns\":{lite_ns:.0},\"duckdb_ns\":{duck_ns:.0},\"first_engine\":\"{first_engine:?}\",\"first_ns\":{first_ns:.0},\"engine\":\"{engine:?}\",\"routed_ns\":{:.0},\"estimate\":{},\"first_reason\":{},\"duckdb_reason\":{}}}",
            read.set,
            read.class,
            read.name,
            median(times),
            json(&estimate),
            json(&first_reason),
            json(&duck_reason),
        )?;
    }
    if !different.is_empty() {
        return Err(format!("the engines answer differently: {}", different.join(", ")).into());
    }
    Ok(())
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    match a.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["make", db, rows] => make(db, rows.parse()?),
        ["run", db, rows, group, threads, rep, out] => run(db, rows.parse()?, group, threads.parse()?, rep.parse()?, out),
        ["shapes-make", db, rows] => shapes::make(db, rows.parse()?),
        ["shapes-load", db, setup] => shapes::load(db, setup),
        ["shapes-list", rows] => {
            for s in shapes::shapes(rows.parse()?) {
                println!("{}\t{}\t{}", s.family, s.name, s.text);
            }
            Ok(())
        }
        ["shapes", db, rows, shard, threads, rep, out, file @ ..] if file.len() <= 1 => {
            let (from, of) = shard.split_once('/').ok_or("the shard is <i>/<n>")?;
            let n: i64 = rows.parse()?;
            let list = match file.first() {
                Some(f) => shapes::from_file(f)?,
                None => shapes::shapes(n),
            };
            shapes::run(db, n, (from.parse()?, of.parse()?), threads.parse()?, rep.parse()?, out, list)
        }
        _ => Err("usage: route-calibration make <db> <rows> | run <db> <rows> <group> <duckdb-threads> <rep> <out.jsonl>".into()),
    }
}
