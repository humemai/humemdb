//! The end-to-end scenario of humemdb#651: one agent-memory trace replayed against one arm.
//!
//! `route-scenario <tune|held> <rows> <sqlite|duckdb|router> <duckdb-threads> <work.db> <out.jsonl>`
//!
//! The trace (seeded, built on the fly, never stored) grows an empty database to `rows` rows over five
//! data models, with small write transactions, bursts, constant lookups, and at fixed points of the
//! growth ("checkpoints") the heavy reads of every model. The arms:
//!
//! * `sqlite`: every read on SQLite, by a program built without the feature `analytics`: no DuckDB, no
//!   copy, no engine choice. The program built with the feature refuses this arm: there, `Database::cypher` picks the engine
//!   itself, and an earlier version of this arm ran graph reads on DuckDB through it without saying so.
//! * `duckdb`: every read on the DuckDB copy as hand-written DuckDB SQL (catch-up before each read,
//!   charged to it); a read the copy cannot hold (a table that is not in it) runs on SQLite and is
//!   marked `avail:false`.
//! * `router`: every read on the engine HumemDB picks: `Database::query_routed`, and `Database::cypher` for a Cypher read
//!   (its `engine` is written as `auto`: the call does not say which engine answered).
//!
//! The oracle is not an arm: `summarize.py` takes, for each read, the faster of the `sqlite` and the
//! `duckdb` arm at the same position of the same trace, after the fact.
#[cfg(feature = "analytics")]
use humemdb::Engine;
use humemdb::{Database, Value};
use std::io::Write;
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error>>;

fn mix(x: u64, salt: u64) -> u64 {
    let mut z = x
        .wrapping_add(salt.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The two traces: the settings differ only in the mix, never in the models. `held` has more
/// analytics (more checkpoints) and bigger, rarer bursts.
struct Trace {
    seed: u64,
    checkpoints: u64,
    burst_every: u64,
    burst_rows: u64,
}

fn trace(name: &str) -> R<Trace> {
    Ok(match name {
        "tune" => Trace {
            seed: 2_026_121_801,
            checkpoints: 40,
            burst_every: 400,
            burst_rows: 400,
        },
        "held" => Trace {
            seed: 2_026_121_802,
            checkpoints: 80,
            burst_every: 1000,
            burst_rows: 4000,
        },
        // the time-series trace: only appended points, read alone (its own claims)
        "series" => Trace {
            seed: 2_026_121_803,
            checkpoints: 40,
            burst_every: 400,
            burst_rows: 400,
        },
        // the series reads at ten times the checkpoints (#783): all of them stay on SQLite, and the unused background
        // starts of the copy come fast enough for it to be given up well before 1M rows (at 160 checkpoints one run did and one did not)
        "series400" => Trace {
            seed: 2_026_121_804,
            checkpoints: 400,
            burst_every: 400,
            burst_rows: 400,
        },
        other => return Err(format!("trace `{other}`: tune, held, series or series400").into()),
    })
}

const T0: i64 = 1_700_000_000;
/// Rows of `topics`: one per 200 rows of the trace and at most 5,000, so that a small size is not mostly topics (the
/// same 5,000 as before from 1M rows up).
fn topics(total_rows: u64) -> i64 {
    (total_rows / 200).clamp(1, 5000) as i64
}
/// Shares of the rows: facts, readings, documents, key-values, graph (persons and their relationships).
const SHARE: [f64; 5] = [0.35, 0.25, 0.15, 0.05, 0.20];
const KINDS: [&str; 4] = ["fact", "plan", "chat", "note"];
const EDGES_PER_PERSON: u64 = 7;

/// The time-series trace: the layout of MMDBBench's HumemDB and SQLite classes (`points`, keyed
/// `(series, ts)`, `WITHOUT ROWID`, with an index on `ts`), and the same points in a rowid table with the
/// same two indexes, which is the only form the DuckDB copy can hold (it skips `WITHOUT ROWID` tables).
fn series_schema() -> String {
    "CREATE TABLE points (series INTEGER, ts INTEGER, v1 REAL, v2 REAL, v3 REAL, PRIMARY KEY (series, ts)) WITHOUT ROWID;
     CREATE INDEX points_ts ON points (ts);
     CREATE TABLE points_rowid (id INTEGER PRIMARY KEY, series INTEGER, ts INTEGER, v1 REAL, v2 REAL, v3 REAL);
     CREATE INDEX points_rowid_st ON points_rowid (series, ts);
     CREATE INDEX points_rowid_ts ON points_rowid (ts);"
        .into()
}

const SERIES: u64 = 1000;
/// One point every 10 s per series: point `i` of the trace is series `i % SERIES` at `T0 + (i / SERIES) * 10`.
fn point_ts(i: u64) -> i64 {
    T0 + (i / SERIES) as i64 * 10
}

fn write_points(db: &Database, from: u64, to: u64, seed: u64) -> R<()> {
    db.transaction(|tx| {
        for i in from..to {
            let x = mix(i, seed);
            let p = [
                Value::Integer((i % SERIES) as i64),
                Value::Integer(point_ts(i)),
                Value::Real((mix(x, 1) % 64000) as f64 / 16.0),
                Value::Real((mix(x, 2) % 64000) as f64 / 16.0),
                Value::Real((mix(x, 3) % 64000) as f64 / 16.0),
            ];
            tx.execute(
                "INSERT INTO points (series, ts, v1, v2, v3) VALUES (?, ?, ?, ?, ?)",
                &p,
            )?;
            tx.execute(
                "INSERT INTO points_rowid (series, ts, v1, v2, v3) VALUES (?, ?, ?, ?, ?)",
                &p,
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

/// The latest value of a series and a short recent range, each on both layouts.
fn series_lookup(done: u64, g: u64) -> Option<Q> {
    if done < SERIES {
        return None;
    }
    let s = Value::Integer((mix(g, 1) % SERIES) as i64);
    let last = point_ts(done - 1);
    let (latest, recent) = (
        |t: &str| {
            format!("SELECT ts, v1, v2, v3 FROM {t} WHERE series = ? ORDER BY ts DESC LIMIT 1")
        },
        |t: &str| {
            format!("SELECT ts, v1 FROM {t} WHERE series = ? AND ts >= ? AND ts <= ? ORDER BY ts")
        },
    );
    let range = vec![s.clone(), Value::Integer(last - 1000), Value::Integer(last)];
    Some(match mix(g, 2) % 4 {
        0 => q("series_latest_wr", &latest("points"), None, vec![s]),
        1 => q("series_latest", &latest("points_rowid"), None, vec![s]),
        2 => q("series_recent_wr", &recent("points"), None, range),
        _ => q("series_recent", &recent("points_rowid"), None, range),
    })
}

/// Time-bucket averages over a long range: one series, and every series.
fn series_heavy(done: u64, cp: u64, seed: u64) -> Vec<Q> {
    let (first, last) = (point_ts(0), point_ts(done.max(1) - 1) + 1);
    let from_many = first + (last - first) * 6 / 10;
    let one = |t: &str| {
        format!(
            "SELECT ts / 3600, avg(v1), max(v1), count(*) FROM {t} WHERE series = ? AND ts >= ? AND ts < ? GROUP BY 1 ORDER BY 1"
        )
    };
    let one_duck = |t: &str| {
        format!(
            "SELECT ts // 3600, avg(v1), max(v1), count(*) FROM {t} WHERE series = ? AND ts >= ? AND ts < ? GROUP BY 1 ORDER BY 1"
        )
    };
    let many = |t: &str| {
        format!(
            "SELECT ts / 3600, avg(v1), max(v1), count(*) FROM {t} WHERE ts >= ? AND ts < ? GROUP BY 1 ORDER BY 1"
        )
    };
    let many_duck = |t: &str| {
        format!(
            "SELECT ts // 3600, avg(v1), max(v1), count(*) FROM {t} WHERE ts >= ? AND ts < ? GROUP BY 1 ORDER BY 1"
        )
    };
    let s = Value::Integer((mix(cp, seed) % SERIES) as i64);
    let one_p = vec![s, Value::Integer(first), Value::Integer(last)];
    let many_p = vec![Value::Integer(from_many), Value::Integer(last)];
    vec![
        q(
            "series_bucket_one_wr",
            &one("points"),
            Some(&one_duck("points")),
            one_p.clone(),
        ),
        q(
            "series_bucket_one",
            &one("points_rowid"),
            Some(&one_duck("points_rowid")),
            one_p,
        ),
        q(
            "series_bucket_many_wr",
            &many("points"),
            Some(&many_duck("points")),
            many_p.clone(),
        ),
        q(
            "series_bucket_many",
            &many("points_rowid"),
            Some(&many_duck("points_rowid")),
            many_p,
        ),
    ]
}

fn schema() -> String {
    "CREATE TABLE topics (id INTEGER PRIMARY KEY, name TEXT);
     CREATE TABLE facts (id INTEGER PRIMARY KEY, agent INTEGER, topic INTEGER, kind TEXT, importance REAL, hits INTEGER, ts INTEGER);
     CREATE INDEX facts_agent_ts ON facts (agent, ts);
     CREATE TABLE readings (id INTEGER PRIMARY KEY, series INTEGER, ts INTEGER, val REAL);
     CREATE INDEX readings_series_ts ON readings (series, ts);
     CREATE TABLE readings_wr (series INTEGER, ts INTEGER, val REAL, PRIMARY KEY (series, ts)) WITHOUT ROWID;
     CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);
     CREATE INDEX docs_kind ON docs (json_extract(body, '$.kind'));
     CREATE TABLE kv (k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID;
     CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id));
     CREATE REL TABLE knows(FROM person TO person);"
        .into()
}

#[derive(Clone, Copy, PartialEq)]
enum Arm {
    Sqlite,
    DuckDb,
    Router,
}

/// One read of the trace.
struct Q {
    class: &'static str,
    lite: String,
    /// DuckDB's form when it differs from SQLite's.
    #[cfg_attr(not(feature = "analytics"), allow(dead_code))]
    duck: Option<String>,
    params: Vec<Value>,
    /// A Cypher read (graph): `Database::cypher` in the `sqlite` and `router` arms, hand-written SQL in the `duckdb` arm.
    cypher: Option<(String, Vec<(&'static str, Value)>)>,
}

fn q(class: &'static str, lite: &str, duck: Option<&str>, params: Vec<Value>) -> Q {
    Q {
        class,
        lite: lite.into(),
        duck: duck.map(Into::into),
        params,
        cypher: None,
    }
}

/// The unrolled trails of 1 to `k` hops from `$1`: DuckDB's hand-written form of `-[:knows*1..k]->`
/// (Cypher counts paths that repeat no relationship).
fn trails_sql(k: usize) -> String {
    let mut parts = Vec::new();
    for n in 1..=k {
        let mut from = String::from("knows e1");
        let mut conds = vec!["e1.src = ?".to_string()];
        for i in 2..=n {
            from += &format!(" JOIN knows e{i} ON e{i}.src = e{}.dst", i - 1);
            for j in 1..i {
                conds.push(format!("(e{i}.src <> e{j}.src OR e{i}.dst <> e{j}.dst)"));
            }
        }
        parts.push(format!(
            "SELECT count(*) AS n FROM {from} WHERE {}",
            conds.join(" AND ")
        ));
    }
    format!("SELECT sum(n) FROM ({})", parts.join(" UNION ALL "))
}

/// The smallest size with `ts_hourly`. A point comes every 20 s for each of 1,000 series, so a smaller database has so
/// few timestamps that "the last 40% of time" is all of them (1k) or a fifth (10k).
const HOURLY_FROM_ROWS: u64 = 20_000;

fn heavy(done: &[u64; 5], persons: i64, seed: u64, cp: u64, hourly_reads: bool) -> Vec<Q> {
    let span = ((done[1] / 1000) as i64) * 20;
    let ts_now = T0 + span + 1;
    let ts_from = T0 + span * 6 / 10;
    let range = || vec![Value::Integer(ts_from), Value::Integer(ts_now)];
    let hourly = |t: &str| {
        format!(
            "SELECT ts / 3600, avg(val), count(*) FROM {t} WHERE ts >= ? AND ts < ? GROUP BY 1 ORDER BY 1"
        )
    };
    let hourly_duck = |t: &str| {
        format!(
            "SELECT ts // 3600, avg(val), count(*) FROM {t} WHERE ts >= ? AND ts < ? GROUP BY 1 ORDER BY 1"
        )
    };
    let per_series = |t: &str| {
        format!(
            "SELECT series, avg(val), max(val), count(*) FROM {t} GROUP BY series ORDER BY 2 DESC, 1 LIMIT 10"
        )
    };
    let mut out = vec![
        q(
            "table_agg",
            "SELECT agent, count(*), avg(importance), max(importance), sum(importance) FROM facts WHERE kind = 'fact' GROUP BY agent ORDER BY 2 DESC, 1 LIMIT 20",
            None,
            vec![],
        ),
        q(
            "table_join",
            "SELECT t.name, count(*), avg(f.importance) FROM facts f JOIN topics t ON t.id = f.topic GROUP BY t.name ORDER BY 2 DESC, 1 LIMIT 20",
            None,
            vec![],
        ),
        q(
            "table_intsum",
            "SELECT kind, sum(hits), count(*) FROM facts GROUP BY kind ORDER BY 1",
            None,
            vec![],
        ),
        q(
            "ts_hourly",
            &hourly("readings"),
            Some(&hourly_duck("readings")),
            range(),
        ),
        q("ts_series", &per_series("readings"), None, vec![]),
        q(
            "ts_hourly_wr",
            &hourly("readings_wr"),
            Some(&hourly_duck("readings_wr")),
            range(),
        ),
        q("ts_series_wr", &per_series("readings_wr"), None, vec![]),
        q(
            "doc_total",
            "SELECT json_extract(body, '$.kind'), count(*), sum(json_extract(body, '$.amount')) FROM docs GROUP BY 1 ORDER BY 1",
            Some(
                "SELECT json_extract_string(body, '$.kind'), count(*), sum(CAST(json_extract_string(body, '$.amount') AS BIGINT)) FROM docs GROUP BY 1 ORDER BY 1",
            ),
            vec![],
        ),
        q(
            "doc_avg",
            "SELECT count(*), avg(json_extract(body, '$.amount')) FROM docs WHERE json_extract(body, '$.kind') = 'fact'",
            Some(
                "SELECT count(*), avg(CAST(json_extract_string(body, '$.amount') AS BIGINT)) FROM docs WHERE json_extract_string(body, '$.kind') = 'fact'",
            ),
            vec![],
        ),
    ];
    if persons > 0 {
        let id = 1 + (mix(cp, seed) % persons as u64) as i64;
        out.push(Q {
            class: "graph_triangles",
            lite: String::new(),
            duck: Some("SELECT count(*) FROM knows e1 JOIN knows e2 ON e2.src = e1.dst JOIN knows e3 ON e3.src = e1.src AND e3.dst = e2.dst".into()),
            params: vec![],
            cypher: Some(("MATCH (a:person)-[:knows]->(b:person)-[:knows]->(c:person), (a)-[:knows]->(c) RETURN count(*) AS n".into(), vec![])),
        });
        out.push(Q {
            class: "graph_paths",
            lite: String::new(),
            duck: Some(trails_sql(5)),
            params: vec![Value::Integer(id); 5],
            cypher: Some((
                "MATCH (a:person {id: $id})-[:knows*1..5]->(b:person) RETURN count(*) AS n".into(),
                vec![("id", Value::Integer(id))],
            )),
        });
    }
    if !hourly_reads {
        out.retain(|op| !op.class.starts_with("ts_hourly"));
    }
    out
}

/// A lookup of the trace, or `None` when its model has no rows yet.
fn lookup(done: &[u64; 5], persons: i64, g: u64) -> Option<Q> {
    let pick = |n: u64, salt: u64| 1 + (mix(g, salt) % n.max(1)) as i64;
    match mix(g, 1) % 100 {
        0..=29 if done[0] > 0 => Some(q(
            "lookup_recent",
            "SELECT id, kind, importance, ts FROM facts WHERE agent = ? ORDER BY ts DESC LIMIT 10",
            None,
            vec![Value::Integer(pick(200, 2) - 1)],
        )),
        30..=49 if done[0] > 0 => Some(q(
            "lookup_id",
            "SELECT agent, topic, kind, importance, hits FROM facts WHERE id = ?",
            None,
            vec![Value::Integer(pick(done[0], 3))],
        )),
        50..=64 if done[3] > 0 => Some(q(
            "lookup_kv",
            "SELECT v FROM kv WHERE k = ?",
            None,
            vec![Value::from(format!("key:{:010}", pick(done[3], 4) - 1))],
        )),
        65..=74 if done[2] > 0 => Some(q(
            "lookup_doc",
            "SELECT body FROM docs WHERE id = ?",
            None,
            vec![Value::Integer(pick(done[2], 5))],
        )),
        75..=84 if persons > 0 => Some(q(
            "lookup_knows",
            "SELECT dst FROM knows WHERE src = ?",
            None,
            vec![Value::Integer(pick(persons as u64, 6))],
        )),
        85..=99 if done[1] > 0 => {
            let s = pick(1000, 7) - 1;
            let from = T0 + (mix(g, 8) % ((done[1] / 1000) * 20 + 1)) as i64;
            Some(q(
                "lookup_series",
                "SELECT ts, val FROM readings_wr WHERE series = ? AND ts >= ? AND ts < ?",
                None,
                vec![
                    Value::Integer(s),
                    Value::Integer(from),
                    Value::Integer(from + 2_000_000),
                ],
            ))
        }
        _ => None,
    }
}

fn fnv(h: &mut u64, s: &str) {
    for b in s.bytes() {
        *h = (*h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01B3);
    }
}

/// A short digest of an answer: types and values, a REAL to 9 significant digits (a parallel sum
/// differs in the last ones), in row order when the read says so and as a set otherwise.
fn checksum(sql: &str, rows: &humemdb::Rows) -> String {
    let mut lines: Vec<String> = rows
        .to_values()
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Null => "n".to_string(),
                    Value::Integer(i) => format!("i{i}"),
                    Value::Boolean(b) => format!("i{}", i64::from(*b)),
                    Value::Real(f) => format!("r{f:.8e}"),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    if !sql.to_lowercase().contains("order by") {
        lines.sort();
    }
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for l in &lines {
        fnv(&mut h, l);
        fnv(&mut h, "\n");
    }
    format!("{h:016x}:{}", lines.len())
}

/// What one read did.
struct Ran {
    engine: &'static str,
    avail: bool,
    ns: u64,
    sum: String,
    reason: String,
    /// The catch-up paid before the read (the `duckdb` arm of a heavy read only), included in `ns`.
    sync_ns: u64,
}

/// What keeping the copy current has cost so far. The build without the feature has no copy.
#[cfg(feature = "analytics")]
fn copy_work(db: &Database) -> [u64; 8] {
    let w = db.copy_work();
    [
        w.read_wait_ns,
        w.read_catch_ups,
        w.read_catch_up_ns,
        w.read_changes,
        w.background_catch_ups,
        w.background_catch_up_ns,
        w.background_changes,
        w.build_ns,
    ]
}

#[cfg(not(feature = "analytics"))]
fn copy_work(_db: &Database) -> [u64; 8] {
    [0; 8]
}

#[cfg(feature = "analytics")]
fn run(db: &Database, arm: Arm, op: &Q, probe: bool) -> R<Ran> {
    let key = op
        .cypher
        .as_ref()
        .map_or(op.lite.as_str(), |(c, _)| c.as_str());
    let sqlite = |db: &Database| -> R<humemdb::Rows> {
        Ok(match &op.cypher {
            Some((c, p)) => db.cypher_on(c, p, Engine::Sqlite)?.rows,
            None => db.query_on(&op.lite, &op.params, Engine::Sqlite)?.rows,
        })
    };
    // the `duckdb` arm of a heavy read brings the copy up to date first, alone, so that the sync cost is its own number
    let t_all = Instant::now();
    let mut sync_ns = 0;
    if probe && arm == Arm::DuckDb {
        let t = Instant::now();
        let _ = db.analytical_internal("SELECT 1", &[]);
        sync_ns = t.elapsed().as_nanos() as u64;
    }
    let t = Instant::now();
    let (rows, engine, avail, reason) = match arm {
        Arm::Sqlite => unreachable!("main refuses the sqlite arm in this build"),
        Arm::DuckDb => {
            let sql = op.duck.as_deref().unwrap_or(&op.lite);
            match db.analytical_internal(sql, &op.params) {
                Ok(r) => (r, "duckdb", true, String::new()),
                // a table that the copy does not hold (WITHOUT ROWID): SQLite answers, the read is marked
                Err(e) => {
                    let why = format!("{e}");
                    let r = sqlite(db)?;
                    return Ok(Ran {
                        engine: "sqlite",
                        avail: false,
                        ns: t_all.elapsed().as_nanos() as u64,
                        sum: checksum(key, &r),
                        reason: why.chars().take(120).collect(),
                        sync_ns,
                    });
                }
            }
        }
        Arm::Router => match &op.cypher {
            // `Database::cypher` picks the engine itself and does not say which one it took
            Some((c, p)) => (db.cypher(c, p)?, "auto", true, String::new()),
            None => {
                let r = db.query_routed(&op.lite, &op.params)?;
                let e = if r.engine == Engine::DuckDb {
                    "duckdb"
                } else {
                    "sqlite"
                };
                (r.rows, e, true, r.reason.chars().take(160).collect())
            }
        },
    };
    let ns = t.elapsed().as_nanos() as u64 + sync_ns;
    Ok(Ran {
        engine,
        avail,
        ns,
        sum: checksum(key, &rows),
        reason,
        sync_ns,
    })
}

/// The build without the feature `analytics`, with no DuckDB in the program.
#[cfg(not(feature = "analytics"))]
fn run(db: &Database, _arm: Arm, op: &Q, _probe: bool) -> R<Ran> {
    let t = Instant::now();
    let (key, rows) = match &op.cypher {
        Some((c, p)) => (c.as_str(), db.cypher(c, p)?),
        None => (op.lite.as_str(), db.query(&op.lite, &op.params)?),
    };
    let ns = t.elapsed().as_nanos() as u64;
    Ok(Ran {
        engine: "sqlite",
        avail: true,
        ns,
        sum: checksum(key, &rows),
        reason: String::new(),
        sync_ns: 0,
    })
}

/// Whether the change capture of the copy (its triggers, log and state table, which one write transaction drops when the
/// copy is given up, #783) is in the file now. The build without the feature has none.
#[cfg(feature = "analytics")]
fn capture_present(db: &Database) -> R<bool> {
    let rows = db.query(
        "SELECT count(*) FROM sqlite_schema WHERE name IN ('humemdb_analytics_state', 'humemdb_analytics_log')",
        &[],
    )?;
    Ok(matches!(rows.to_values()[0][0], Value::Integer(n) if n > 0))
}

#[cfg(not(feature = "analytics"))]
fn capture_present(_db: &Database) -> R<bool> {
    Ok(false)
}

/// Whether a build or a catch-up of the copy (or the drop of its change log) runs in the background now. The build
/// without the feature has none.
#[cfg(feature = "analytics")]
fn background_running(db: &Database) -> bool {
    db.copy_is_building()
}

#[cfg(not(feature = "analytics"))]
fn background_running(_db: &Database) -> bool {
    false
}

/// The state of an operation that begins now (humemdb#748): `running` while background work of the copy runs,
/// whatever the capture is, else the state of the copy.
fn op_state(running: bool, copy: &'static str) -> &'static str {
    if running { "running" } else { copy }
}

/// The state of the copy that a write found: `none` (no capture yet, or never in this build), `present`, `given_up`
/// (it was there and is gone).
fn copy_state(present: bool, seen: &mut bool) -> &'static str {
    if present {
        *seen = true;
        "present"
    } else if *seen {
        "given_up"
    } else {
        "none"
    }
}

/// How many background starts of the copy the automatic choice made (the give-up comes at the fourth unused one, #783).
#[cfg(feature = "analytics")]
fn builds_started(db: &Database) -> usize {
    db.copy_builds_started()
}

#[cfg(not(feature = "analytics"))]
fn builds_started(_db: &Database) -> usize {
    0
}

fn ins(db: &Database, sql: &str, p: Vec<Value>) -> R<()> {
    db.execute(sql, &p)?;
    Ok(())
}

/// Insert rows `from..to` of model `m` in one transaction.
fn write(db: &Database, m: usize, from: u64, to: u64, seed: u64, topics: i64) -> R<()> {
    db.transaction(|tx| {
        for i in from..to {
            let x = mix(i, seed + m as u64);
            match m {
                0 => {
                    tx.execute("INSERT INTO facts (agent, topic, kind, importance, hits, ts) VALUES (?, ?, ?, ?, ?, ?)", &[
                        Value::Integer((x % 200) as i64),
                        Value::Integer(1 + (mix(x, 1) % topics as u64) as i64),
                        Value::from(KINDS[(mix(x, 2) % 4) as usize]),
                        Value::Real((mix(x, 3) % 2000) as f64 / 8.0),
                        Value::Integer((mix(x, 4) % 50) as i64),
                        Value::Integer(T0 + (i as i64) * 7),
                    ])?;
                }
                1 => {
                    let p = [Value::Integer((i % 1000) as i64), Value::Integer(T0 + ((i / 1000) as i64) * 20), Value::Real((mix(x, 5) % 64000) as f64 / 16.0)];
                    tx.execute("INSERT INTO readings (series, ts, val) VALUES (?, ?, ?)", &p)?;
                    tx.execute("INSERT INTO readings_wr (series, ts, val) VALUES (?, ?, ?)", &p)?;
                }
                2 => {
                    let body = format!(
                        "{{\"kind\":\"{}\",\"agent\":{},\"amount\":{},\"tags\":[\"t{}\",\"t{}\"],\"text\":\"{}\"}}",
                        KINDS[(x % 4) as usize], mix(x, 6) % 200, mix(x, 7) % 1000, mix(x, 8) % 50, mix(x, 9) % 50, "lorem ipsum dolor sit amet ".repeat(2)
                    );
                    tx.execute("INSERT INTO docs (body) VALUES (?)", &[Value::from(body)])?;
                }
                3 => {
                    let v: Vec<u8> = (0..100u64).map(|k| (mix(x, k) & 0xff) as u8).collect();
                    tx.execute("INSERT INTO kv (k, v) VALUES (?, ?)", &[Value::from(format!("key:{i:010}")), Value::Blob(v)])?;
                }
                _ => {
                    // person i + 1 and its relationships: EDGES_PER_PERSON, to and from older persons
                    let id = i as i64 + 1;
                    tx.execute("INSERT INTO person (id, name) VALUES (?, ?)", &[Value::Integer(id), Value::from(format!("p{id}"))])?;
                    let mut seen = Vec::new();
                    let mut k = 0;
                    while (seen.len() as u64) < EDGES_PER_PERSON.min(i) && k < 100 {
                        let o = 1 + (mix(x, 100 + k) % i) as i64;
                        k += 1;
                        if !seen.contains(&o) {
                            seen.push(o);
                        }
                    }
                    for (n, o) in seen.iter().enumerate() {
                        let (s, d) = if n < 4 { (id, *o) } else { (*o, id) };
                        tx.execute("INSERT INTO knows (src, dst) VALUES (?, ?)", &[Value::Integer(s), Value::Integer(d)])?;
                    }
                }
            }
        }
        Ok(())
    })?;
    Ok(())
}

fn rows_of(m: usize, n: u64) -> u64 {
    if m == 4 {
        n * (1 + EDGES_PER_PERSON)
    } else {
        n
    }
}

fn quantile(v: &[u64], p: f64) -> u64 {
    if v.is_empty() {
        0
    } else {
        v[(((v.len() - 1) as f64) * p).round() as usize]
    }
}

fn vm_hwm_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|n| n.parse().ok()))
        })
        .unwrap_or(0)
}

/// User and system CPU time of this process (or thread), ns, at the kernel's 100 ticks a second.
#[cfg(feature = "analytics")]
fn cpu_ns(stat: &str) -> u64 {
    let s = std::fs::read_to_string(stat).unwrap_or_default();
    let after = s.rsplit_once(')').map_or("", |(_, r)| r);
    after
        .split_whitespace()
        .skip(11)
        .take(2)
        .filter_map(|n| n.parse::<u64>().ok())
        .sum::<u64>()
        * 10_000_000
}

/// `build-time <ten|narrow> <rows> <alone|beside> <work.db> <out.jsonl>` (humemdb#877): the time of a build of the copy of
/// one table, five times, alone or with one writer and one reader running beside it.
#[cfg(feature = "analytics")]
fn build_time(a: &[String]) -> R<()> {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
    let (shape, rows, beside, path) =
        (a[2].as_str(), a[3].parse::<i64>()?, a[4] == "beside", &a[5]);
    let remove = |sfx: &[&str]| {
        for s in sfx {
            let _ = std::fs::remove_file(format!("{path}{s}"));
        }
    };
    let all = ["", "-wal", "-shm", "-duckdb", "-duckdb.wal"];
    remove(&all);
    let mut out = std::io::BufWriter::new(std::fs::File::create(&a[6])?);
    let db = Database::open(path)?;
    let (create, select) = match shape {
        "narrow" => (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
            "n, n % 1000, n * 7919 % 1000003",
        ),
        "ten" => (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, d REAL, e REAL, f TEXT, g TEXT, h TEXT, i INTEGER); \
             CREATE INDEX t_a ON t (a)",
            "n, n % 1000, n * 7919 % 1000003, n % 7, n / 8.0, n * 31 % 100000 / 16.0, 'item-' || (n % 1000), \
             printf('a note about row %d of the table', n), CASE WHEN n % 3 > 0 THEN 'kind-' || (n % 50) END, \
             CASE WHEN n % 5 > 0 THEN n END",
        ),
        other => return Err(format!("table `{other}`: ten or narrow").into()),
    };
    db.execute_batch(create)?;
    db.execute(
        &format!("WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < ?) INSERT INTO t SELECT {select} FROM c"),
        &[Value::Integer(rows)],
    )?;
    // the log and the triggers are set up, and the files are in the page cache
    db.analytical_internal("SELECT 1", &[])?;
    let stop = AtomicBool::new(false);
    let beside_cpu = [AtomicU64::new(0), AtomicU64::new(0)];
    std::thread::scope(|s| -> R<()> {
        if beside {
            for (at, cpu) in beside_cpu.iter().enumerate() {
                let (db, stop) = (db.clone(), &stop);
                s.spawn(move || {
                    let mut n = 0u64;
                    while !stop.load(Relaxed) {
                        n += 1;
                        let x = mix(n, at as u64);
                        if at == 0 {
                            let _ = db.execute(
                                "INSERT INTO t (a) VALUES (?)",
                                &[Value::Integer((x % 1000) as i64)],
                            );
                        } else {
                            let _ = db.query(
                                "SELECT a FROM t WHERE id = ?",
                                &[Value::Integer(1 + (x % rows as u64) as i64)],
                            );
                        }
                        if n % 64 == 0 {
                            cpu.store(cpu_ns("/proc/thread-self/stat"), Relaxed);
                        }
                    }
                });
            }
        }
        let others = || beside_cpu.iter().map(|c| c.load(Relaxed)).sum::<u64>();
        let out = &mut out;
        let run = (|| -> R<()> {
            for rep in 1..=5 {
                remove(&["-duckdb", "-duckdb.wal"]);
                let (work, cpu, other) = (db.copy_work(), cpu_ns("/proc/self/stat"), others());
                let t = Instant::now();
                // a build that the writer outruns gives up (humemdb#1039): that is a result, not a failed run
                let gave_up = match db.analytical_internal("SELECT 1", &[]) {
                    Ok(_) => false,
                    Err(e) if e.to_string().contains("SQLite's log grew too large") => true,
                    Err(e) => return Err(e.into()),
                };
                let wall = t.elapsed().as_nanos() as u64;
                let cpu = (cpu_ns("/proc/self/stat") - cpu).saturating_sub(others() - other);
                let build = db.copy_work().build_ns - work.build_ns;
                if build == 0 && !gave_up {
                    return Err("no build was made".into());
                }
                let (tables, sized_rows, value_bytes) = db.copy_size_now()?;
                let size = |s: &str| {
                    std::fs::metadata(format!("{path}{s}"))
                        .map(|m| m.len())
                        .unwrap_or(0)
                };
                writeln!(
                    out,
                    "{{\"k\":\"build\",\"table\":\"{shape}\",\"rows\":{rows},\"beside\":{beside},\"rep\":{rep},\"gave_up\":{gave_up},\"wall_ns\":{wall},\"build_ns\":{build},\"cpu_ns\":{cpu},\"tables\":{tables},\"sized_rows\":{sized_rows},\"value_bytes\":{value_bytes},\"sqlite_bytes\":{},\"copy_bytes\":{},\"peak_rss_kib\":{}}}",
                    size("") + size("-wal"),
                    size("-duckdb") + size("-duckdb.wal"),
                    vm_hwm_kib()
                )?;
                out.flush()?;
            }
            Ok(())
        })();
        stop.store(true, Relaxed);
        run
    })?;
    remove(&all);
    Ok(())
}

#[cfg(not(feature = "analytics"))]
fn build_time(_a: &[String]) -> R<()> {
    Err("`build-time` needs the build with the feature `analytics`".into())
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 7 {
        return Err("usage: route-scenario <tune|held> <rows> <sqlite|duckdb|router> <duckdb-threads> <work.db> <out.jsonl>, or build-time <ten|narrow> <rows> <alone|beside> <work.db> <out.jsonl>".into());
    }
    if a[1] == "build-time" {
        return build_time(&a);
    }
    let tr = trace(&a[1])?;
    let total_rows: u64 = a[2].parse()?;
    let arm = match a[3].as_str() {
        "sqlite" => Arm::Sqlite,
        "duckdb" => Arm::DuckDb,
        "router" => Arm::Router,
        other => return Err(format!("arm `{other}`").into()),
    };
    if (arm == Arm::Sqlite) == cfg!(feature = "analytics") {
        return Err("the `sqlite` arm runs on the build without the feature `analytics`, the other arms on the build with it".into());
    }
    let threads: u32 = a[4].parse()?;
    let path = &a[5];
    for sfx in ["", "-wal", "-shm", "-duckdb", "-duckdb.wal"] {
        let _ = std::fs::remove_file(format!("{path}{sfx}"));
    }
    let mut out = std::io::BufWriter::new(std::fs::File::create(&a[6])?);
    let series = a[1].starts_with("series");
    let label = format!(
        "\"trace\":\"{}\",\"rows\":{total_rows},\"arm\":\"{}\",\"threads\":{threads}",
        a[1], a[3]
    );
    let db = Database::open(path)?;
    db.execute_batch(&if series { series_schema() } else { schema() })?;
    for t in 1..=topics(total_rows) {
        if series {
            break;
        }
        ins(
            &db,
            "INSERT INTO topics (id, name) VALUES (?, ?)",
            vec![Value::Integer(t), Value::from(format!("topic {t}"))],
        )?;
    }
    #[cfg(feature = "analytics")]
    {
        // the copy is made before the first write: empty, so setup costs nothing, and every write is logged
        db.analytical_internal(&format!("SET threads = {threads}"), &[])?;
        let got = db
            .analytical_internal("SELECT current_setting('threads')", &[])?
            .to_values()[0][0]
            .clone();
        writeln!(
            out,
            "{{\"k\":\"note\",{label},\"threads_read_back\":\"{got:?}\"}}"
        )?;
    }
    let start = Instant::now();
    let mut done = [0u64; 5];
    let (mut tick, mut digest) = (0u64, 0xcbf2_9ce4_8422_2325u64);
    let mut cp = 0u64;
    let (mut pend_txns, mut pend_rows) = (0u64, 0u64);
    // samples of lookups and writes by (decile of the growth, class); decile 10 holds all
    let mut lk: std::collections::BTreeMap<(u64, &'static str), Vec<u64>> = Default::default();
    let mut wr: std::collections::BTreeMap<u64, Vec<u64>> = Default::default();
    // write transactions by (state when the write began, burst or steady) (#783, #748)
    let mut ws: std::collections::BTreeMap<(&'static str, bool), Vec<u64>> = Default::default();
    // lookups (the small reads) by (state when the read began, class, and `all` for every class) (#748)
    let mut rs: std::collections::BTreeMap<(&'static str, &'static str), Vec<u64>> =
        Default::default();
    let (mut seen_capture, mut last_state) = (false, "");
    let mut lookup_engines = [0u64; 2];
    let (mut unavailable, mut heavy_n) = (0u64, 0u64);
    let total = |d: &[u64; 5]| {
        if series {
            d[1]
        } else {
            (0..5).map(|m| rows_of(m, d[m])).sum::<u64>()
        }
    };
    while total(&done) < total_rows {
        tick += 1;
        // the model that is furthest behind its share writes; a burst goes to a model picked by the trace
        let mut m = (0..5)
            .min_by(|&x, &y| {
                (rows_of(x, done[x]) as f64 / SHARE[x])
                    .total_cmp(&(rows_of(y, done[y]) as f64 / SHARE[y]))
            })
            .unwrap();
        let burst = tick % tr.burst_every == 0;
        let n = if burst {
            m = (mix(tick, tr.seed) % 3) as usize;
            tr.burst_rows
        } else {
            1 + mix(tick, tr.seed + 1) % 8
        };
        let n = if m == 4 { n.div_ceil(2) } else { n };
        if series {
            m = 1;
        }
        // the state check is a read outside the timed part; the sqlite arm has no copy to look for
        let state = if arm == Arm::Sqlite {
            "none"
        } else {
            copy_state(capture_present(&db)?, &mut seen_capture)
        };
        if state != last_state {
            writeln!(
                out,
                "{{\"k\":\"copy_state\",{label},\"state\":\"{state}\",\"tick\":{tick},\"rows_total\":{}}}",
                total(&done)
            )?;
            last_state = state;
        }
        let write_state = op_state(background_running(&db), state);
        let t = Instant::now();
        if series {
            write_points(&db, done[1], done[1] + n, tr.seed)?;
        } else {
            write(&db, m, done[m], done[m] + n, tr.seed, topics(total_rows))?;
        }
        let ns = t.elapsed().as_nanos() as u64;
        let dec = total(&done) * 10 / total_rows;
        wr.entry(dec).or_default().push(ns);
        wr.entry(10).or_default().push(ns);
        ws.entry((write_state, burst)).or_default().push(ns);
        done[m] += n;
        pend_txns += 1;
        pend_rows += rows_of(m, n);
        fnv(&mut digest, &format!("w{m}:{n};"));
        if tick % 20 == 0 {
            let g = mix(tick, tr.seed + 2);
            if let Some(op) = if series {
                series_lookup(done[1], g)
            } else {
                lookup(&done, done[4] as i64, g)
            } {
                fnv(&mut digest, &format!("l{}:{:?};", op.class, op.params));
                let read_state = op_state(background_running(&db), state);
                let r = run(&db, arm, &op, false)?;
                rs.entry((read_state, op.class)).or_default().push(r.ns);
                rs.entry((read_state, "all")).or_default().push(r.ns);
                lk.entry((dec, op.class)).or_default().push(r.ns);
                lk.entry((10, op.class)).or_default().push(r.ns);
                lookup_engines[usize::from(r.engine == "duckdb")] += 1;
                if r.engine == "duckdb" {
                    (pend_txns, pend_rows) = (0, 0);
                }
            }
        }
        // a checkpoint: every heavy read, in a fixed order
        while cp < tr.checkpoints && total(&done) >= (cp + 1) * total_rows / tr.checkpoints {
            for op in if series {
                series_heavy(done[1], cp, tr.seed)
            } else {
                heavy(
                    &done,
                    done[4] as i64,
                    tr.seed,
                    cp,
                    total_rows >= HOURLY_FROM_ROWS,
                )
            } {
                heavy_n += 1;
                fnv(&mut digest, &format!("h{}:{:?};", op.class, op.params));
                let before = copy_work(&db);
                let r = run(&db, arm, &op, true)?;
                let after = copy_work(&db);
                // the read's own wait for the copy: the whole wait, and the part of it that was its own catch-up
                let [wait_ns, _, catch_up_ns, changes, ..] =
                    std::array::from_fn::<u64, 8, _>(|i| after[i] - before[i]);
                if !r.avail {
                    unavailable += 1;
                }
                writeln!(
                    out,
                    "{{\"k\":\"heavy\",{label},\"cp\":{cp},\"class\":\"{}\",\"ns\":{},\"engine\":\"{}\",\"avail\":{},\"sum\":\"{}\",\"rows_total\":{},\"sync_ns\":{},\"pending_txns\":{pend_txns},\"pending_rows\":{pend_rows},\"wait_ns\":{wait_ns},\"catch_up_ns\":{catch_up_ns},\"changes\":{changes},\"reason\":{:?}}}",
                    op.class,
                    r.ns,
                    r.engine,
                    r.avail,
                    r.sum,
                    total(&done),
                    r.sync_ns,
                    r.reason
                )?;
                if r.engine == "duckdb" {
                    (pend_txns, pend_rows) = (0, 0);
                }
            }
            cp += 1;
        }
    }
    for ((dec, class), v) in lk.iter_mut() {
        v.sort_unstable();
        writeln!(
            out,
            "{{\"k\":\"lookup\",{label},\"decile\":{dec},\"class\":\"{class}\",\"n\":{},\"p50\":{},\"p99\":{},\"p999\":{},\"max\":{},\"sum_ns\":{}}}",
            v.len(),
            quantile(v, 0.5),
            quantile(v, 0.99),
            quantile(v, 0.999),
            v.last().unwrap(),
            v.iter().sum::<u64>()
        )?;
    }
    for (dec, v) in wr.iter_mut() {
        v.sort_unstable();
        writeln!(
            out,
            "{{\"k\":\"write\",{label},\"decile\":{dec},\"n\":{},\"p50\":{},\"p99\":{},\"p999\":{},\"max\":{},\"sum_ns\":{}}}",
            v.len(),
            quantile(v, 0.5),
            quantile(v, 0.99),
            quantile(v, 0.999),
            v.last().unwrap(),
            v.iter().sum::<u64>()
        )?;
    }
    for ((state, burst), v) in ws.iter_mut() {
        v.sort_unstable();
        writeln!(
            out,
            "{{\"k\":\"write_state\",{label},\"state\":\"{state}\",\"burst\":{burst},\"n\":{},\"p50\":{},\"p99\":{},\"max\":{},\"sum_ns\":{}}}",
            v.len(),
            quantile(v, 0.5),
            quantile(v, 0.99),
            v.last().unwrap(),
            v.iter().sum::<u64>()
        )?;
    }
    for ((state, class), v) in rs.iter_mut() {
        v.sort_unstable();
        writeln!(
            out,
            "{{\"k\":\"read_state\",{label},\"state\":\"{state}\",\"class\":\"{class}\",\"n\":{},\"p50\":{},\"p99\":{},\"max\":{},\"sum_ns\":{}}}",
            v.len(),
            quantile(v, 0.5),
            quantile(v, 0.99),
            v.last().unwrap(),
            v.iter().sum::<u64>()
        )?;
    }
    let size = |s: &str| {
        std::fs::metadata(format!("{path}{s}"))
            .map(|m| m.len())
            .unwrap_or(0)
    };
    writeln!(
        out,
        "{{\"k\":\"done\",{label},\"heavy_reads\":{heavy_n},\"unavailable\":{unavailable},\"ticks\":{tick},\"digest\":\"{digest:016x}\",\"rows_done\":{},\"lookups_sqlite\":{},\"lookups_duckdb\":{},\"wall_s\":{:.1},\"peak_rss_kib\":{},\"sqlite_bytes\":{},\"duckdb_bytes\":{},\"copy_builds_started\":{}}}",
        total(&done),
        lookup_engines[0],
        lookup_engines[1],
        start.elapsed().as_secs_f64(),
        vm_hwm_kib(),
        // the file and its write-ahead logs: committed pages can still be in the `-wal` files
        size("") + size("-wal"),
        size("-duckdb") + size("-duckdb.wal"),
        builds_started(&db)
    )?;
    let [_, rn, rns, rc, bn, bns, bc, build_ns] = copy_work(&db);
    writeln!(
        out,
        "{{\"k\":\"copy_work\",{label},\"read_catch_ups\":{rn},\"read_catch_up_ns\":{rns},\"read_changes\":{rc},\"background_catch_ups\":{bn},\"background_catch_up_ns\":{bns},\"background_changes\":{bc},\"build_ns\":{build_ns}}}"
    )?;
    out.flush()?;
    for sfx in ["", "-wal", "-shm", "-duckdb", "-duckdb.wal"] {
        let _ = std::fs::remove_file(format!("{path}{sfx}"));
    }
    Ok(())
}
