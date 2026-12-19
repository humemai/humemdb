//! The direct insert of a `CREATE` of nodes (#575) against the program's own steps: random
//! statements run on two copies of a database, one with the direct path on and one with it off,
//! and every result must be the same: the error text, the counters, the notices, and every row
//! of every table with the type of every value. The switch is the failpoints feature's, so that
//! the library that is published has none.
#![cfg(feature = "failpoints")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use humemdb::{Database, Value, failpoints};

/// The switch is for the whole process: one test at a time.
static ONE: Mutex<()> = Mutex::new(());

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
}

struct World {
    name: &'static str,
    /// The schema, the same on both copies.
    schema: &'static str,
    /// Statements with the parameters they take: `$a` columns by kind, `$rows` as a list.
    single: &'static [&'static str],
    unwind: &'static [&'static str],
    /// `(table, columns)` to compare.
    tables: &'static [(&'static str, &'static [&'static str])],
    /// The keys of the maps a row has, and what kind of value each takes.
    keys: &'static [&'static str],
    /// Statements that change the schema between two calls, run on another connection.
    changes: &'static [&'static str],
}

const WORLDS: &[World] = &[
    World {
        name: "plain",
        schema: "CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT); \
                 CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)",
        single: &[
            "CREATE (:M {id: $id, a: $a, b: $b, s: $s})",
            "CREATE (:M {id: $id, a: 1, b: 1.5, s: 'x'})",
            "CREATE (:M {id: $id, a: $a})",
            "CREATE (:M {id: 7, a: $a})",
        ],
        unwind: &[
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: r.a, b: r.b, s: r.s})",
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: 1, s: $s})",
        ],
        tables: &[("m", &["id", "a", "b", "s"])],
        keys: &["id", "a", "b", "s"],
        changes: &[
            "CREATE TRIGGER mt AFTER INSERT ON m BEGIN UPDATE m SET a = a + 1 WHERE id = new.id; END",
            "DROP TRIGGER IF EXISTS mt",
            "CREATE TEMP TRIGGER mtt AFTER INSERT ON main.m BEGIN UPDATE m SET s = 't' WHERE id = new.id; END",
            "DROP TRIGGER IF EXISTS temp.mtt",
            "CREATE TEMP TABLE m(id)",
            "DROP TABLE IF EXISTS temp.m",
        ],
    },
    World {
        name: "defaults",
        schema: "CREATE TABLE d(id INTEGER PRIMARY KEY, a INTEGER, prev INTEGER DEFAULT (last_insert_rowid()), \
                 lit TEXT DEFAULT 'z', n INTEGER DEFAULT 5, g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL); \
                 CREATE PROPERTY GRAPH g VERTEX TABLES (d LABEL D)",
        single: &[
            "CREATE (:D {id: $id, a: $a})",
            "CREATE (:D {id: $id, a: $a, lit: $s})",
        ],
        unwind: &["UNWIND $rows AS r CREATE (:D {id: r.id, a: r.a})"],
        tables: &[("d", &["id", "a", "prev", "lit", "n", "g"])],
        keys: &["id", "a"],
        changes: &[],
    },
    World {
        name: "strict",
        schema: "CREATE TABLE st(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT, x BLOB) STRICT; \
                 CREATE PROPERTY GRAPH g VERTEX TABLES (st LABEL S)",
        single: &["CREATE (:S {id: $id, a: $a, b: $b, s: $s, x: $x})"],
        unwind: &["UNWIND $rows AS r CREATE (:S {id: r.id, a: r.a, b: r.b, s: r.s, x: r.x})"],
        tables: &[("st", &["id", "a", "b", "s", "x"])],
        keys: &["id", "a", "b", "s", "x"],
        changes: &[
            "CREATE TRIGGER stt AFTER INSERT ON st BEGIN SELECT 1; END",
            "DROP TRIGGER IF EXISTS stt",
        ],
    },
    World {
        name: "text key nocase",
        schema: "CREATE TABLE t(k TEXT PRIMARY KEY COLLATE NOCASE, v INTEGER); \
                 CREATE PROPERTY GRAPH g VERTEX TABLES (t LABEL T)",
        single: &["CREATE (:T {k: $s, v: $a})"],
        unwind: &["UNWIND $rows AS r CREATE (:T {k: r.s, v: r.a})"],
        tables: &[("t", &["k", "v"])],
        keys: &["a", "s"],
        changes: &[],
    },
    World {
        name: "composite key and affinity",
        schema: "CREATE TABLE c(a INTEGER, b TEXT, v REAL, n NUMERIC, u, PRIMARY KEY(a, b)); \
                 CREATE PROPERTY GRAPH g VERTEX TABLES (c LABEL C)",
        single: &["CREATE (:C {a: $a, b: $s, v: $b, n: $a, u: $x})"],
        unwind: &["UNWIND $rows AS r CREATE (:C {a: r.a, b: r.s, v: r.b, n: r.n, u: r.x})"],
        tables: &[("c", &["a", "b", "v", "n", "u"])],
        keys: &["a", "s", "b", "n", "x"],
        changes: &[],
    },
    World {
        name: "referring rows",
        schema: "CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER); \
                 CREATE TABLE ch(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id)); \
                 CREATE INDEX ch_pid ON ch(pid); \
                 CREATE PROPERTY GRAPH g VERTEX TABLES (p LABEL P, ch LABEL CH)",
        single: &["CREATE (:P {id: $id, v: $a})"],
        unwind: &["UNWIND $rows AS r CREATE (:P {id: r.id, v: r.a})"],
        tables: &[("p", &["id", "v"]), ("ch", &["id", "pid"])],
        keys: &["id", "a"],
        changes: &[
            "INSERT INTO ch(id, pid) VALUES (100, 5)",
            "INSERT INTO ch(id, pid) VALUES (101, 6)",
            "DELETE FROM ch",
        ],
    },
];

fn scalar(rng: &mut Rng, kind: usize) -> Value {
    // kind: 0 integer-ish, 1 real-ish, 2 text-ish, 3 blob-ish; most draws are of the kind
    let ints = [
        0i64,
        1,
        -1,
        2,
        3,
        7,
        1 << 53,
        (1 << 53) + 1,
        i64::MAX,
        i64::MIN,
        -(1 << 53),
    ];
    let reals = [
        0.5,
        -0.0,
        0.0,
        1e300,
        5e-324,
        2.0,
        -1.5,
        1e22,
        f64::NAN,
        f64::INFINITY,
        0.1,
    ];
    let texts = [
        "", "x", "5", "5.0", "é", "a\u{0}b", "K", "k", "Abc", "abc", " 7",
    ];
    if rng.below(14) == 0 {
        return match rng.below(5) {
            0 => Value::Null,
            1 => Value::Boolean(rng.below(2) == 0),
            2 => Value::Integer(*rng.pick(&ints)),
            3 => Value::Real(*rng.pick(&reals)),
            _ => Value::Text((*rng.pick(&texts)).to_owned()),
        };
    }
    match kind {
        0 => Value::Integer(*rng.pick(&ints)),
        1 => Value::Real(*rng.pick(&reals)),
        2 => Value::Text((*rng.pick(&texts)).to_owned()),
        _ => Value::Blob(vec![rng.below(256) as u8; rng.below(4)]),
    }
}

/// The kind a key of a row mostly takes.
fn kind_of(key: &str) -> usize {
    match key {
        "b" => 1,
        "s" => 2,
        "x" => 3,
        _ => 0,
    }
}

fn key_value(rng: &mut Rng, key: &str, next: &mut i64, world: &str) -> Value {
    let key_like = matches!(key, "id") || (world == "composite key and affinity" && key == "a");
    if key_like {
        return match rng.below(10) {
            0 => Value::Integer(rng.below(8) as i64),
            1 => match scalar(rng, 0) {
                Value::Null => Value::Text("n".into()),
                v => v,
            },
            _ => {
                *next += 1;
                Value::Integer(*next)
            }
        };
    }
    scalar(rng, kind_of(key))
}

struct Pair {
    direct: Database,
    steps: Database,
    other_direct: Database,
    other_steps: Database,
    paths: Vec<PathBuf>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        for p in &self.paths {
            for s in ["", "-wal", "-shm"] {
                let mut q = p.clone().into_os_string();
                q.push(s);
                let _ = std::fs::remove_file(q);
            }
        }
    }
}

fn pair(world: &World, seed: u64) -> Pair {
    let mut paths = Vec::new();
    let mut open = |tag: &str| {
        let p = std::env::temp_dir().join(format!(
            "humemdb-direct-{}-{seed}-{tag}.db",
            std::process::id()
        ));
        paths.push(p.clone());
        let a = Database::open(&p).unwrap();
        a.execute_batch(world.schema).unwrap();
        let b = Database::open(&p).unwrap();
        (a, b)
    };
    let (direct, other_direct) = open("d");
    let (steps, other_steps) = open("s");
    Pair {
        direct,
        steps,
        other_direct,
        other_steps,
        paths,
    }
}

fn dump(db: &Database, world: &World) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    for (table, columns) in world.tables {
        let list: Vec<String> = columns
            .iter()
            .map(|c| format!("typeof({c}), {c}"))
            .collect();
        let rows = db
            .query(
                &format!(
                    "SELECT {} FROM main.{table} ORDER BY rowid",
                    list.join(", ")
                ),
                &[],
            )
            .unwrap_or_else(|e| panic!("{} {table}: {e}", world.name));
        out.extend(rows.to_values());
    }
    out
}

fn run(db: &Database, q: &str, p: &[(&str, Value)]) -> Result<String, String> {
    match db.cypher(q, p) {
        Ok(r) => Ok(format!(
            "{:?} {:?} {:?}",
            r.counters,
            r.notices,
            r.to_values()
        )),
        Err(e) => Err(format!("{e}")),
    }
}

fn one_world(world: &World, seed: u64, cases: usize) -> (usize, usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    let pair = pair(world, seed);
    let mut next = 1000i64;
    let (mut ok, mut failed) = (0, 0);
    for case in 0..cases {
        if !world.changes.is_empty() && rng.below(12) == 0 {
            let change = *rng.pick(world.changes);
            // on the other connection, between two calls; a change that does not fit the state is
            // refused the same way on both
            // a temporary object belongs to the connection that makes it: the one that writes
            let temp = change.to_ascii_uppercase().contains("TEMP");
            failpoints::set_direct(true);
            let a = if temp {
                &pair.direct
            } else {
                &pair.other_direct
            };
            let a = a.execute_batch(change).map_err(|e| e.to_string());
            failpoints::set_direct(false);
            let b = if temp { &pair.steps } else { &pair.other_steps };
            let b = b.execute_batch(change).map_err(|e| e.to_string());
            assert_eq!(a, b, "{} change {change}", world.name);
        }
        let in_block = rng.below(4) == 0;
        let batch = rng.below(3) != 0;
        let mut statements: Vec<(String, Vec<(&str, Value)>)> = Vec::new();
        for _ in 0..if in_block { 1 + rng.below(3) } else { 1 } {
            if batch && !world.unwind.is_empty() {
                let q = *rng.pick(world.unwind);
                let n = if rng.below(6) == 0 {
                    0
                } else {
                    1 + rng.below(6)
                };
                let rows: Vec<Value> = (0..n)
                    .map(|_| {
                        let mut m = BTreeMap::new();
                        for k in world.keys {
                            if *k == "id" || rng.below(25) != 0 {
                                m.insert(
                                    (*k).to_owned(),
                                    key_value(&mut rng, k, &mut next, world.name),
                                );
                            }
                        }
                        if rng.below(30) == 0 {
                            Value::Integer(1)
                        } else {
                            Value::Map(m)
                        }
                    })
                    .collect();
                statements.push((
                    q.to_owned(),
                    vec![("rows", Value::List(rows)), ("s", scalar(&mut rng, 2))],
                ));
            } else {
                let q = *rng.pick(world.single);
                let mut p = Vec::new();
                for (name, key) in [("id", "id"), ("a", "a"), ("b", "b"), ("s", "s"), ("x", "x")] {
                    if q.contains(&format!("${name}")) {
                        let k = if name == "a" && world.name == "composite key and affinity" {
                            "a"
                        } else {
                            key
                        };
                        p.push((name, key_value(&mut rng, k, &mut next, world.name)));
                    }
                }
                statements.push((q.to_owned(), p));
            }
        }
        let mut results = Vec::new();
        for (direct, db) in [(true, &pair.direct), (false, &pair.steps)] {
            failpoints::set_direct(direct);
            let mut out = Vec::new();
            if in_block {
                let t = db.begin().unwrap();
                for (q, p) in &statements {
                    let r = match t.cypher(q, p) {
                        Ok(r) => Ok(format!(
                            "{:?} {:?} {:?}",
                            r.counters,
                            r.notices,
                            r.to_values()
                        )),
                        Err(e) => Err(format!("{e}")),
                    };
                    out.push(r);
                }
                // a block that a statement failed in is rolled back whole by the caller
                let end = if out.iter().any(Result::is_err) {
                    t.rollback()
                } else {
                    t.commit()
                };
                out.push(Ok(format!(
                    "end {}",
                    end.map_err(|e| e.to_string()).err().unwrap_or_default()
                )));
            } else {
                for (q, p) in &statements {
                    out.push(run(db, q, p));
                }
            }
            results.push(out);
        }
        failpoints::set_direct(false);
        assert_eq!(
            results[0], results[1],
            "{} case {case}: {statements:?}",
            world.name
        );
        let (da, db_) = (dump(&pair.direct, world), dump(&pair.steps, world));
        if da != db_ {
            let diff: Vec<_> = da
                .iter()
                .zip(&db_)
                .filter(|(x, y)| x != y)
                .take(3)
                .collect();
            panic!(
                "{} case {case}: {} rows against {}, first differing {diff:?}: {statements:?}",
                world.name,
                da.len(),
                db_.len()
            );
        }
        for r in &results[0] {
            if r.is_ok() { ok += 1 } else { failed += 1 }
        }
    }
    (ok, failed)
}

#[test]
fn direct_and_steps_agree_on_random_statements() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (mut ok, mut failed) = (0, 0);
    for (i, world) in WORLDS.iter().enumerate() {
        for seed in 0..4 {
            let (o, f) = one_world(world, 1 + seed + 100 * i as u64, 400);
            ok += o;
            failed += f;
        }
    }
    eprintln!("direct vs steps: {ok} statements ran, {failed} failed the same way on both");
    let ran = failpoints::direct_runs();
    eprintln!("the direct insert ran {ran} statements");
    assert!(
        ok > 1000 && failed > 100 && ran > 500,
        "{ok} {failed} {ran}"
    );
}

fn small(path_tag: &str) -> (Database, Database, PathBuf) {
    let p = std::env::temp_dir().join(format!(
        "humemdb-direct-{}-{path_tag}.db",
        std::process::id()
    ));
    for s in ["", "-wal", "-shm"] {
        let mut q = p.clone().into_os_string();
        q.push(s);
        let _ = std::fs::remove_file(q);
    }
    let a = Database::open(&p).unwrap();
    a.execute_batch(
        "CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT); \
         CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)",
    )
    .unwrap();
    let b = Database::open(&p).unwrap();
    (a, b, p)
}

fn rows(list: &[(i64, Value)]) -> Value {
    Value::List(
        list.iter()
            .map(|(id, a)| {
                Value::Map(BTreeMap::from([
                    ("id".to_owned(), Value::Integer(*id)),
                    ("a".to_owned(), a.clone()),
                ]))
            })
            .collect(),
    )
}

const BATCH: &str = "UNWIND $rows AS r CREATE (:M {id: r.id, a: r.a})";

#[test]
fn a_bad_row_in_a_batch_leaves_nothing_and_gives_the_error_of_the_steps() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (db, _other, _p) = small("bad-row");
    let bad = [
        // the third row has the key of the first: a duplicate inside the batch
        rows(&[(1, 1.into()), (2, 2.into()), (1, 3.into())]),
        // the fourth row has a text where the column stores integers
        rows(&[(1, 1.into()), (2, 2.into()), (3, 3.into()), (4, "x".into())]),
        // a value beyond what an integer column keeps unchanged is a real
        rows(&[(1, 1.into()), (2, Value::Real(2.0))]),
    ];
    for list in bad {
        let mut errors = Vec::new();
        for direct in [true, false] {
            failpoints::set_direct(direct);
            let ran = failpoints::direct_runs();
            errors.push(
                db.cypher(BATCH, &[("rows", list.clone())])
                    .unwrap_err()
                    .to_string(),
            );
            assert_eq!(
                failpoints::direct_runs(),
                ran,
                "a failing batch is not a direct run"
            );
            let n = db.query("SELECT count(*) FROM m", &[]).unwrap().to_values();
            assert_eq!(n, vec![vec![Value::Integer(0)]], "nothing is left behind");
        }
        assert_eq!(errors[0], errors[1]);
    }
    failpoints::set_direct(true);
    let ran = failpoints::direct_runs();
    let good = rows(&[(1, 1.into()), (2, 2.into()), (3, 3.into())]);
    let out = db.cypher(BATCH, &[("rows", good)]).unwrap();
    assert_eq!(
        failpoints::direct_runs(),
        ran + 1,
        "a good batch is a direct run"
    );
    assert_eq!(out.counters.unwrap().nodes_created, 3);
    failpoints::set_direct(false);
}

#[test]
fn a_trigger_or_a_schema_change_of_another_connection_is_seen_by_the_next_call() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (db, other, _p) = small("trigger");
    failpoints::set_direct(true);
    let one = |id: i64| {
        db.cypher("CREATE (:M {id: $id, a: 1})", &[("id", Value::Integer(id))])
            .map(|_| ())
    };
    let ran = failpoints::direct_runs();
    one(1).unwrap();
    assert_eq!(failpoints::direct_runs(), ran + 1);
    // another connection adds a trigger that changes the row: the next call is not direct, and
    // the trigger's work is there (and the read-back refuses, as it does without the direct path)
    other
        .execute_batch(
            "CREATE TRIGGER mt AFTER INSERT ON m BEGIN UPDATE m SET a = 5 WHERE id = new.id; END",
        )
        .unwrap();
    let ran = failpoints::direct_runs();
    let first = one(2).map_err(|e| e.to_string());
    assert_eq!(
        failpoints::direct_runs(),
        ran,
        "a table with a trigger takes the steps"
    );
    failpoints::set_direct(false);
    let again = one(3).map_err(|e| e.to_string());
    assert_eq!(first.is_err(), again.is_err());
    // the trigger goes, and the direct insert is back
    other.execute_batch("DROP TRIGGER mt").unwrap();
    failpoints::set_direct(true);
    let ran = failpoints::direct_runs();
    one(10).unwrap();
    assert_eq!(failpoints::direct_runs(), ran + 1);
    // a temporary trigger of the connection that writes: the steps, and the same rows
    failpoints::set_direct(true);
    db.execute_batch(
        "CREATE TEMP TRIGGER tt AFTER INSERT ON main.m BEGIN UPDATE main.m SET s = 't' WHERE id = new.id; END",
    )
    .unwrap();
    let ran = failpoints::direct_runs();
    one(12).unwrap();
    assert_eq!(
        failpoints::direct_runs(),
        ran,
        "a temporary trigger takes the steps"
    );
    assert_eq!(
        db.query("SELECT s FROM m WHERE id = 12", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::Text("t".into())]]
    );
    db.execute_batch("DROP TRIGGER temp.tt").unwrap();
    // a column is added by another connection: the program is compiled again, and still agrees
    other
        .execute_batch("ALTER TABLE m ADD COLUMN extra TEXT DEFAULT 'd'")
        .unwrap();
    one(11).unwrap();
    let t = db
        .query("SELECT extra FROM m WHERE id = 11", &[])
        .unwrap()
        .to_values();
    assert_eq!(t, vec![vec![Value::Text("d".into())]]);
    failpoints::set_direct(false);
}
