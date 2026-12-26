//! The write patterns of #18 and #158 against the search indexes: every way a caller can write
//! the `doc` table that the full-text and vector indexes keep up with, in SQL and in Cypher,
//! one statement after another on a few row ids so that statements collide (`INSERT OR
//! REPLACE`, `REPLACE INTO`, an upsert, an update of the row id, an update that replaces
//! another row, a delete of everything, a reused row id, a block that rolls back, a batch that
//! fails half way). After each statement, failed or not, the two indexes must equal the table
//! (`indexes_match_table`); the table is the only truth. `HUMEMDB_WRITE_STATEMENTS` and
//! `HUMEMDB_WRITE_SEED` change the size and the seed.

use humemdb::{Database, Value};
use humemdb_crash::{DIM, FILE, Rng, as_list, indexes_match_table, setup, token};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

const IDS: u64 = 10;

fn vector(r: &mut Rng) -> String {
    let v: Vec<String> = (0..DIM)
        .map(|_| format!("{:.3}", (r.below(2001) as f64 - 1000.0) / 1000.0))
        .collect();
    format!("[{}]", v.join(", "))
}

/// One statement: its text, its parameters, and the language.
struct Stmt {
    kind: &'static str,
    cypher: bool,
    text: String,
    params: Vec<(&'static str, Value)>,
}

fn sql(kind: &'static str, text: &str, params: Vec<(&'static str, Value)>) -> Stmt {
    Stmt {
        kind,
        cypher: false,
        text: text.into(),
        params,
    }
}

fn cypher(kind: &'static str, text: &str, params: Vec<(&'static str, Value)>) -> Stmt {
    Stmt {
        kind,
        cypher: true,
        text: text.into(),
        // SQL takes the vector through `vector_from_json`, Cypher as a list
        params: params
            .into_iter()
            .map(|(k, v)| match v {
                Value::Text(t) if k == "emb" => (k, as_list(&t)),
                v => (k, v),
            })
            .collect(),
    }
}

fn pick(r: &mut Rng, n: i64) -> Stmt {
    let id = 1 + r.below(IDS) as i64;
    let other = 1 + r.below(IDS) as i64;
    let body = format!("w{} w{} {}", r.below(16), r.below(16), token(n));
    let emb = vector(r);
    let p = |id: i64| {
        vec![
            ("id", Value::from(id)),
            ("body", Value::from(body.clone())),
            ("emb", Value::from(emb.clone())),
        ]
    };
    match r.below(24) {
        0 | 1 => sql(
            "insert",
            "INSERT INTO doc(id, body, embedding) VALUES (:id, :body, vector_from_json(:emb))",
            p(id),
        ),
        2 => sql(
            "insert or replace",
            "INSERT OR REPLACE INTO doc(id, body, embedding) VALUES (:id, :body, vector_from_json(:emb))",
            p(id),
        ),
        3 => sql(
            "replace into",
            "REPLACE INTO doc(id, body, embedding) VALUES (:id, :body, vector_from_json(:emb))",
            p(id),
        ),
        4 => sql(
            "upsert",
            "INSERT INTO doc(id, body, embedding) VALUES (:id, :body, vector_from_json(:emb)) \
             ON CONFLICT(id) DO UPDATE SET body = excluded.body, embedding = excluded.embedding",
            p(id),
        ),
        5 => sql(
            "upsert of the body",
            "INSERT INTO doc(id, body, embedding) VALUES (:id, :body, vector_from_json(:emb)) \
             ON CONFLICT(id) DO UPDATE SET body = excluded.body",
            p(id),
        ),
        6 => sql(
            "insert or ignore",
            "INSERT OR IGNORE INTO doc(id, body, embedding) VALUES (:id, :body, vector_from_json(:emb))",
            p(id),
        ),
        7 => sql(
            "update of the body",
            "UPDATE doc SET body = :body WHERE id = :id",
            p(id),
        ),
        8 => sql(
            "update of the vector",
            "UPDATE doc SET embedding = vector_from_json(:emb) WHERE id = :id",
            p(id),
        ),
        9 => sql(
            "update of both",
            "UPDATE doc SET body = :body, embedding = vector_from_json(:emb) WHERE id = :id",
            p(id),
        ),
        10 => sql(
            "update of the row id",
            "UPDATE doc SET id = :other WHERE id = :id",
            vec![("id", id.into()), ("other", (IDS as i64 + other).into())],
        ),
        11 => sql(
            "update of the row id onto another row",
            "UPDATE OR REPLACE doc SET id = :other WHERE id = :id",
            vec![("id", id.into()), ("other", other.into())],
        ),
        12 => sql(
            "update of every row",
            "UPDATE doc SET body = body || ' ' || :body",
            vec![("body", body.clone().into())],
        ),
        13 | 14 => sql("delete", "DELETE FROM doc WHERE id = :id", p(id)),
        15 => {
            if r.below(4) == 0 {
                sql("delete of everything", "DELETE FROM doc", vec![])
            } else {
                sql(
                    "delete of the highest id, then a new row at it",
                    "DELETE FROM doc WHERE id = (SELECT max(id) FROM doc)",
                    vec![],
                )
            }
        }
        16 => sql(
            "insert from a select",
            "INSERT OR REPLACE INTO doc(id, body, embedding) \
             SELECT id + 1, body || ' ' || :body, embedding FROM doc",
            vec![("body", body.clone().into())],
        ),
        17 => cypher(
            "cypher create",
            "CREATE (:doc {id: $id, body: $body, embedding: $emb})",
            p(id),
        ),
        18 => cypher(
            "cypher merge",
            "MERGE (d:doc {id: $id}) ON CREATE SET d.body = $body, d.embedding = $emb \
             ON MATCH SET d.body = $body",
            p(id),
        ),
        19 => cypher(
            "cypher set",
            "MATCH (d:doc {id: $id}) SET d.body = $body, d.embedding = $emb",
            p(id),
        ),
        20 => cypher(
            "cypher set from a map",
            "MATCH (d:doc {id: $id}) SET d += {body: $body}",
            p(id),
        ),
        22 => sql(
            "insert of a child row",
            "INSERT INTO note(id, doc) VALUES (:id, :other)",
            vec![("id", (n % 40 + 1).into()), ("other", other.into())],
        ),
        23 => sql(
            "delete of a child row",
            "DELETE FROM note WHERE id = :id",
            vec![("id", (n % 40 + 1).into())],
        ),
        _ => {
            if r.below(3) == 0 {
                cypher(
                    "cypher delete of everything",
                    "MATCH (d:doc) DELETE d",
                    vec![],
                )
            } else {
                cypher("cypher delete", "MATCH (d:doc {id: $id}) DELETE d", p(id))
            }
        }
    }
}

/// Named parameters as SQLite's numbered ones, in the order of first use.
fn bind(s: &Stmt) -> (String, Vec<Value>) {
    let mut text = s.text.clone();
    let mut values = Vec::new();
    for (k, v) in &s.params {
        let tag = format!(":{k}");
        while let Some(at) = text.find(&tag) {
            values.push(v.clone());
            text.replace_range(at..at + tag.len(), &format!("?{}", values.len()));
        }
    }
    (text, values)
}

fn run(db: &Database, s: &Stmt) -> Result<(), String> {
    if s.cypher {
        db.cypher(&s.text, &s.params)
            .map(|_| ())
            .map_err(|e| e.to_string())
    } else {
        let (text, values) = bind(s);
        db.execute(&text, &values)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

fn run_in(tx: &humemdb::Transaction<'_>, s: &Stmt) -> humemdb::Result<()> {
    if s.cypher {
        tx.cypher(&s.text, &s.params).map(|_| ())
    } else {
        let (text, values) = bind(s);
        tx.execute(&text, &values).map(|_| ())
    }
}

/// Every table that the statements write, as rows.
fn snapshot(db: &Database) -> Vec<Vec<Vec<Value>>> {
    [
        "SELECT id, body, vector_to_json(embedding) FROM doc ORDER BY id",
        "SELECT id, doc FROM note ORDER BY id",
    ]
    .iter()
    .map(|q| db.query(q, &[]).unwrap().to_values())
    .collect()
}

#[test]
fn no_way_to_write_a_row_leaves_an_index_apart_from_its_table() {
    let statements: i64 = env("HUMEMDB_WRITE_STATEMENTS", 600);
    let seed: u64 = env("HUMEMDB_WRITE_SEED", 158);
    let dir = std::env::temp_dir().join(format!("humemdb-writes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join(FILE);
    setup(&db_path).unwrap();
    let db = Database::open(&db_path).unwrap();
    // a child table: a delete of a doc row, by any statement, takes its children with it
    db.execute_batch(
        "CREATE TABLE note(id INTEGER PRIMARY KEY, doc INTEGER NOT NULL \
         REFERENCES doc(id) ON DELETE CASCADE)",
    )
    .unwrap();
    let mut r = Rng::new(seed);
    let mut gone: Vec<String> = Vec::new();
    let (mut ok, mut failed) = (0, 0);
    let mut by_kind: std::collections::BTreeMap<&str, (u32, u32)> = Default::default();
    for n in 1..=statements {
        let mut s = pick(&mut r, n);
        gone.push(token(n));
        let mut before = None;
        let result = match r.below(12) {
            // a block of two or three statements that ends in an error: all of it rolls back,
            // the rows and what the triggers wrote to the indexes
            0 => {
                let more = [pick(&mut r, n), pick(&mut r, n)];
                s.kind = "block that rolls back";
                before = Some(snapshot(&db));
                db.transaction(|tx| {
                    // a statement that fails inside the block fails the block only through us
                    let _ = run_in(tx, &s);
                    for m in &more {
                        let _ = run_in(tx, m);
                    }
                    Err::<(), _>(humemdb::Error::Misuse("rolled back by the test".into()))
                })
                .map_err(|e| e.to_string())
            }
            // a batch whose second statement fails: SQLite has committed the first by then,
            // and the indexes must agree with the table either way
            1 => {
                s.kind = "batch that fails half way";
                db.execute_batch(
                    "INSERT OR REPLACE INTO doc(id, body, embedding) \
                     VALUES (99, 'half batch', vector_from_json('[0,0,0,0,0,0,0,1]')); \
                     INSERT INTO doc(id) VALUES (98)",
                )
                .map_err(|e| e.to_string())
            }
            _ => run(&db, &s),
        };
        let e = by_kind.entry(s.kind).or_default();
        match &result {
            Ok(()) => {
                ok += 1;
                e.0 += 1;
            }
            Err(err) => {
                if s.kind.starts_with("cypher delete") {
                    println!("{}: {err}", s.kind);
                }
                failed += 1;
                e.1 += 1;
            }
        }
        if let Some(before) = before {
            assert_eq!(
                snapshot(&db),
                before,
                "statement {n}: a block that rolled back left a change in the tables"
            );
        }
        let orphans = db
            .query("PRAGMA foreign_key_check", &[])
            .unwrap()
            .to_values();
        assert!(
            orphans.is_empty(),
            "after statement {n} ({}: {} {:?}): child rows without their parent: {orphans:?}",
            s.kind,
            s.text,
            s.params
        );
        if let Err(e) = indexes_match_table(&db, if n % 25 == 0 { &gone } else { &[] }) {
            panic!(
                "after statement {n} ({}: {} {:?}, result {result:?}): {e}\nkept {}",
                s.kind,
                s.text,
                s.params,
                dir.display()
            );
        }
    }
    println!("{ok} statements ran, {failed} failed");
    for (k, (a, b)) in &by_kind {
        println!("  {k}: {a} ran, {b} failed");
        assert!(
            *a > 0 || *b < 10 || k.starts_with("b"),
            "no {k} ran: the test does not test it"
        );
    }
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The hazard that `docs/cypher.md` ("Recursive triggers", #243) documents: with
/// `PRAGMA recursive_triggers = OFF` (the setting of a program that writes the file without
/// HumemDB), `INSERT OR REPLACE` leaves the old text in a full-text index, which a search then
/// returns. A vector index is right either way. The test keeps the page true.
#[test]
fn recursive_triggers_off_is_the_documented_hazard() {
    let search = |db: &Database, word: &str| {
        db.cypher(
            "CALL db.index.fulltext.queryNodes('note_text', $w) YIELD node RETURN node.id AS id",
            &[("w", word.into())],
        )
        .unwrap()
        .to_values()
    };
    let make = || {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT NOT NULL, vec BLOB NOT NULL)",
        )
        .unwrap();
        db.cypher(
            "CREATE FULLTEXT INDEX note_text IF NOT EXISTS FOR (d:note) ON EACH [d.body]",
            &[],
        )
        .unwrap();
        db.execute(
            "INSERT INTO note VALUES (1, 'alpha beta', vector_from_json('[0, 1]'))",
            &[],
        )
        .unwrap();
        db
    };
    let replace =
        "INSERT OR REPLACE INTO note VALUES (1, 'gamma delta', vector_from_json('[1, 0]'))";
    // as HumemDB opens a connection
    let db = make();
    db.execute(replace, &[]).unwrap();
    assert!(search(&db, "alpha").is_empty(), "the old text is gone");
    assert_eq!(search(&db, "gamma"), vec![vec![Value::from(1)]]);
    // a program that writes with the setting off
    let db = make();
    db.execute("PRAGMA recursive_triggers = OFF", &[]).unwrap();
    db.execute(replace, &[]).unwrap();
    assert_eq!(
        search(&db, "alpha"),
        vec![vec![Value::from(1)]],
        "documented: a search finds a row for text that the row no longer holds"
    );
    let check = db.execute(
        "INSERT INTO humemdb_fts_note_text(humemdb_fts_note_text, rank) VALUES ('integrity-check', 1)",
        &[],
    );
    assert!(
        check.is_err(),
        "FTS5's integrity check sees the stale entry"
    );
    // a vector index takes the new row in the place of the old one
    let path = std::env::temp_dir().join(format!("humemdb-replace-{}.db", std::process::id()));
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB NOT NULL)")
        .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX doc_vec IF NOT EXISTS FOR (d:doc) ON d.embedding \
         OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'euclidean'}}",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (1, vector_from_json('[0, 1]'))",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT OR REPLACE INTO doc VALUES (1, vector_from_json('[1, 0]'))",
        &[],
    )
    .unwrap();
    db.execute("PRAGMA recursive_triggers = OFF", &[]).unwrap();
    db.execute(
        "INSERT OR REPLACE INTO doc VALUES (1, vector_from_json('[0, 0]'))",
        &[],
    )
    .unwrap();
    let found = db
        .query(
            "SELECT rowid, distance FROM humemdb_vector_search('doc_vec', vector_from_json('[0, 0]'), 5)",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(found, vec![vec![Value::from(1), Value::from(0.0)]]);
    drop(db);
    for end in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{end}", path.display()));
    }
}
