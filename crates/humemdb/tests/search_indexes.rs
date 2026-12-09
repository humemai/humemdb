//! Search indexes after every kind of write (humemdb#238, humemdb#243): `CREATE FULLTEXT INDEX`
//! and `CREATE VECTOR INDEX` on a table whose key is an integer (the key is the `rowid` of the
//! FTS5 or `vec1` table) and on a table whose key is text (a key table gives each key a `rowid`).
//! After each write, every search must return what the table holds: no row for text or a vector
//! that a row no longer has, and no row missing.

use humemdb::{Database, Value};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Key {
    Integer,
    Text,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Indexes {
    FullText,
    Vector,
    Both,
}

const FULLTEXT: &str = "CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]";
const VECTOR: &str = "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:doc) ON n.embedding OPTIONS \
                      {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}";
const K: usize = 3;

/// The key as the table and a result show it.
fn show(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Text(s) => s.clone(),
        other => panic!("{other:?}"),
    }
}

struct Fixture {
    db: Database,
    key: Key,
    seed: u64,
    words: Vec<String>,
    vectors: Vec<Vec<f64>>,
}

impl Fixture {
    fn new(key: Key, indexes: Indexes, recursive_triggers: bool) -> Fixture {
        let db = Database::open_in_memory().unwrap();
        if !recursive_triggers {
            db.execute("PRAGMA recursive_triggers = OFF", &[]).unwrap();
        }
        let key_type = match key {
            Key::Integer => "INTEGER PRIMARY KEY",
            Key::Text => "TEXT PRIMARY KEY",
        };
        db.execute(
            &format!(
                "CREATE TABLE doc(id {key_type}, slug TEXT UNIQUE, body TEXT, embedding BLOB)"
            ),
            &[],
        )
        .unwrap();
        let mut f = Fixture {
            db,
            key,
            seed: 7,
            words: Vec::new(),
            vectors: Vec::new(),
        };
        // rows that exist before the index does
        for i in 1..=3 {
            f.put(i, &format!("s{i}"), "INSERT", "");
        }
        if indexes != Indexes::Vector {
            f.db.cypher(FULLTEXT, &[]).unwrap();
        }
        if indexes != Indexes::FullText {
            f.db.cypher(VECTOR, &[]).unwrap();
        }
        for i in 4..=6 {
            f.put(i, &format!("s{i}"), "INSERT", "");
        }
        f
    }

    fn id(&self, i: i64) -> Value {
        match self.key {
            Key::Integer => Value::Integer(i),
            Key::Text => Value::Text(format!("id-{i}")),
        }
    }

    fn next(&mut self) -> f64 {
        self.seed = self
            .seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.seed >> 33) as f64 / (1u64 << 31) as f64) * 2.0 - 1.0
    }

    /// A word and a vector that no other version of any row has.
    fn version(&mut self) -> (String, String, Vec<f64>) {
        let word = format!("zq{:05}z", self.words.len() + 1);
        let vector: Vec<f64> = (0..4).map(|_| (self.next() * 1e4).round() / 1e4).collect();
        let json = format!("{vector:?}");
        self.words.push(word.clone());
        self.vectors.push(vector.clone());
        (format!("common {word}"), json, vector)
    }

    fn put(&mut self, i: i64, slug: &str, verb: &str, tail: &str) {
        let (body, embedding, _) = self.version();
        self.db
            .execute(
                &format!("{verb} INTO doc(id, slug, body, embedding) VALUES (?, ?, ?, vec1_from_json(?)) {tail}"),
                &[self.id(i), slug.into(), body.into(), embedding.into()],
            )
            .unwrap();
    }

    /// The rows of the table: key, body, vector.
    fn table(&self) -> Vec<(String, String, Vec<f64>)> {
        let rows = self
            .db
            .query("SELECT id, body, embedding FROM doc", &[])
            .unwrap();
        rows.to_values()
            .iter()
            .map(|r| {
                let v: Vec<f64> = match &r[2] {
                    // a blob of 32-bit floats, rounded as the vectors of the test are
                    Value::Blob(b) => b
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| f32::from_ne_bytes(*c))
                        .map(|x| (f64::from(x) * 1e4).round() / 1e4)
                        .collect(),
                    other => panic!("{other:?}"),
                };
                let Value::Text(b) = &r[1] else {
                    panic!("{:?}", r[1])
                };
                (show(&r[0]), b.clone(), v)
            })
            .collect()
    }

    fn full_text(&self, word: &str, limit: usize) -> Vec<String> {
        let rows = self
            .db
            .cypher(
                "CALL db.index.fulltext.queryNodes('ft', $w, {limit: $l}) YIELD node, score \
                 RETURN node.id AS id",
                &[("w", word.into()), ("l", Value::Integer(limit as i64))],
            )
            .unwrap();
        rows.to_values().iter().map(|r| show(&r[0])).collect()
    }

    fn nearest(&self, q: &[f64], k: usize) -> Vec<(String, f64)> {
        let rows = self
            .db
            .cypher(
                "CALL db.index.vector.queryNodes('ve', $k, $q) YIELD node, score \
                 RETURN node.id AS id, score",
                &[
                    ("k", Value::Integer(k as i64)),
                    (
                        "q",
                        Value::List(q.iter().map(|x| Value::Real(*x)).collect()),
                    ),
                ],
            )
            .unwrap();
        rows.to_values()
            .iter()
            .map(|r| {
                let Value::Real(s) = r[1] else {
                    panic!("{:?}", r[1])
                };
                (show(&r[0]), s)
            })
            .collect()
    }

    /// `(wrong rows, missing rows)` over every search for a word or vector that any row ever
    /// had, as `(full text, vector)`.
    fn judge(&self, indexes: Indexes) -> ((usize, usize), (usize, usize)) {
        let live = self.table();
        let (mut fw, mut fm) = (0, 0);
        if indexes != Indexes::Vector {
            for word in self.words.iter().map(String::as_str).chain(["common"]) {
                let truth: Vec<&str> = live
                    .iter()
                    .filter(|r| r.1.split(' ').any(|w| w == word))
                    .map(|r| r.0.as_str())
                    .collect();
                // a limit of the number of matches: an entry that takes a place shows as missing
                let got = self.full_text(word, truth.len().max(1));
                fw += got.iter().filter(|g| !truth.contains(&g.as_str())).count();
                fw += got.len() - got.iter().collect::<std::collections::BTreeSet<_>>().len();
                fm += truth
                    .iter()
                    .filter(|t| !got.iter().any(|g| g == *t))
                    .count();
            }
        }
        let (mut vw, mut vm) = (0, 0);
        if indexes != Indexes::FullText {
            for q in &self.vectors {
                let mut ranked: Vec<(&str, f64)> = live
                    .iter()
                    .map(|r| (r.0.as_str(), cosine(&r.2, q)))
                    .collect();
                ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
                let truth: Vec<&str> = ranked.iter().take(K).map(|r| r.0).collect();
                let got = self.nearest(q, K);
                for (id, score) in &got {
                    let row = live.iter().find(|r| &r.0 == id);
                    // the score is Neo4j's: (1 + cos) / 2
                    let right = row.is_some_and(|r| {
                        truth.contains(&id.as_str())
                            && (score - (1.0 + cosine(&r.2, q)) / 2.0).abs() < 1e-4
                    });
                    vw += usize::from(!right);
                }
                vm += truth
                    .iter()
                    .filter(|t| !got.iter().any(|g| g.0 == **t))
                    .count();
            }
        }
        ((fw, fm), (vw, vm))
    }
}

fn cosine(a: &[f64], b: &[f64]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    dot / (a.iter().map(|x| x * x).sum::<f64>() * b.iter().map(|x| x * x).sum::<f64>()).sqrt()
}

type Write = fn(&mut Fixture);

/// The writes that can change what a search must return, by the statement that makes them.
const WRITES: &[(&str, Write)] = &[
    ("insert", |f| f.put(7, "s7", "INSERT", "")),
    ("update of the text and the vector", |f| {
        let (body, embedding, _) = f.version();
        let id = f.id(2);
        f.db.execute(
            "UPDATE doc SET body = ?, embedding = vec1_from_json(?) WHERE id = ?",
            &[body.into(), embedding.into(), id],
        )
        .unwrap();
    }),
    ("update of the key", |f| {
        let new = f.id(70);
        let old = f.id(2);
        f.db.execute(
            "UPDATE doc SET id = ?, slug = 's70' WHERE id = ?",
            &[new, old],
        )
        .unwrap();
    }),
    ("delete", |f| {
        let id = f.id(3);
        f.db.execute("DELETE FROM doc WHERE id = ?", &[id]).unwrap();
    }),
    ("delete, then insert", |f| {
        let id = f.id(6);
        f.db.execute("DELETE FROM doc WHERE id = ?", &[id]).unwrap();
        f.put(7, "s7", "INSERT", "");
    }),
    ("upsert", |f| {
        f.put(
            2,
            "s2",
            "INSERT",
            "ON CONFLICT(id) DO UPDATE SET body = excluded.body, embedding = excluded.embedding",
        );
    }),
    ("insert or ignore", |f| {
        f.put(2, "s2", "INSERT OR IGNORE", "")
    }),
    ("replace of an existing key", |f| {
        f.put(2, "s2", "INSERT OR REPLACE", "")
    }),
    ("replace of the newest row", |f| {
        f.put(6, "s6", "INSERT OR REPLACE", "")
    }),
    (
        "replace that removes a row through a second unique column",
        |f| {
            f.put(7, "s2", "INSERT OR REPLACE", "");
        },
    ),
    ("delete, then VACUUM", |f| {
        let (a, b) = (f.id(1), f.id(2));
        f.db.execute("DELETE FROM doc WHERE id IN (?, ?)", &[a, b])
            .unwrap();
        f.db.execute("VACUUM", &[]).unwrap();
    }),
    ("a write by Cypher", |f| {
        let id = f.id(7);
        let (body, _, vector) = f.version();
        // Cypher writes the list, which a vector column stores as a blob; the SQL writes of the
        // other cases keep JSON text, as a file from before the blobs does
        let has_vector =
            f.db.query(
                "SELECT count(*) FROM sqlite_schema WHERE sql LIKE '%vec1%'",
                &[],
            )
            .unwrap()
            .to_values()[0][0]
                != Value::from(0);
        let embedding = if has_vector {
            Value::List(vector.iter().map(|x| Value::Real(*x)).collect())
        } else {
            Value::Blob(
                vector
                    .iter()
                    .flat_map(|x| (*x as f32).to_ne_bytes())
                    .collect(),
            )
        };
        f.db.cypher(
            "CREATE (:doc {id: $id, slug: 's7', body: $body, embedding: $embedding})",
            &[("id", id), ("body", body.into()), ("embedding", embedding)],
        )
        .unwrap();
        assert_eq!(vector.len(), 4);
    }),
];

fn check(key: Key, indexes: Indexes, recursive_triggers: bool) -> Vec<String> {
    let mut failures = Vec::new();
    for (name, write) in WRITES {
        let mut f = Fixture::new(key, indexes, recursive_triggers);
        let before = f.judge(indexes);
        if before != ((0, 0), (0, 0)) {
            failures.push(format!("{name}: wrong before the write: {before:?}"));
            continue;
        }
        write(&mut f);
        let after = f.judge(indexes);
        if after != ((0, 0), (0, 0)) {
            failures.push(format!(
                "{name}: (wrong, missing) full text and vector: {after:?}"
            ));
        }
    }
    failures
}

#[test]
fn every_write_keeps_a_full_text_index_right_for_an_integer_key() {
    assert_eq!(
        check(Key::Integer, Indexes::FullText, true),
        Vec::<String>::new()
    );
}

#[test]
fn every_write_keeps_a_vector_index_right_for_an_integer_key() {
    assert_eq!(
        check(Key::Integer, Indexes::Vector, true),
        Vec::<String>::new()
    );
}

#[test]
fn every_write_keeps_both_indexes_right_for_an_integer_key() {
    assert_eq!(
        check(Key::Integer, Indexes::Both, true),
        Vec::<String>::new()
    );
}

#[test]
fn every_write_keeps_a_full_text_index_right_for_a_text_key() {
    assert_eq!(
        check(Key::Text, Indexes::FullText, true),
        Vec::<String>::new()
    );
}

#[test]
fn every_write_keeps_a_vector_index_right_for_a_text_key() {
    assert_eq!(
        check(Key::Text, Indexes::Vector, true),
        Vec::<String>::new()
    );
}

#[test]
fn every_write_keeps_both_indexes_right_for_a_text_key() {
    assert_eq!(check(Key::Text, Indexes::Both, true), Vec::<String>::new());
}

/// The cases that #243 reports, with the script of that issue.
#[test]
fn insert_or_replace_with_a_full_text_index_forgets_the_old_text_and_with_a_vector_index_succeeds()
{
    for indexes in [Indexes::FullText, Indexes::Vector] {
        let mut f = Fixture::new(Key::Integer, indexes, true);
        f.put(1, "again", "INSERT OR REPLACE", "");
        assert_eq!(f.judge(indexes), ((0, 0), (0, 0)));
    }
}

/// Another program may write the file with `recursive_triggers` off. A text key is still right
/// for full text, since the insert trigger takes a key out before it adds it, and a search reads
/// only entries whose row exists.
#[test]
fn a_full_text_index_of_a_text_key_stays_right_when_recursive_triggers_are_off() {
    assert_eq!(
        check(Key::Text, Indexes::FullText, false),
        Vec::<String>::new()
    );
}

/// The risk that the documentation names: with the setting off, a replace that removes a row
/// through a second unique column leaves its vector in the index, and a search of `K` rows can
/// return fewer. Nothing else comes up short or wrong.
#[test]
fn a_vector_search_can_come_up_short_when_recursive_triggers_are_off() {
    let failures = check(Key::Text, Indexes::Vector, false);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(
        failures[0].starts_with("replace that removes a row through a second unique column"),
        "{failures:?}"
    );
}

#[test]
fn humemdb_connections_have_recursive_triggers_on() {
    let db = Database::open_in_memory().unwrap();
    let rows = db.query("PRAGMA recursive_triggers", &[]).unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::Integer(1)]]);
}

fn names(db: &Database, like: &str) -> Vec<String> {
    let rows = db
        .query(
            "SELECT name FROM sqlite_schema WHERE name LIKE ? ESCAPE '\\' AND name NOT LIKE '%\\_data' ESCAPE '\\' \
             AND name NOT LIKE '%\\_idx' ESCAPE '\\' AND name NOT LIKE '%\\_docsize' ESCAPE '\\' \
             AND name NOT LIKE '%\\_config' ESCAPE '\\' ORDER BY name",
            &[like.into()],
        )
        .unwrap();
    rows.to_values().iter().map(|r| show(&r[0])).collect()
}

#[test]
fn a_key_table_is_made_only_for_a_key_that_is_not_an_integer_and_dropped_with_the_index() {
    for (key, tables) in [(Key::Integer, 0), (Key::Text, 1)] {
        let f = Fixture::new(key, Indexes::Both, true);
        assert_eq!(
            names(&f.db, "humemdb\\_key\\_%").len(),
            2 * tables,
            "{key:?}"
        );
        // a key table is not a node label
        let labels =
            f.db.cypher("MATCH (n:doc) RETURN count(n) AS c", &[])
                .unwrap();
        assert_eq!(labels.to_values()[0][0], Value::Integer(6));
        f.db.cypher("DROP INDEX ft", &[]).unwrap();
        assert_eq!(names(&f.db, "humemdb\\_key\\_%").len(), tables, "{key:?}");
        f.db.cypher("DROP INDEX ve", &[]).unwrap();
        assert_eq!(
            names(&f.db, "humemdb\\_%"),
            vec!["humemdb_objects".to_owned()]
        );
        let left =
            f.db.query("SELECT count(*) FROM humemdb_objects", &[])
                .unwrap();
        assert_eq!(left.to_values()[0][0], Value::Integer(0));
        // the user's table is as it was
        assert_eq!(f.table().len(), 6);
    }
}

#[test]
fn an_index_made_twice_and_a_table_filled_before_the_index_are_searched() {
    let f = Fixture::new(Key::Text, Indexes::Both, true);
    f.db.cypher(FULLTEXT, &[]).unwrap();
    f.db.cypher(VECTOR, &[]).unwrap();
    // 6 rows, 3 of them there before the index: one entry each
    assert_eq!(f.full_text("common", 100).len(), 6);
    assert_eq!(f.judge(Indexes::Both), ((0, 0), (0, 0)));
    let keys =
        f.db.query("SELECT count(*) FROM humemdb_key_ft", &[])
            .unwrap();
    assert_eq!(keys.to_values()[0][0], Value::Integer(6));
}

#[test]
fn a_null_key_is_not_searched_and_does_not_stop_the_index_or_the_writes() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE doc(id TEXT PRIMARY KEY, body TEXT)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO doc VALUES ('a', 'apple'), (NULL, 'apple pie')",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (NULL, 'apple tart'), ('b', 'apple jam')",
        &[],
    )
    .unwrap();
    db.execute("UPDATE doc SET body = 'apple sauce' WHERE id = 'a'", &[])
        .unwrap();
    let rows = db
        .cypher(
            "CALL db.index.fulltext.queryNodes('ft', 'apple') YIELD node RETURN node.id AS id ORDER BY id",
            &[],
        )
        .unwrap();
    let found: Vec<String> = rows.to_values().iter().map(|r| show(&r[0])).collect();
    assert_eq!(found, ["a", "b"]);
}

#[test]
fn keys_that_the_table_compares_without_case_are_one_key_in_the_index() {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE doc(id TEXT PRIMARY KEY COLLATE NOCASE, body TEXT)",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO doc VALUES ('Ada', 'first')", &[])
        .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]",
        &[],
    )
    .unwrap();
    db.execute("INSERT OR REPLACE INTO doc VALUES ('ADA', 'second')", &[])
        .unwrap();
    let search = |w: &str| {
        db.cypher(
            "CALL db.index.fulltext.queryNodes('ft', $w) YIELD node RETURN node.id AS id",
            &[("w", w.into())],
        )
        .unwrap()
        .to_values()
        .iter()
        .map(|r| show(&r[0]))
        .collect::<Vec<_>>()
    };
    assert_eq!(search("first"), Vec::<String>::new());
    assert_eq!(search("second"), ["ADA"]);
}

#[test]
fn a_composite_key_is_refused_with_the_reason() {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE doc(a TEXT, b TEXT, body TEXT, PRIMARY KEY (a, b))",
        &[],
    )
    .unwrap();
    let error = db
        .cypher(
            "CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("schema.index.vector_fulltext"), "{error}");
    assert!(error.contains("composite key"), "{error}");
}
