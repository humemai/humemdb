//! HumemDB's own statements on a vector index that is a graph (#1079): what a transaction, another
//! process, a filter, the copy, and a backup do to it.

use std::path::PathBuf;

use humemdb::{Database, Options, Value};

/// More than the 256 distinct vectors that the graph starts at.
const ROWS: i64 = 600;
const DIM: usize = 16;

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!("humemdb-vst-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn file(&self) -> PathBuf {
        self.0.join("v.db")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn vector(seed: i64) -> Vec<f32> {
    let mut x = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (0..DIM)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x % 2_000) as f32 / 1_000.0 - 1.0
        })
        .collect()
}

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect())
}

/// Every search of it walks the graph where it has one.
fn walking() -> Options {
    Options::default().with_search_scan_up_to(0)
}

fn filled(dir: &Dir, key: &str) -> Database {
    let db = Database::open_with(dir.file(), walking()).unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE doc(id {key} PRIMARY KEY, part INTEGER, embedding BLOB)"
    ))
    .unwrap();
    db.transaction(|tx| {
        for id in 0..ROWS {
            tx.execute(
                "INSERT INTO doc VALUES (?1, ?2, ?3)",
                &[id.into(), (id % 10).into(), blob(&vector(id))],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine')",
        &[],
    )
    .unwrap();
    db
}

const NEAREST: &str =
    "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1";
const FILTERED: &str = "MATCH (d:doc) SEARCH d IN (VECTOR INDEX doc_v FOR $q WHERE d.part = $p LIMIT 10) \
                        SCORE AS s RETURN d.id AS id ORDER BY s DESC";

/// The id of the row nearest to `q`, as an integer also for a text key.
fn nearest(db: &Database, q: &[f32]) -> i64 {
    id(&db.query(NEAREST, &[blob(q)]).unwrap().to_values()[0][0])
}

fn id(v: &Value) -> i64 {
    match v {
        Value::Integer(i) => *i,
        Value::Text(t) => t.parse().unwrap(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_transaction_sees_its_own_writes_and_a_rollback_takes_them_back() {
    for key in ["INTEGER", "TEXT"] {
        let dir = Dir::new(&format!("tx-{key}"));
        let db = filled(&dir, key);
        let (new, moved) = (vector(9_001), vector(9_002));
        let before = (nearest(&db, &new), nearest(&db, &moved));
        let rolled: humemdb::Result<()> = db.transaction(|tx| {
            tx.execute("INSERT INTO doc VALUES (9001, 0, ?1)", &[blob(&new)])?;
            tx.execute(
                "UPDATE doc SET embedding = ?1 WHERE id = 5",
                &[blob(&moved)],
            )?;
            tx.execute("DELETE FROM doc WHERE id = 7", &[])?;
            let find = |q: &[f32]| -> humemdb::Result<i64> {
                Ok(id(&tx.query(NEAREST, &[blob(q)])?.to_values()[0][0]))
            };
            assert_eq!((find(&new)?, find(&moved)?), (9001, 5), "{key}");
            assert_ne!(find(&vector(7))?, 7, "{key}");
            Err(humemdb::Error::Misuse("roll back".into()))
        });
        assert!(rolled.is_err());
        assert_eq!((nearest(&db, &new), nearest(&db, &moved)), before, "{key}");
        for row in [5, 7] {
            assert_eq!(nearest(&db, &vector(row)), row, "{key}");
        }
        // the same writes, kept
        db.execute("INSERT INTO doc VALUES (9001, 0, ?1)", &[blob(&new)])
            .unwrap();
        db.execute(
            "UPDATE doc SET embedding = ?1 WHERE id = 5",
            &[blob(&moved)],
        )
        .unwrap();
        db.execute("DELETE FROM doc WHERE id = 7", &[]).unwrap();
        assert_eq!((nearest(&db, &new), nearest(&db, &moved)), (9001, 5));
        assert_ne!(nearest(&db, &vector(7)), 7);
        assert_ne!(nearest(&db, &vector(5)), 5);
    }
}

/// A `WHERE` in SQL selects the rows that the index searches among: the same rows as the exact ranking of those that pass, in the
/// index's own plan, however the condition is written.
#[test]
fn a_where_in_sql_searches_among_the_rows_that_pass() {
    for key in ["INTEGER", "TEXT"] {
        let dir = Dir::new(&format!("where-{key}"));
        drop(filled(&dir, key));
        let db = Database::open(dir.file()).unwrap();
        db.execute_batch(
            "CREATE INDEX doc_part ON doc(part); CREATE TABLE asked(part INTEGER); INSERT INTO asked VALUES (3), (4), (11)",
        )
        .unwrap();
        let near = "vector_distance(embedding, ?1, 'cosine')";
        let whole = |list: &str, from: &str, filter: &str, order: &str| {
            format!("SELECT {list} FROM {from} WHERE {filter} ORDER BY {order} LIMIT 10")
        };
        let mut searches: Vec<(String, String)> = [
            "part < 7",
            "part = 1 OR part = 2 OR part > 4",
            "part IN (1, 2, 3, 4, 5) AND embedding IS NOT NULL",
            "part IN (SELECT part FROM asked)",
            "doc.part <> 3 -- not that one\n",
            "part = 99",
            "NULL",
        ]
        .iter()
        .map(|f| {
            (
                whole("id", "doc", f, near),
                whole("id", "doc", f, &format!("{near} + 0")),
            )
        })
        .collect();
        searches.push((
            whole("d.id, d.part", "doc AS d", "d.part >= 2", near),
            whole("d.id", "doc AS d", "d.part >= 2", &format!("{near} + 0")),
        ));
        // a search for each row of another table, whose filter reads that row
        let each = |order: &str| {
            format!(
                "SELECT (SELECT id FROM doc WHERE part = asked.part ORDER BY {order} LIMIT 1) FROM asked ORDER BY rowid"
            )
        };
        searches.push((each(near), each(&format!("{near} + 0"))));
        // names that the search and the index use as well: the columns of the other table, and of the table itself
        db.execute_batch(
            "CREATE TABLE owners(name INTEGER, k INTEGER, distance INTEGER, humemdb INTEGER);
             INSERT INTO owners SELECT part, part, part, part FROM asked;
             ALTER TABLE doc ADD COLUMN \"key\" INTEGER; ALTER TABLE doc ADD COLUMN rid INTEGER;
             UPDATE doc SET \"key\" = part, rid = part",
        )
        .unwrap();
        for name in ["name", "k", "distance"] {
            let each = |order: &str| {
                format!(
                    "SELECT (SELECT id FROM doc WHERE part = {name} ORDER BY {order} LIMIT 1) FROM owners ORDER BY rowid"
                )
            };
            searches.push((each(near), each(&format!("{near} + 0"))));
        }
        // joins: on a key, a row of the index more than once or never, a table that may be missing, and a filter of either table
        db.execute_batch(
            "CREATE TABLE tag(doc, tag INTEGER, note TEXT); CREATE INDEX tag_doc ON tag(doc);
             INSERT INTO tag SELECT doc.id, value, 'n' || value FROM doc, json_each('[1, 2, 3]') WHERE part < 8;
             CREATE TABLE part(id INTEGER PRIMARY KEY, year INTEGER); INSERT INTO part SELECT DISTINCT part, 1950 + part FROM doc",
        )
        .unwrap();
        // keys of the table in another one, as numbers and as texts of any form, some of rows that are not there
        db.execute_batch(
            "CREATE TABLE seen(doc_id, at INTEGER, part INTEGER);
             INSERT INTO seen SELECT CASE id % 5 WHEN 0 THEN id WHEN 1 THEN ' ' || id WHEN 2 THEN id + 0.0 WHEN 3 THEN id || '.0' ELSE id + 0.5 END, id, 1 FROM doc;
             INSERT INTO seen VALUES (NULL, 1, 1), ('x', 1, 1), (x'31', 1, 1), (100000, 1, 1), ('1e2', 1, 1), (3, 700, 1), (3, 701, 1)",
        )
        .unwrap();
        for (from, filter) in [
            ("seen s JOIN doc ON doc.id = s.doc_id", "s.at > 40"),
            (
                "doc JOIN seen AS s ON s.doc_id = doc.id",
                "s.at < 500 OR s.at = 701",
            ),
            (
                "doc JOIN seen AS s ON s.doc_id = doc.id",
                "s.at < 500 AND doc.part > 2",
            ),
            ("doc", "id IN (SELECT doc_id FROM seen WHERE at < 500)"),
            (
                "doc",
                "id IN (SELECT doc_id FROM seen WHERE seen.part = 1 AND at % 10 = doc.part)",
            ),
            (
                "doc",
                "id IN (SELECT at FROM seen WHERE \"embedding\" IS NOT NULL)",
            ),
            (
                "doc JOIN part p ON p.id = doc.part",
                "year BETWEEN 1951 AND 1956",
            ),
            (
                "part p JOIN doc ON p.id = doc.part",
                "p.year <> 1953 AND doc.part > 1",
            ),
            ("doc, part p", "p.id = part AND year > 1954"),
            ("doc JOIN tag t ON t.doc = doc.id", "t.tag >= 2"),
            ("doc JOIN tag t ON t.doc = doc.id AND t.tag = 3", "1"),
            (
                "doc LEFT JOIN tag t ON t.doc = doc.id",
                "t.tag IS NULL OR t.tag = 1",
            ),
            (
                "doc JOIN part p ON p.id = doc.part LEFT JOIN tag t ON t.doc = doc.id",
                "p.year < 1955",
            ),
        ] {
            searches.push((
                whole("doc.id AS id", from, filter, near),
                whole("doc.id AS id", from, filter, &format!("{near} + 0")),
            ));
        }
        let left = |order: &str| {
            format!(
                "SELECT doc.id FROM doc LEFT JOIN tag t ON t.doc = doc.id AND t.tag = 1 ORDER BY {order} LIMIT 10"
            )
        };
        searches.push((left(near), left(&format!("{near} + 0"))));
        for filter in ["\"key\" < 6 AND rid > 0", "doc.rowid % 2 = 0"] {
            searches.push((
                whole("id", "doc", filter, near),
                whole("id", "doc", filter, &format!("{near} + 0")),
            ));
        }
        for seed in 0..5 {
            let q = blob(&vector(7_000 + seed));
            for (search, exact) in &searches {
                let ids = |sql: &str| -> Vec<Value> {
                    let rows = db.query(sql, std::slice::from_ref(&q)).unwrap();
                    rows.to_values().into_iter().map(|r| r[0].clone()).collect()
                };
                assert_eq!(ids(search), ids(exact), "{key}: {search}");
            }
        }
        for (sql, asks) in searches
            .iter()
            .flat_map(|(search, exact)| [(search, true), (exact, false)])
        {
            let plan = db
                .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[blob(&vector(1))])
                .unwrap();
            let plan = format!("{:?}", plan.to_values());
            assert_eq!(
                plan.contains("humemdb_vector_search"),
                asks,
                "{sql}: {plan}"
            );
        }
        // a name that the list gives is not a column of the table: the exact scan reads it
        let given = whole("id, part % 2 AS odd", "doc", "odd = 1", near);
        for row in db.query(&given, &[blob(&vector(1))]).unwrap().to_values() {
            assert_eq!(row[1], Value::Integer(1));
        }
    }
}

/// Where the rows of a join are told without the table of the vectors, they are the rows of the join.
#[test]
fn a_join_without_the_table_of_the_vectors_has_the_same_rows() {
    let dir = Dir::new("apart");
    let db = Database::open(dir.file()).unwrap();
    const BIG: i64 = 1 << 53;
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB);
         CREATE TABLE other(id INTEGER, doc_id, part INTEGER);
         CREATE TABLE more(id INTEGER);
         CREATE TABLE allowed(id INTEGER, part INTEGER)",
    )
    .unwrap();
    for i in 0..40 {
        let id = if i == 39 { BIG } else { i };
        db.query(
            "INSERT INTO doc VALUES (?, ?)",
            &[id.into(), blob(&vector(i))],
        )
        .unwrap();
    }
    db.execute(
        "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine')",
        &[],
    )
    .unwrap();
    // `USING (id)` takes the column of the first table that has it
    db.execute_batch(
        "INSERT INTO other SELECT id + 1000, id, 1 FROM doc WHERE id < 20;
         INSERT INTO more SELECT id FROM doc WHERE id < 10;
         INSERT INTO allowed SELECT id, id % 2 FROM doc",
    )
    .unwrap();
    let near = "ORDER BY vector_distance(d.embedding, ?, 'cosine')";
    let same = |rest: &str, n: usize| {
        let ids = |sql: String| -> Vec<Value> {
            let rows = db.query(&sql, &[blob(&vector(39))]).unwrap();
            rows.to_values().into_iter().map(|r| r[0].clone()).collect()
        };
        let found = ids(format!("SELECT d.id AS n FROM {rest} {near} LIMIT 5"));
        assert_eq!(
            found,
            ids(format!("SELECT d.id AS n FROM {rest} {near} + 0 LIMIT 5")),
            "{rest}"
        );
        assert_eq!(found.len(), n, "{rest}");
    };
    same(
        "doc d JOIN other o ON d.id = o.doc_id JOIN more USING (id)",
        5,
    );
    // a key as a number with a point, and as a text of one
    for key in [
        "9007199254740992.0",
        "'9007199254740992.0'",
        "char(11) || '9007199254740992'",
        "'9007199254740992' || char(11, 10)",
    ] {
        db.execute_batch(&format!(
            "DELETE FROM other; INSERT INTO other VALUES (1, {key}, 1)"
        ))
        .unwrap();
        same("doc d JOIN other o ON d.id = o.doc_id", 1);
        same("doc d WHERE d.id IN (SELECT doc_id FROM other)", 1);
    }
    // a table and a view of another database: a column that the order may mean, and rows that may be others each time
    db.execute_batch(
        "ATTACH ':memory:' AS aux;
         CREATE TABLE aux.far(id INTEGER, distance REAL);
         INSERT INTO aux.far SELECT id, -id FROM main.doc WHERE id < 30;
         CREATE VIEW aux.some AS SELECT id FROM far ORDER BY random() LIMIT 3",
    )
    .unwrap();
    let last = db
        .query(
            "SELECT f.*, vector_distance(d.embedding, ?, 'cosine') AS distance FROM doc d JOIN far f ON d.id = f.id ORDER BY distance LIMIT 1",
            &[blob(&vector(39))],
        )
        .unwrap();
    assert_eq!(last.to_values()[0][0], Value::Integer(29));
    for _ in 0..20 {
        let sql = format!("SELECT d.id FROM doc d JOIN aux.some s ON s.id = d.id {near} LIMIT 3");
        assert_eq!(
            db.query(&sql, &[blob(&vector(39))])
                .unwrap()
                .to_values()
                .len(),
            3
        );
    }
    db.execute_batch("DETACH aux").unwrap();
    // a name of the inner table that is gone is one of the table around
    db.execute_batch("ALTER TABLE doc ADD COLUMN part INTEGER; UPDATE doc SET part = id < 3")
        .unwrap();
    let inner = "doc d WHERE d.id IN (SELECT id FROM allowed WHERE part = 1)";
    same(inner, 5);
    db.execute_batch("ALTER TABLE allowed DROP COLUMN part")
        .unwrap();
    same(inner, 3);
}

#[test]
fn a_filter_is_kept_while_the_graph_is_walked() {
    let dir = Dir::new("filter");
    let db = filled(&dir, "INTEGER");
    let exact = Database::open(dir.file()).unwrap();
    let (mut found, mut wanted) = (0, 0);
    for part in 0..10i64 {
        let q = vector(20_000 + part);
        let ask = |db: &Database| -> Vec<i64> {
            db.cypher(FILTERED, &[("q", blob(&q)), ("p", part.into())])
                .unwrap()
                .to_values()
                .iter()
                .map(|r| id(&r[0]))
                .collect()
        };
        let (walked, all) = (ask(&db), ask(&exact));
        assert_eq!((walked.len(), all.len()), (10, 10));
        assert!(walked.iter().all(|id| id % 10 == part), "{walked:?}");
        wanted += all.len();
        found += all.iter().filter(|id| walked.contains(id)).count();
    }
    assert!(found * 10 >= wanted * 9, "{found} of {wanted}");
}

/// More rows than are read exactly pass: the default compares the codes of them, the other database walks the graph.
#[test]
fn comparing_the_codes_and_walking_the_graph_find_the_exact_rows() {
    let dir = Dir::new("codes");
    let walking = filled(&dir, "INTEGER");
    let linked = walking
        .query("SELECT count(*) FROM humemdb_vector_doc_v_link", &[])
        .unwrap()
        .to_values();
    assert!(id(&linked[0][0]) >= ROWS, "{linked:?}");
    let codes = Database::open(dir.file()).unwrap();
    let ask = "MATCH (d:doc) SEARCH d IN (VECTOR INDEX doc_v FOR $q WHERE d.id < $n LIMIT 10) SCORE AS s RETURN d.id AS id ORDER BY s DESC";
    let exact = "SELECT id FROM doc WHERE id < ?2 ORDER BY vector_distance(embedding, ?1, 'cosine') + 0 LIMIT 10";
    let passing = ROWS * 9 / 10;
    let mut found = [0, 0];
    for query in 0..20 {
        let q = blob(&vector(20_000 + query));
        let all: Vec<i64> = codes
            .query(exact, &[q.clone(), passing.into()])
            .unwrap()
            .to_values()
            .iter()
            .map(|r| id(&r[0]))
            .collect();
        assert_eq!(all.len(), 10);
        for (db, found) in [&codes, &walking].into_iter().zip(&mut found) {
            let rows = db
                .cypher(ask, &[("q", q.clone()), ("n", passing.into())])
                .unwrap()
                .to_values();
            assert_eq!(rows.len(), 10);
            assert!(rows.iter().all(|r| id(&r[0]) < passing));
            *found += rows.iter().filter(|r| all.contains(&id(&r[0]))).count();
        }
    }
    assert!(found[0] >= 198 && found[1] >= 190, "{found:?} of 200");
}

#[test]
fn rebuilding_after_a_shift_refreshes_the_encoding_and_keeps_live_ids() {
    const CREATE: &str = "CREATE VECTOR INDEX doc_v ON doc(embedding) \
                          WITH (metric = 'l2', quantization_bits = 4)";
    let dir = Dir::new("rebuild-shift");
    let open = || Database::open_with(dir.file(), walking()).unwrap();
    let db = open();
    let point = |x: f32| {
        let mut v = [0.0; DIM];
        v[0] = x;
        blob(&v)
    };
    let encoding = |db: &Database| {
        let meta = |key: &str| {
            db.query(
                "SELECT v FROM humemdb_vector_doc_v_meta WHERE k = ?1",
                &[key.into()],
            )
            .unwrap()
            .to_values()[0][0]
                .clone()
        };
        assert_eq!(meta("bits"), Value::Integer(4));
        let Value::Blob(center) = meta("center") else {
            panic!("missing graph center");
        };
        let Value::Real(scale) = meta("scale") else {
            panic!("missing graph scale");
        };
        (humemdb_vector_form::decode(&center).unwrap()[0], scale)
    };
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB)")
        .unwrap();
    let fill = |offset: f32, step: f32, replacement: i64| {
        db.transaction(|tx| {
            tx.execute("DELETE FROM doc", &[])?;
            for id in 1..=300_i64 {
                let key = if id == 151 { replacement } else { id };
                tx.execute(
                    "INSERT INTO doc VALUES (?1, ?2)",
                    &[key.into(), point(offset + step * id as f32)],
                )?;
            }
            Ok(())
        })
        .unwrap();
    };
    fill(0.0, 1.0, 151);
    db.execute(CREATE, &[]).unwrap();
    let original = encoding(&db);
    // Double the spread, move the window, and replace one key at the same position.
    fill(1000.0, 2.0, 900);
    assert_eq!(encoding(&db), original);
    let rows = |db: &Database| {
        db.query("SELECT id, embedding FROM doc ORDER BY id", &[])
            .unwrap()
            .to_values()
    };
    let live = rows(&db);
    let code = |db: &Database| {
        db.query(
            "SELECT code FROM humemdb_vector_doc_v_code WHERE id = 150",
            &[],
        )
        .unwrap()
        .to_values()
    };
    let old_code = code(&db);
    assert_eq!(old_code.len(), 1);
    db.transaction(|tx| {
        tx.execute("DROP INDEX doc_v", &[])?;
        tx.execute(CREATE, &[])?;
        Ok(())
    })
    .unwrap();
    let refreshed = encoding(&db);
    assert!((1000.0..1600.0).contains(&refreshed.0));
    assert!(refreshed.1 < original.1);
    let new_code = code(&db);
    assert_eq!(new_code.len(), 1);
    assert_ne!(new_code, old_code);
    let check = |db: &Database| {
        assert_eq!(encoding(db), refreshed);
        assert_eq!(code(db), new_code);
        assert_eq!(rows(db), live);
        let codes = db
            .query(
                "SELECT id FROM humemdb_vector_doc_v_code WHERE slot <> 0 ORDER BY id",
                &[],
            )
            .unwrap()
            .to_values();
        let ids = |rows: &[Vec<Value>]| rows.iter().map(|row| id(&row[0])).collect::<Vec<_>>();
        assert_eq!(ids(&codes), ids(&live));
        let search = |sql: &str| db.query(sql, &[point(1301.25)]).unwrap().to_values();
        let exact =
            search("SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'l2') + 0 LIMIT 2");
        assert_eq!(
            exact,
            vec![vec![Value::Integer(900)], vec![Value::Integer(150)]]
        );
        let before = humemdb_vector::compared_all();
        let found =
            search("SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'l2') LIMIT 2");
        assert_eq!(found, exact);
        assert_eq!(humemdb_vector::compared_all(), before);
    };
    check(&db);
    drop(db);
    check(&open());
}

/// Follow both ends of a move, including a reader that cached the graph before the writes.
#[test]
fn moving_deleting_and_reusing_an_id_survives_reopen() {
    // Two orthogonal directions. A larger offset from the axis ranks farther away.
    let point = |axis: usize, offset: f32| {
        let mut v = [0.0; DIM];
        v[axis] = 1.0;
        v[2] = offset;
        blob(&v)
    };
    let check = |db: &Database, x: [i64; 2], y: [i64; 2]| {
        for (axis, expected) in [x, y].into_iter().enumerate() {
            let ids = |sql: &str, indexed: bool| {
                let plan = db
                    .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[point(axis, 0.0)])
                    .unwrap();
                let plan = format!("{:?}", plan.to_values());
                assert_eq!(
                    plan.contains("humemdb_vector_search"),
                    indexed,
                    "{sql}: {plan}"
                );
                db.query(sql, &[point(axis, 0.0)])
                    .unwrap()
                    .to_values()
                    .iter()
                    .map(|r| id(&r[0]))
                    .collect::<Vec<_>>()
            };
            // Adding zero keeps the exact reference out of the index rewrite.
            let exact = ids(
                "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') + 0 LIMIT 2",
                false,
            );
            assert_eq!(exact, expected, "reference on axis {axis}");
            let found = ids(
                "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 2",
                true,
            );
            assert_eq!(found, exact, "graph on axis {axis}");
        }
    };
    let dir = Dir::new("move-reuse");
    let writer = filled(&dir, "INTEGER");
    let insert = "INSERT INTO doc VALUES (?1, 0, ?2)";
    for (key, axis, offset) in [
        (9001_i64, 0, 0.0),
        (9002, 0, 0.1),
        (9003, 0, 0.2),
        (9004, 0, 0.3),
        (9010, 1, 0.1),
        (9011, 1, 0.2),
    ] {
        writer
            .execute(insert, &[key.into(), point(axis, offset)])
            .unwrap();
    }
    let open = || Database::open_with(dir.file(), walking()).unwrap();
    let reader = open();
    check(&reader, [9001, 9002], [9010, 9011]);

    writer
        .execute(
            "UPDATE doc SET embedding = ?1 WHERE id = 9001",
            &[point(1, 0.0)],
        )
        .unwrap();
    check(&reader, [9002, 9003], [9001, 9010]);
    writer
        .execute("DELETE FROM doc WHERE id = 9002", &[])
        .unwrap();
    check(&reader, [9003, 9004], [9001, 9010]);
    drop((writer, reader));

    let db = open();
    check(&db, [9003, 9004], [9001, 9010]);
    db.execute(insert, &[9002_i64.into(), point(1, 0.05)])
        .unwrap();
    check(&db, [9003, 9004], [9001, 9002]);
    drop(db);
    check(&open(), [9003, 9004], [9001, 9002]);
}

#[test]
fn a_search_finds_what_another_process_wrote() {
    const CHILD: &str = "HUMEMDB_VECTOR_STATEMENTS_CHILD";
    if let Some(file) = std::env::var_os(CHILD) {
        let db = Database::open_with(file, walking()).unwrap();
        assert_eq!(nearest(&db, &vector(3)), 3);
        db.execute(
            "INSERT INTO doc VALUES (9001, 0, ?1)",
            &[blob(&vector(9_001))],
        )
        .unwrap();
        db.execute("DELETE FROM doc WHERE id = 3", &[]).unwrap();
        return;
    }
    let dir = Dir::new("process");
    let db = filled(&dir, "INTEGER");
    assert_eq!(nearest(&db, &vector(3)), 3);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_search_finds_what_another_process_wrote"])
        .env(CHILD, dir.file())
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(nearest(&db, &vector(9_001)), 9001);
    assert_ne!(nearest(&db, &vector(3)), 3);
}

#[test]
fn a_copy_of_the_database_searches_and_a_file_that_cannot_be_written_does_too() {
    let dir = Dir::new("copy");
    let db = filled(&dir, "TEXT");
    let copy = dir.0.join("copy.db");
    db.execute(
        "VACUUM INTO ?1",
        &[Value::Text(copy.to_str().unwrap().into())],
    )
    .unwrap();
    db.execute("DELETE FROM doc WHERE id = 3", &[]).unwrap();
    assert_ne!(nearest(&db, &vector(3)), 3);
    let copied = Database::open_with(&copy, walking()).unwrap();
    assert_eq!(nearest(&copied, &vector(3)), 3);
    copied
        .execute(
            "INSERT INTO doc VALUES (9001, 0, ?1)",
            &[blob(&vector(9_001))],
        )
        .unwrap();
    assert_eq!(nearest(&copied, &vector(9_001)), 9001);
    drop(copied);
    let mut permissions = std::fs::metadata(&copy).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&copy, permissions).unwrap();
    let copied = Database::open_with(&copy, walking()).unwrap();
    assert_eq!(nearest(&copied, &vector(9_001)), 9001);
}

#[test]
fn the_index_follows_a_column_and_a_table_that_are_renamed() {
    for key in ["INTEGER", "TEXT"] {
        let dir = Dir::new(&format!("rename-{key}"));
        let db = filled(&dir, key);
        db.execute_batch(
            // SQLite takes a name in single quotes too
            "ALTER TABLE 'doc' RENAME COLUMN 'embedding' TO v; ALTER TABLE doc RENAME TO 'paper'",
        )
        .unwrap();
        db.execute(
            "INSERT INTO paper VALUES (9001, 0, ?1)",
            &[blob(&vector(9_001))],
        )
        .unwrap();
        let sql = "SELECT id FROM paper ORDER BY vector_distance(v, ?1, 'cosine') LIMIT 1";
        let by_index = db
            .cypher(
                "CALL db.index.vector.queryNodes('doc_v', 1, $q) YIELD node RETURN node.id AS id",
                &[("q", blob(&vector(9_001)))],
            )
            .unwrap();
        assert_eq!(id(&by_index.to_values()[0][0]), 9001, "{key}");
        let by_sql = db.query(sql, &[blob(&vector(3))]).unwrap();
        assert_eq!(id(&by_sql.to_values()[0][0]), 3, "{key}");
    }
}

#[test]
fn a_deleted_vector_is_not_left_in_the_file() {
    let dir = Dir::new("deleted");
    // its bytes are text that no other row has
    let marker: Vec<f32> = b"QzDeletedVector!"
        .iter()
        .chain(b"QzDeletedVector!".iter())
        .chain(b"QzDeletedVector!".iter())
        .chain(b"QzDeletedVector!".iter())
        .copied()
        .collect::<Vec<u8>>()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect();
    let held = || {
        ["v.db", "v.db-wal"]
            .iter()
            .map(|f| std::fs::read(dir.0.join(f)).unwrap_or_default())
            .any(|bytes| bytes.windows(16).any(|w| w == b"QzDeletedVector!"))
    };
    {
        let db = filled(&dir, "INTEGER");
        db.execute("INSERT INTO doc VALUES (9001, 0, ?1)", &[blob(&marker)])
            .unwrap();
        assert_eq!(nearest(&db, &marker), 9001);
    }
    assert!(held());
    {
        let db = Database::open_with(dir.file(), walking()).unwrap();
        db.execute("DELETE FROM doc WHERE id = 9001", &[]).unwrap();
        assert_ne!(nearest(&db, &marker), 9001);
    }
    assert!(!held());
}

/// The copy logs the writes of the table by triggers of its own, next to those of the index.
#[cfg(feature = "analytics")]
#[test]
fn the_copy_and_the_index_follow_the_same_writes() {
    let dir = Dir::new("duckdb");
    let db = filled(&dir, "INTEGER");
    let counts = "SELECT part, count(*) FROM doc GROUP BY part ORDER BY part";
    assert_eq!(
        db.analytical_internal(counts, &[])
            .unwrap()
            .to_values()
            .len(),
        10
    );
    db.transaction(|tx| {
        tx.execute(
            "INSERT INTO doc VALUES (9001, 77, ?1)",
            &[blob(&vector(9_001))],
        )?;
        tx.execute(
            "UPDATE doc SET part = 78, embedding = ?1 WHERE id = 5",
            &[blob(&vector(9_002))],
        )?;
        tx.execute("DELETE FROM doc WHERE id = 7", &[])?;
        Ok(())
    })
    .unwrap();
    let copied = db.analytical_internal(counts, &[]).unwrap().to_values();
    assert_eq!(copied, db.query(counts, &[]).unwrap().to_values());
    assert_eq!(copied.len(), 12);
    assert_eq!(nearest(&db, &vector(9_001)), 9001);
    assert_eq!(nearest(&db, &vector(9_002)), 5);
    assert_ne!(nearest(&db, &vector(7)), 7);
}

#[test]
fn if_not_exists_leaves_the_index_of_the_name_alone_also_for_another_table() {
    for (first, second) in [("TEXT", "INTEGER"), ("INTEGER", "TEXT")] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE doc(id {first} PRIMARY KEY, v BLOB); CREATE TABLE note(id {second} PRIMARY KEY, v BLOB);
             INSERT INTO doc VALUES (1, vector_from_json('[1, 0]'))"
        ))
        .unwrap();
        let make = |label: &str| {
            db.cypher(
                &format!(
                    "CREATE VECTOR INDEX i IF NOT EXISTS FOR (n:{label}) ON n.v OPTIONS \
                     {{indexConfig: {{`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}}}"
                ),
                &[],
            )
            .unwrap()
        };
        make("doc");
        let schema = "SELECT count(*) FROM sqlite_schema";
        let before = db.query(schema, &[]).unwrap().to_values();
        make("note");
        assert_eq!(db.query(schema, &[]).unwrap().to_values(), before);
        let found = db
            .cypher(
                "CALL db.index.vector.queryNodes('i', 1, [1.0, 0.0]) YIELD score RETURN score",
                &[],
            )
            .unwrap();
        assert_eq!(found.to_values().len(), 1);
    }
}

#[test]
fn a_statement_on_a_temp_table_of_the_name_leaves_the_index_alone() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, v BLOB);
         INSERT INTO doc VALUES (1, vector_from_json('[1, 0]'));",
    )
    .unwrap();
    db.execute("CREATE VECTOR INDEX i ON doc(v)", &[]).unwrap();
    db.transaction(|tx| {
        tx.execute("CREATE TEMP TABLE doc(id INTEGER, v BLOB)", &[])?;
        tx.execute("ALTER TABLE doc RENAME COLUMN v TO w", &[])?;
        tx.execute("DROP TABLE doc", &[])?;
        tx.execute(
            "INSERT INTO doc VALUES (2, vector_from_json('[0, 1]'))",
            &[],
        )?;
        let found = tx.query(
            "SELECT id FROM doc ORDER BY vector_distance(v, vector_from_json('[0, 1]'), 'cosine') LIMIT 1",
            &[],
        )?;
        assert_eq!(found.to_values(), [[Value::Integer(2)]]);
        let kept = tx.query("SELECT count(*) > 0 FROM humemdb_objects WHERE name = 'i'", &[])?;
        assert_eq!(kept.to_values(), [[Value::Integer(1)]]);
        Ok(())
    })
    .unwrap();
}

#[test]
fn search_oversampling_is_changed_by_opening_again() {
    let dir = Dir::new("rescore");
    drop(filled(&dir, "INTEGER"));
    let query = blob(&vector(ROWS + 1));
    let top = "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 5";
    let search = |rescore| {
        let db =
            Database::open_with(dir.file(), walking().with_search_oversampling(rescore)).unwrap();
        db.query(top, std::slice::from_ref(&query))
            .unwrap()
            .to_values()
    };
    let unset = search(None);
    for per_row in [0, 1, 40] {
        assert_eq!(search(Some(per_row)).len(), 5, "{per_row}");
    }
    // as many candidates as there are rows: the walk returns every row, and all are rescored
    let exact = "SELECT id FROM doc ORDER BY vector_distance(+embedding, ?1, 'cosine'), id LIMIT 5";
    let scanned = Database::open_with(dir.file(), walking())
        .unwrap()
        .query(exact, std::slice::from_ref(&query))
        .unwrap()
        .to_values();
    assert_eq!(search(Some(u32::MAX)), scanned);
    assert_eq!(search(None), unset);
}

/// With 1-bit codes a short list misses rows that a long one finds. Two handles of one file, which
/// share the memory copy of the index, each search with their own list.
#[test]
fn each_handle_searches_with_its_own_list_size() {
    let dir = Dir::new("list");
    let db = filled(&dir, "INTEGER");
    db.execute("DROP INDEX doc_v", &[]).unwrap();
    db.execute(
        "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', quantization_bits = 1)",
        &[],
    )
    .unwrap();
    drop(db);
    let open =
        |length| Database::open_with(dir.file(), walking().with_search_list_size(length)).unwrap();
    let (short, long, unset) = (open(Some(10)), open(Some(600)), open(None));
    let top = "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 10";
    let exact =
        "SELECT id FROM doc ORDER BY vector_distance(+embedding, ?1, 'cosine'), id LIMIT 10";
    let ids = |db: &Database, sql: &str, q: &Value| -> Vec<i64> {
        let rows = db.query(sql, std::slice::from_ref(q)).unwrap().to_values();
        rows.iter().map(|r| id(&r[0])).collect()
    };
    let queries: Vec<Value> = (0..40).map(|i| blob(&vector(ROWS + i))).collect();
    let answers =
        |db: &Database| -> Vec<Vec<i64>> { queries.iter().map(|q| ids(db, top, q)).collect() };
    let truth: Vec<Vec<i64>> = queries.iter().map(|q| ids(&unset, exact, q)).collect();
    let right = |found: &[Vec<i64>]| -> usize {
        let both = found.iter().zip(&truth);
        both.map(|(f, t)| f.iter().filter(|id| t.contains(id)).count())
            .sum()
    };
    let walks = humemdb_vector::compared_all();
    let first = [answers(&short), answers(&long), answers(&unset)];
    assert_eq!(humemdb_vector::compared_all(), walks, "every search walked");
    let [few, many, default] = [right(&first[0]), right(&first[1]), right(&first[2])];
    assert!(few < default && default <= many, "{few} {default} {many}");
    // the other handles have changed nothing of what one finds
    assert_eq!([answers(&short), answers(&long), answers(&unset)], first);
    // a list shorter than `k` is as long as `k`
    let shorter = open(Some(1));
    assert_eq!(answers(&shorter), first[0]);
}

#[test]
fn a_search_list_of_no_length_or_too_long_is_refused() {
    let dir = Dir::new("list-0");
    for length in [0, humemdb::MAX_SEARCH_LIST_SIZE + 1, u32::MAX] {
        let options = Options::default().with_search_list_size(Some(length));
        for opened in [
            Database::open_with(dir.file(), options.clone()),
            Database::open_in_memory_with(options),
        ] {
            let message = opened.err().unwrap().to_string();
            let said = format!("search_list_size is {length}");
            assert!(message.contains(&said), "{message}");
        }
    }
    let longest = Options::default().with_search_list_size(Some(humemdb::MAX_SEARCH_LIST_SIZE));
    Database::open_with(dir.file(), longest).unwrap();
}
