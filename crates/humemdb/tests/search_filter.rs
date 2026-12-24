//! `SEARCH n IN (VECTOR INDEX ... WHERE ... LIMIT k)` (#160): the `k` nearest of the rows that a
//! filter inside the search selects. A search that filters afterwards loses most of its hits
//! when the filter is selective; this one must return `k` rows whenever `k` rows pass.
//!
//! What is checked, by counts and by plans, not by time: the hits equal a brute-force ranking of
//! the rows that pass; the two plans (rank only the rows selected, or rank the index and keep
//! the first that pass) give the same rows in the same order for every filter, on an integer key
//! and a text key; the plan that runs is the one that the count of selected rows picks, at the
//! threshold and either side of it; a filter after the subclause filters the hits.

use humemdb::{Database, Options, Value};
use humemdb_conformance::cypher::adapt;
use humemdb_cypher::mapping::{SearchIndex, SearchKind, Similarity};
use humemdb_cypher::{Dialect, Step, compile};

const DIM: usize = 4;
const ROWS: i64 = 300;

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) as f64) / ((1u64 << 31) as f64) * 2.0 - 1.0
    }
}

fn vectors() -> Vec<Vec<f64>> {
    let mut r = Lcg(160);
    (0..ROWS)
        .map(|_| {
            (0..DIM)
                .map(|_| (r.next() * 1000.0).round() / 1000.0)
                .collect()
        })
        .collect()
}

/// A vector as the blob that the column holds: packed 32-bit floats.
fn vec1_blob(v: &[f64]) -> Value {
    Value::Blob(v.iter().flat_map(|x| (*x as f32).to_ne_bytes()).collect())
}

/// `tenant`: 6 rows of 'rare', 56 of 'some', the rest 'many'; `topic` is `id % 5`.
fn tenant(id: i64) -> &'static str {
    match id % 43 {
        0 => "rare",
        1..=8 => "some",
        _ => "many",
    }
}

fn open(scan_up_to: i64, text_key: bool) -> Database {
    let db = Database::open_in_memory_with(Options::default().with_search_scan_up_to(scan_up_to))
        .unwrap();
    let key = if text_key {
        "TEXT PRIMARY KEY"
    } else {
        "INTEGER PRIMARY KEY"
    };
    db.execute(
        &format!(
            "CREATE TABLE memory(id {key}, tenant TEXT NOT NULL, topic INTEGER NOT NULL, embedding BLOB NOT NULL)"
        ),
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
         {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    for (i, v) in vectors().iter().enumerate() {
        let id = i as i64 + 1;
        let id: Value = if text_key {
            format!("m{id:03}").into()
        } else {
            id.into()
        };
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2, ?3, ?4)",
            &[
                id,
                tenant(i as i64 + 1).into(),
                ((i as i64 + 1) % 5).into(),
                vec1_blob(v),
            ],
        )
        .unwrap();
    }
    db
}

const SEARCH: &str = "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE m.tenant = $t LIMIT $k) \
                      SCORE AS s RETURN m.id AS id, s ORDER BY s DESC, id";

fn query_vector() -> Vec<f64> {
    vec![0.3, -0.2, 0.9, 0.1]
}

fn run(db: &Database, query: &str, t: &str, k: i64) -> Vec<(String, f64)> {
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    db.cypher(query, &[("q", q), ("t", t.into()), ("k", k.into())])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
        .iter()
        .map(|r| {
            let id = match &r[0] {
                Value::Integer(i) => format!("{i:03}"),
                Value::Text(s) => s.trim_start_matches('m').to_owned(),
                other => panic!("{other:?}"),
            };
            let Value::Real(s) = r[1] else {
                panic!("{r:?}")
            };
            (id, s)
        })
        .collect()
}

/// The `k` best rows of `tenant`, as Neo4j scores cosine: `(1 + cos) / 2`.
fn oracle(tenant_name: &str, k: usize) -> Vec<(String, f64)> {
    let q = query_vector();
    let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
    let mut all: Vec<(String, f64)> = vectors()
        .iter()
        .enumerate()
        .filter(|(i, _)| tenant(*i as i64 + 1) == tenant_name)
        .map(|(i, v)| {
            let dot: f64 = v.iter().zip(&q).map(|(a, b)| a * b).sum();
            (
                format!("{:03}", i + 1),
                (1.0 + dot / (norm(v) * norm(&q))) / 2.0,
            )
        })
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all.truncate(k);
    all
}

fn same(got: &[(String, f64)], want: &[(String, f64)], what: &str) {
    let ids = |v: &[(String, f64)]| v.iter().map(|(i, _)| i.clone()).collect::<Vec<_>>();
    assert_eq!(ids(got), ids(want), "{what}");
    for ((_, a), (_, b)) in got.iter().zip(want) {
        assert!((a - b).abs() < 1e-5, "{what}: score {a} against {b}");
    }
}

#[test]
fn the_hits_are_the_nearest_rows_that_pass_the_filter() {
    for text_key in [false, true] {
        let db = open(1000, text_key);
        for (tenant_name, k) in [
            ("rare", 3),
            ("rare", 20),
            ("some", 5),
            ("some", 100),
            ("many", 10),
        ] {
            let got = run(&db, SEARCH, tenant_name, k);
            let want = oracle(tenant_name, k as usize);
            same(
                &got,
                &want,
                &format!("{tenant_name}, k {k}, text key {text_key}"),
            );
            // as many hits as there are rows, up to k: the filter does not eat the hits
            assert_eq!(got.len(), want.len());
        }
    }
}

#[test]
fn a_search_that_filters_afterwards_loses_what_the_filter_inside_keeps() {
    let db = open(1000, false);
    // the procedure ranks all rows, then the filter: of the 5 nearest rows of the table, how
    // many are 'rare' (7 rows of 300)?
    let after = run(
        &db,
        "CALL db.index.vector.queryNodes('mem_vec', $k, $q) YIELD node, score \
         WHERE node.tenant = $t RETURN node.id AS id, score ORDER BY score DESC, id",
        "rare",
        5,
    );
    let inside = run(&db, SEARCH, "rare", 5);
    assert!(after.len() < 5, "{after:?}");
    assert_eq!(inside.len(), 5);
}

#[test]
fn both_plans_give_the_same_rows_in_the_same_order() {
    for text_key in [false, true] {
        let scan = open(i64::MAX, text_key);
        let index = open(0, text_key);
        for (tenant_name, k) in [("rare", 4), ("some", 9), ("many", 25), ("none", 3)] {
            let a = run(&scan, SEARCH, tenant_name, k);
            let b = run(&index, SEARCH, tenant_name, k);
            assert_eq!(a, b, "{tenant_name}, k {k}, text key {text_key}");
        }
        // a filter that is not an equality: topics 0 and 1, tenant 'many'
        let q = "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE m.topic < 2 AND m.tenant = $t LIMIT $k) \
                 SCORE AS s RETURN m.id AS id, s ORDER BY s DESC, id";
        assert_eq!(run(&scan, q, "many", 12), run(&index, q, "many", 12));
        assert_eq!(run(&scan, q, "many", 12).len(), 12);
    }
}

#[test]
fn the_count_of_selected_rows_picks_the_plan() {
    let rows = |t: &str| (1..=ROWS).filter(|i| tenant(*i) == t).count() as i64;
    let (rare, some, many) = (rows("rare"), rows("some"), rows("many"));
    assert!(rare < some && some < many, "{rare} {some} {many}");
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    for (scan_up_to, tenant_name, plan) in [
        (rare, "rare", "scan"),
        (rare - 1, "rare", "index"),
        (some, "some", "scan"),
        (some - 1, "some", "index"),
        (1000, "many", "scan"),
        (many - 1, "many", "index"),
        (many, "many", "scan"),
        (0, "rare", "index"),
    ] {
        let db = open(scan_up_to, false);
        let e = db
            .explain(
                SEARCH,
                &[
                    ("q", q.clone()),
                    ("t", tenant_name.into()),
                    ("k", 3i64.into()),
                ],
            )
            .unwrap();
        let step = e
            .steps
            .iter()
            .find(|s| s.kind == "choose")
            .expect("a choose step");
        let sql = step.sql.as_deref().unwrap();
        let first = sql.lines().next().unwrap();
        let counted = if rows(tenant_name) > scan_up_to {
            format!("more than {scan_up_to}")
        } else {
            rows(tenant_name).to_string()
        };
        assert_eq!(
            first,
            format!("-- {plan}: {counted} rows selected, a scan when {scan_up_to} or fewer"),
            "{tenant_name} with {scan_up_to}"
        );
        // the plan's own SQL: the scan scores the rows from the node column and never reads
        // the vec1 table, the index asks it for every vector
        if plan == "scan" {
            assert!(!sql.contains("\"humemdb_vec"), "{sql}");
            assert!(
                sql.contains("typeof(\"f1\".\"embedding\") = 'blob'"),
                "{sql}"
            );
            assert!(
                !sql.contains("max(1, count(*)) FROM \"humemdb_vec"),
                "{sql}"
            );
        } else {
            assert!(sql.contains("max(1, count(*)) FROM \"humemdb_vec"), "{sql}");
            // and takes only the rowid from it: the score comes from the node row (#525)
            assert!(!sql.contains("\"v\".\"vector\""), "{sql}");
            assert!(
                sql.contains("vec1_cos_distance(\"f1\".\"embedding\""),
                "{sql}"
            );
        }
    }
}

#[test]
fn the_default_scans_1500_selected_rows_and_gives_the_index_plans_answer() {
    let fill = |options: Options| {
        let db = Database::open_in_memory_with(options).unwrap();
        db.execute(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB NOT NULL)",
            &[],
        )
        .unwrap();
        db.cypher(
            "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
             {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
            &[],
        )
        .unwrap();
        db.transaction(|tx| {
            for (i, v) in vectors().iter().cycle().take(1700).enumerate() {
                tx.execute(
                    "INSERT INTO memory VALUES (?1, ?2)",
                    &[(i as i64 + 1).into(), vec1_blob(v)],
                )?;
            }
            Ok(())
        })
        .unwrap();
        db
    };
    let statement = "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE m.id <= $b LIMIT 25) \
                     SCORE AS s RETURN m.id AS id, s ORDER BY s DESC, id";
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    let params = [("q", q), ("b", 1500i64.into())];
    let scan = fill(Options::default());
    let index = fill(Options::default().with_search_scan_up_to(0));

    let e = scan.explain(statement, &params).unwrap();
    let chosen = e.steps.iter().find(|s| s.kind == "choose").unwrap();
    assert_eq!(
        chosen.sql.as_deref().unwrap().lines().next().unwrap(),
        "-- scan: 1500 rows selected, a scan when 100000 or fewer"
    );
    let got = scan.cypher(statement, &params).unwrap().to_values();
    assert_eq!(got.len(), 25);
    assert_eq!(got, index.cypher(statement, &params).unwrap().to_values());
}

#[test]
fn a_where_after_the_subclause_filters_the_hits() {
    let db = open(1000, false);
    let all = run(&db, SEARCH, "many", 10);
    let q = "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE m.tenant = $t LIMIT $k) \
             SCORE AS s WHERE m.topic = 0 RETURN m.id AS id, s ORDER BY s DESC, id";
    let after = run(&db, q, "many", 10);
    // the 10 nearest of 'many', then those of topic 0 (a topic is `id % 5`)
    let want: Vec<_> = all
        .iter()
        .filter(|(id, _)| id.parse::<i64>().unwrap() % 5 == 0)
        .cloned()
        .collect();
    assert_eq!(after, want);
    assert!(after.len() < all.len());
}

fn refused(db: &Database, query: &str) -> (String, String) {
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    match db.cypher(query, &[("e", q), ("t", "many".into())]) {
        Err(humemdb::Error::Refused { feature, fix }) => (feature, fix),
        other => panic!("{query}: expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_shape_that_is_not_built_is_refused_with_its_fix() {
    let db = open(1000, false);
    for (query, fix) in [
        (
            "OPTIONAL MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $e LIMIT 3) RETURN m.id",
            "one node pattern with one label",
        ),
        (
            "MATCH (m:memory)-[:x]->(o:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $e LIMIT 3) RETURN m.id",
            "one node pattern with one label",
        ),
        (
            "MATCH (m:memory {tenant: 'many'}) SEARCH m IN (VECTOR INDEX mem_vec FOR $e LIMIT 3) RETURN m.id",
            "no properties",
        ),
        (
            "MATCH (m:memory) SEARCH m IN (FULLTEXT INDEX mem_vec FOR $e LIMIT 3) RETURN m.id",
            "db.index.fulltext.queryNodes",
        ),
        (
            "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $e SKIP 1 LIMIT 3) RETURN m.id",
            "SKIP inside SEARCH",
        ),
        (
            "MATCH (m:memory) SEARCH m IN (VECTOR INDEX $name FOR $e LIMIT 3) RETURN m.id",
            "string literal",
        ),
        (
            "MATCH (m:memory), (o:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $e WHERE m.tenant = o.tenant LIMIT 3) RETURN m.id",
            "one node pattern with one label",
        ),
        (
            "MATCH (m:memory) WITH m SEARCH m IN (VECTOR INDEX mem_vec FOR $e LIMIT 3) RETURN m.id",
            "",
        ),
    ] {
        // the last statement is not a SEARCH after a MATCH at all: it must not parse as one
        if fix.is_empty() {
            assert!(db.cypher(query, &[("e", Value::Null)]).is_err(), "{query}");
            continue;
        }
        let (feature, got) = refused(&db, query);
        assert!(
            feature == "read.search_clause" || feature == "read.call.search",
            "{query}: {feature}"
        );
        assert!(got.contains(fix), "{query}: {got}");
    }
    // the filter reads the searched node and nothing else
    let (_, fix) = refused(
        &db,
        "MATCH (o:memory) WITH o LIMIT 1 MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $e WHERE m.tenant = o.tenant LIMIT 3) RETURN m.id",
    );
    assert!(fix.contains("reads the searched node"), "{fix}");
    // a label that the index does not cover
    db.execute_batch("CREATE TABLE other(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let (_, fix) = refused(
        &db,
        "MATCH (o:other) SEARCH o IN (VECTOR INDEX mem_vec FOR $e LIMIT 3) RETURN o.id",
    );
    assert!(
        fix.contains("label of the table that the index covers"),
        "{fix}"
    );
}

#[test]
fn an_index_that_does_not_exist_is_the_error_neo4j_raises() {
    let db = open(1000, false);
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    let err = db
        .cypher(
            "MATCH (m:memory) SEARCH m IN (VECTOR INDEX nope FOR $e LIMIT 3) RETURN m.id",
            &[("e", q)],
        )
        .unwrap_err();
    assert!(err.to_string().contains("No such index 'nope'"), "{err}");
}

#[test]
fn the_filter_may_be_more_than_neo4j_allows() {
    // Neo4j accepts equality, ranges, and IN, joined by AND; here any condition on the node's
    // properties passes, since the rows are selected by SQL
    let db = open(1000, false);
    let all = |filter: &str| {
        run(
            &db,
            &format!(
                "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE {filter} LIMIT $k) \
                 SCORE AS s RETURN m.id AS id, s ORDER BY s DESC, id"
            ),
            "many",
            6,
        )
    };
    // <> and OR, against the same condition written the way Neo4j takes it
    let ne = all("m.tenant <> 'many' AND m.topic = 1");
    let eq = all("m.tenant IN ['rare', 'some'] AND m.topic = 1");
    assert_eq!(ne, eq);
    assert!(!ne.is_empty());
    let or = all("m.tenant = 'rare' OR m.tenant = 'some'");
    let inn = all("m.tenant IN ['rare', 'some']");
    assert_eq!(or, inn);
    assert_eq!(inn.len(), 6);
}

/// A node whose vector is NULL is in neither plan's hits: the scan scores the rows from the node
/// column, and the `IS NOT NULL` keeps what the join to the `vec1` table left out (#525).
#[test]
fn a_row_with_no_vector_is_not_a_hit_in_either_plan() {
    for scan_up_to in [i64::MAX, 0] {
        let db =
            Database::open_in_memory_with(Options::default().with_search_scan_up_to(scan_up_to))
                .unwrap();
        db.execute(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, topic INTEGER NOT NULL, embedding BLOB)",
            &[],
        )
        .unwrap();
        db.cypher(
            "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
             {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
            &[],
        )
        .unwrap();
        // every row of `many` whose id is a multiple of 3 has no vector
        let has_vector = |id: i64| tenant(id) != "many" || id % 3 != 0;
        for (i, v) in vectors().iter().enumerate() {
            let id = i as i64 + 1;
            let embedding = if has_vector(id) {
                vec1_blob(v)
            } else {
                Value::Null
            };
            db.execute(
                "INSERT INTO memory VALUES (?1, ?2, ?3, ?4)",
                &[id.into(), tenant(id).into(), (id % 5).into(), embedding],
            )
            .unwrap();
        }
        let q = query_vector();
        let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
        let mut want: Vec<(String, f64)> = vectors()
            .iter()
            .enumerate()
            .filter(|(i, _)| tenant(*i as i64 + 1) == "many" && has_vector(*i as i64 + 1))
            .map(|(i, v)| {
                let dot: f64 = v.iter().zip(&q).map(|(a, b)| a * b).sum();
                (
                    format!("{:03}", i + 1),
                    (1.0 + dot / (norm(v) * norm(&q))) / 2.0,
                )
            })
            .collect();
        want.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        want.truncate(200);
        let got = run(&db, SEARCH, "many", 200);
        same(&got, &want, &format!("scan_up_to {scan_up_to}"));
        assert!(
            got.iter()
                .all(|(id, _)| id.parse::<i64>().unwrap() % 3 != 0)
        );
    }
}

/// A value that is not a vector (here the integer 7) before the index exists is left out by
/// backfill, so neither plan may score it: the scan has the same condition, and nothing raises
/// (#525).
#[test]
fn a_value_that_backfill_left_out_is_not_a_hit_and_does_not_raise() {
    for scan_up_to in [i64::MAX, 0] {
        let db =
            Database::open_in_memory_with(Options::default().with_search_scan_up_to(scan_up_to))
                .unwrap();
        db.execute(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, topic INTEGER NOT NULL, embedding BLOB)",
            &[],
        )
        .unwrap();
        db.execute("INSERT INTO memory VALUES (1000, 'many', 0, 7)", &[])
            .unwrap();
        db.cypher(
            "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
             {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
            &[],
        )
        .unwrap();
        for (i, v) in vectors().iter().enumerate() {
            let id = i as i64 + 1;
            db.execute(
                "INSERT INTO memory VALUES (?1, ?2, ?3, ?4)",
                &[id.into(), tenant(id).into(), (id % 5).into(), vec1_blob(v)],
            )
            .unwrap();
        }
        let got = run(&db, SEARCH, "many", 10);
        same(
            &got,
            &oracle("many", 10),
            &format!("scan_up_to {scan_up_to}"),
        );
        let all = run(&db, SEARCH, "many", 1000);
        assert!(all.iter().all(|(id, _)| id != "1000"), "{all:?}");
    }
}

/// An index made before vectors were blobs holds JSON text in the node column, which the score
/// cannot read: a filtered search on it is refused with the fix, in both plans, as a write is.
#[test]
fn a_filtered_search_on_a_legacy_index_is_refused_with_the_fix() {
    for scan_up_to in [i64::MAX, 0] {
        let db = open(scan_up_to, false);
        db.execute_batch(
            "DROP TRIGGER humemdb_vec_mem_vec_insert;
             DROP TRIGGER humemdb_vec_mem_vec_delete;
             DROP TRIGGER humemdb_vec_mem_vec_update;
             CREATE TRIGGER humemdb_vec_mem_vec_insert AFTER INSERT ON memory BEGIN
               INSERT INTO humemdb_vec_mem_vec(rowid, vector)
               SELECT new.id, vec1_from_json(new.embedding) WHERE CASE WHEN json_valid(new.embedding) THEN json_type(new.embedding) = 'array' ELSE 0 END; END;
             CREATE TRIGGER humemdb_vec_mem_vec_delete AFTER DELETE ON memory BEGIN
               DELETE FROM humemdb_vec_mem_vec WHERE rowid = old.id; END;
             CREATE TRIGGER humemdb_vec_mem_vec_update AFTER UPDATE OF id, embedding ON memory BEGIN
               DELETE FROM humemdb_vec_mem_vec WHERE rowid = old.id;
               INSERT INTO humemdb_vec_mem_vec(rowid, vector)
               SELECT new.id, vec1_from_json(new.embedding) WHERE CASE WHEN json_valid(new.embedding) THEN json_type(new.embedding) = 'array' ELSE 0 END; END;
             UPDATE humemdb_objects SET sql = (SELECT sql FROM sqlite_schema WHERE name = object)
               WHERE type = 'trigger';",
        )
        .unwrap();
        let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
        let error = db
            .cypher(
                SEARCH,
                &[("q", q), ("t", "many".into()), ("k", 3i64.into())],
            )
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("DROP INDEX `mem_vec`") && error.contains("vec1_from_json"),
            "scan_up_to {scan_up_to}: {error}"
        );
    }
}

/// A table whose filtered column `v` is declared `INTEGER` and holds integers, reals, text, and
/// null, with an index on it, and a vector index.
fn mixed(scan_up_to: i64) -> Database {
    let db = Database::open_in_memory_with(Options::default().with_search_scan_up_to(scan_up_to))
        .unwrap();
    db.execute(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, v INTEGER, tag INTEGER, embedding BLOB)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX memory_v ON memory(v)", &[])
        .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
         {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    for (i, vector) in vectors().iter().take(MIXED as usize).enumerate() {
        let id = i as i64 + 1;
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2, ?3, ?4)",
            &[
                id.into(),
                match mixed_v(id) {
                    Mixed::Null => Value::Null,
                    Mixed::Text => "seven".into(),
                    Mixed::Number(x) if x.fract() == 0.0 => (x as i64).into(),
                    Mixed::Number(x) => Value::Real(x),
                },
                mixed_tag(id).map_or(Value::Null, Value::from),
                vec1_blob(vector),
            ],
        )
        .unwrap();
    }
    db
}

const MIXED: i64 = 60;

#[derive(Clone, Copy)]
enum Mixed {
    Null,
    Text,
    Number(f64),
}

fn mixed_v(id: i64) -> Mixed {
    match id % 6 {
        0 => Mixed::Null,
        1 => Mixed::Text,
        2 => Mixed::Number((id % 11) as f64 + 0.5),
        _ => Mixed::Number((id % 11) as f64),
    }
}

fn mixed_tag(id: i64) -> Option<i64> {
    (id % 7 != 0).then_some(id % 2)
}

fn search_where(filter: &str) -> String {
    format!(
        "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE {filter} LIMIT 100) \
         SCORE AS s RETURN m.id AS id ORDER BY id"
    )
}

/// The answers of a range filter beside `NOT`, `OR`, and `XOR`, against Cypher's three-valued
/// logic written out here: a comparison of a number with text or null is null (#882).
#[test]
fn a_range_filter_keeps_three_valued_logic_in_both_plans() {
    type Truth = Option<bool>;
    let and = |a: Truth, b: Truth| match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    };
    let or = |a: Truth, b: Truth| match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    };
    let not = |a: Truth| a.map(|x| !x);
    let xor = |a: Truth, b: Truth| a.zip(b).map(|(x, y)| x != y);
    let cmp = |id: i64, holds: fn(f64) -> bool| match mixed_v(id) {
        Mixed::Number(x) => Some(holds(x)),
        _ => None,
    };
    let lt = |id| cmp(id, |x| x < 5.0);
    let le = |id| cmp(id, |x| x <= 5.0);
    let gt = |id| cmp(id, |x| x > 5.0);
    let ge = |id| cmp(id, |x| x >= 5.0);
    let one = |id| mixed_tag(id).map(|t| t == 1);
    type Case<'a> = (&'a str, Box<dyn Fn(i64) -> Truth + 'a>);
    let cases: Vec<Case> = vec![
        ("m.v < $b", Box::new(lt)),
        ("m.v <= $b", Box::new(le)),
        ("m.v > $b", Box::new(gt)),
        ("m.v >= $b", Box::new(ge)),
        ("NOT m.v < $b", Box::new(move |i| not(lt(i)))),
        (
            "m.v < $b OR m.tag = 1",
            Box::new(move |i| or(lt(i), one(i))),
        ),
        (
            "NOT (m.v > $b OR m.tag = 1)",
            Box::new(move |i| not(or(gt(i), one(i)))),
        ),
        (
            "NOT (m.v >= $b AND m.tag = 1)",
            Box::new(move |i| not(and(ge(i), one(i)))),
        ),
        (
            "m.v < $b XOR m.tag = 1",
            Box::new(move |i| xor(lt(i), one(i))),
        ),
        (
            "(m.v <= $b OR m.tag = 1) AND NOT m.v > $b",
            Box::new(move |i| and(or(le(i), one(i)), not(gt(i)))),
        ),
        (
            "(m.v < $b) IS NULL",
            Box::new(move |i| Some(lt(i).is_none())),
        ),
    ];
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    for scan_up_to in [i64::MAX, 0] {
        let db = mixed(scan_up_to);
        for (filter, truth) in &cases {
            let got: Vec<i64> = db
                .cypher(
                    &search_where(filter),
                    &[("q", q.clone()), ("b", 5i64.into())],
                )
                .unwrap_or_else(|e| panic!("{filter}: {e}"))
                .to_values()
                .iter()
                .map(|r| match &r[0] {
                    Value::Integer(i) => *i,
                    other => panic!("{other:?}"),
                })
                .collect();
            let want: Vec<i64> = (1..=MIXED).filter(|i| truth(*i) == Some(true)).collect();
            assert!(!want.is_empty(), "{filter}");
            assert_eq!(got, want, "{filter}, scan up to {scan_up_to}");
        }
    }
}

/// SQLite's plan of `sql`, a line per step.
fn query_plan(db: &Database, sql: &str, params: &[Value]) -> Vec<String> {
    db.query(&format!("EXPLAIN QUERY PLAN {sql}"), params)
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| match &r[3] {
            Value::Text(t) => t.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// The mapping of [`mixed`]'s table and vector index, to compile a statement outside it.
fn range_mapping() -> humemdb_cypher::mapping::Mapping {
    let mut mapping = adapt(&serde_json::json!({"nodes": [{
        "labels": ["memory"], "table": "memory", "key": ["id"],
        "properties": [
            {"name": "id", "column": "id", "type": "integer"},
            {"name": "v", "column": "v", "type": "integer"},
            {"name": "embedding", "column": "embedding", "type": "string"},
        ],
    }]}))
    .mapping;
    mapping.search.push(SearchIndex {
        name: "mem_vec".into(),
        kind: SearchKind::Vector(Similarity::Cosine),
        table: "memory".into(),
        search_table: "humemdb_vec_mem_vec".into(),
        key_table: None,
        columns: vec!["vector".into()],
        node_column: Some("embedding".into()),
        tokenizer: None,
    });
    mapping
}

/// The three statements of a filtered search with a range inside it: the count that picks the
/// plan and the exact scan search the column's index; the index plan reads `vec1` first and each
/// hit by its key, so no filter can turn the join around (#882).
#[test]
fn a_range_filter_searches_the_index_of_its_column() {
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    let blob = vec1_blob(&query_vector());
    let mapping = range_mapping();
    for (op, sql_op) in [("<", "<"), ("<=", "<"), (">", ">"), (">=", ">")] {
        let statement = search_where(&format!("m.v {op} $b"));
        let program = compile(
            &statement,
            &mapping,
            Dialect::Sqlite,
            &humemdb_cypher::Options::default(),
        )
        .unwrap();
        let probe = program
            .steps
            .iter()
            .find_map(|s| match s {
                Step::Choose(c) => Some(c.probe.clone()),
                _ => None,
            })
            .expect("a choose step");
        let searched = format!("INDEX memory_v (v{sql_op}");
        let plan = query_plan(&mixed(1000), &probe, &[5i64.into()]);
        assert!(plan.iter().any(|l| l.contains(&searched)), "{op}: {plan:?}");
        for (scan_up_to, scan) in [(i64::MAX, true), (0, false)] {
            let db = mixed(scan_up_to);
            let e = db
                .explain(&statement, &[("q", q.clone()), ("b", 5i64.into())])
                .unwrap();
            let chosen = e.steps.iter().find(|s| s.kind == "choose").unwrap();
            let plan = query_plan(
                &db,
                chosen.sql.as_deref().unwrap(),
                &[blob.clone(), 5i64.into()],
            );
            let at = |part: &str| plan.iter().position(|l| l.contains(part));
            if scan {
                assert!(at(&searched).is_some(), "{op}: {plan:?}");
            } else {
                let vec1 = at("SCAN v VIRTUAL TABLE").expect("vec1 is read");
                let row = at("SEARCH f1 USING INTEGER PRIMARY KEY").expect("a row by its key");
                assert!(vec1 < row, "{op}: {plan:?}");
            }
        }
    }
}

/// A filter on the node key, which SQLite would read the node table first for: the index plan
/// still reads `vec1` once.
#[test]
fn the_index_plan_reads_the_vec1_table_first_under_a_key_filter() {
    let db = mixed(0);
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    let e = db
        .explain(&search_where("m.id = $b"), &[("q", q), ("b", 5i64.into())])
        .unwrap();
    let chosen = e.steps.iter().find(|s| s.kind == "choose").unwrap();
    let plan = query_plan(
        &db,
        chosen.sql.as_deref().unwrap(),
        &[vec1_blob(&query_vector()), 5i64.into()],
    );
    let at = |part: &str| {
        plan.iter()
            .position(|l| l.contains(part))
            .expect("in the plan")
    };
    assert!(
        at("SCAN v VIRTUAL TABLE") < at("SEARCH f1 USING INTEGER PRIMARY KEY"),
        "{plan:?}"
    );
}

/// The instructions SQLite runs for `sql`, on a table of `rows` rows with `v` = `id` and an
/// index on `v`. The statement's `?1` is a query vector and the rest are `bounds`.
fn work(sql: &str, bounds: &[rusqlite::types::Value]) -> i32 {
    use rusqlite::functions::FunctionFlags;
    let db = rusqlite::Connection::open_in_memory().unwrap();
    // the functions of a scan's score and the checked addition, which read nothing here
    for (name, args) in [
        ("vec1_cos_distance", 2),
        ("humemdb_vector_blob", 2),
        ("humemdb_add", 2),
    ] {
        db.create_scalar_function(name, args, FunctionFlags::SQLITE_DETERMINISTIC, |_| Ok(0.0))
            .unwrap();
    }
    db.execute_batch(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, v INTEGER, tag INTEGER, embedding BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)
         INSERT INTO memory SELECT i, i, 0, zeroblob(16) FROM n;
         CREATE INDEX memory_v ON memory(v);",
    )
    .unwrap();
    let mut statement = db.prepare(sql).unwrap();
    let count = statement.parameter_count();
    let mut params: Vec<rusqlite::types::Value> = bounds.to_vec();
    if count > params.len() {
        params.insert(0, rusqlite::types::Value::Blob(vec![0; 16]));
    }
    let mut found = statement.query(rusqlite::params_from_iter(params)).unwrap();
    while found.next().unwrap().is_some() {}
    drop(found);
    statement.get_status(rusqlite::StatementStatus::VmStep)
}

/// A range with two bounds reads the rows between them, in whichever order they are written, and
/// so does a bound that is a negative float: counted in SQLite's instructions, since its plan
/// reads the same when the number test is the upper bound of the search (#882).
#[test]
fn a_two_sided_range_reads_only_the_rows_between_its_bounds() {
    let mapping = range_mapping();
    let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
    let db = mixed(i64::MAX);
    let int = |i: i64| (Value::Integer(i), rusqlite::types::Value::Integer(i));
    for (filter, bounds) in [
        ("m.v >= $lo AND m.v < $hi", vec![int(10), int(20)]),
        ("m.v < $hi AND m.v >= $lo", vec![int(10), int(20)]),
        ("m.v > $lo AND m.v <= $hi", vec![int(10), int(20)]),
        // a term that can raise, between the two bounds
        (
            "m.v >= $lo AND m.v + 1 < 1000 AND m.v < $hi",
            vec![int(10), int(20)],
        ),
        ("m.v > -0.5 AND m.v < $hi", vec![int(20)]),
        ("m.v < -0.5", vec![]),
    ] {
        let named: Vec<(&str, Value)> = match bounds.len() {
            2 => vec![("lo", bounds[0].0.clone()), ("hi", bounds[1].0.clone())],
            1 => vec![("hi", bounds[0].0.clone())],
            _ => vec![],
        };
        // the statement's parameters in the order its SQL numbers them
        let in_order = |binds: &[humemdb_cypher::plan::Bind]| -> Vec<rusqlite::types::Value> {
            binds
                .iter()
                .filter_map(|b| named.iter().position(|(n, _)| *n == b.parameter))
                .map(|i| bounds[i].1.clone())
                .collect()
        };
        let search = search_where(filter);
        let program = compile(
            &search,
            &mapping,
            Dialect::Sqlite,
            &humemdb_cypher::Options::default(),
        )
        .unwrap();
        let choice = program
            .steps
            .iter()
            .find_map(|s| match s {
                Step::Choose(c) => Some(c),
                _ => None,
            })
            .expect("a choose step");
        let match_program = compile(
            &format!("MATCH (m:memory) WHERE {filter} RETURN m.id"),
            &mapping,
            Dialect::Sqlite,
            &humemdb_cypher::Options::default(),
        )
        .unwrap();
        let (match_sql, match_binds) = match_program
            .steps
            .iter()
            .find_map(|s| match s {
                Step::Query { sql, binds } => Some((sql, binds)),
                _ => None,
            })
            .expect("a query step");
        let mut params = named.clone();
        params.push(("q", q.clone()));
        let explained = db.explain(&search, &params).unwrap();
        let scan = explained
            .steps
            .iter()
            .find(|s| s.kind == "choose")
            .and_then(|s| s.sql.clone())
            .unwrap();
        for (what, sql, binds) in [
            ("count", &choice.probe, &choice.probe_binds),
            ("scan", &scan, &choice.scan_binds),
            ("match", match_sql, match_binds),
        ] {
            let steps = work(sql, &in_order(binds));
            // ten rows or twenty of 20,000: a read of the whole table is over 100,000
            assert!(
                steps < 2_000,
                "{filter}, {what}: {steps} instructions\n{sql}"
            );
        }
    }
}

/// A comparison of a long sum carries one number test per column, one inside the other, and no
/// test can move past the checked addition. Each level is decided once: a second walk of each
/// doubled the work per column, and 30 columns did not finish compiling (#882). The compile runs
/// in its own thread, so that a return of that fault fails here instead of hanging.
#[test]
fn a_long_sum_in_a_range_filter_compiles_in_time() {
    const REFS: usize = 60;
    const LIMIT: std::time::Duration = std::time::Duration::from_secs(5);
    let columns: Vec<String> = (0..REFS).map(|i| format!("c{i}")).collect();
    let sum = columns
        .iter()
        .map(|c| format!("m.{c}"))
        .collect::<Vec<_>>()
        .join(" + ");
    for (what, statement) in [
        (
            "MATCH",
            format!("MATCH (m:memory) WHERE {sum} > 0 RETURN m.id"),
        ),
        ("SEARCH", search_where(&format!("{sum} > 0"))),
    ] {
        let table = format!(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, {} INTEGER, embedding BLOB)",
            columns.join(" INTEGER, ")
        );
        let q = Value::List(query_vector().into_iter().map(Value::Real).collect());
        let (send, done) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let db = Database::open_in_memory().unwrap();
            db.execute(&table, &[]).unwrap();
            db.cypher(
                "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
                 {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
                &[],
            )
            .unwrap();
            let start = std::time::Instant::now();
            db.explain(&statement, &[("q", q)]).unwrap();
            let _ = send.send(start.elapsed());
        });
        let took = done
            .recv_timeout(LIMIT)
            .unwrap_or_else(|e| panic!("{what}, {REFS} columns: not compiled in {LIMIT:?}: {e}"));
        println!("{what}, {REFS} columns: compiled in {took:?}");
    }
}
