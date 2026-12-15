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
