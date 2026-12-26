//! pgvector's distance operators (#566): `<=>` (cosine distance), `<->` (Euclidean distance) and
//! `<#>` (negative inner product) are read as `vector_distance` with pgvector's definitions, in
//! `ORDER BY`, in a select list and in a `WHERE`; a use that cannot be read is refused with the fix.

use humemdb::{Database, Value};

const DIMS: usize = 8;

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_ne_bytes()).collect())
}

/// A deterministic vector for row `i` (a small LCG, so no two rows tie).
fn vector(i: u64) -> Vec<f32> {
    let mut x = i
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (0..DIMS)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((x >> 33) as f32 / (1u64 << 31) as f32) - 0.5
        })
        .collect()
}

fn table(index: Option<&str>) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE memory(id INTEGER PRIMARY KEY, owner TEXT, embedding BLOB)")
        .unwrap();
    for i in 1..=200u64 {
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2, ?3)",
            &[
                Value::from(i as i64),
                Value::from(["ada", "bob", "cy"][(i % 3) as usize]),
                blob(&vector(i)),
            ],
        )
        .unwrap();
    }
    if let Some(metric) = index {
        db.execute(
            &format!(
                "CREATE VECTOR INDEX memory_embedding ON memory(embedding) WITH (metric = '{metric}')"
            ),
            &[],
        )
        .unwrap();
    }
    db
}

fn rows(db: &Database, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    db.query(sql, params).unwrap().to_values()
}

fn refusal(db: &Database, sql: &str) -> String {
    db.query(sql, &[Value::from("[1, 0]")])
        .unwrap_err()
        .to_string()
}

fn real(v: &Value) -> f64 {
    match v {
        Value::Real(r) => *r,
        other => panic!("not a real: {other:?}"),
    }
}

fn one(db: &Database, sql: &str) -> f64 {
    real(&rows(db, sql, &[])[0][0])
}

#[test]
fn each_operator_is_pgvectors_number() {
    let db = Database::open_in_memory().unwrap();
    // pgvector: [3,4] <=> [1,0] = 1 - 3/5; [3,4] <-> [1,0] = sqrt(4 + 16); [3,4] <#> [1,0] = -3
    let (cos, l2, ip) = (
        one(&db, "SELECT '[3, 4]' <=> '[1, 0]'"),
        one(&db, "SELECT '[3, 4]' <-> '[1, 0]'"),
        one(&db, "SELECT '[3, 4]' <#> '[1, 0]'"),
    );
    assert!((cos - 0.4).abs() < 1e-9, "{cos}");
    assert!((l2 - 20f64.sqrt()).abs() < 1e-9, "{l2}");
    assert_eq!(ip, -3.0);
    // orthogonal vectors: cosine distance 1, inner product 0 (negative zero is zero)
    assert!((one(&db, "SELECT '[1, 0]' <=> '[0, 1]'") - 1.0).abs() < 1e-12);
    assert_eq!(one(&db, "SELECT '[1, 0]' <#> '[0, 1]'"), 0.0);
    // the same direction: cosine distance 0; a longer vector has the more negative inner product
    assert!(one(&db, "SELECT '[2, 0]' <=> '[5, 0]'").abs() < 1e-12);
    assert_eq!(one(&db, "SELECT '[1, 2, 3]' <#> '[4, 5, 6]'"), -32.0);
    assert!(one(&db, "SELECT '[1, 1]' <#> '[3, 3]'") < one(&db, "SELECT '[1, 1]' <#> '[2, 2]'"));
    // a zero vector has cosine distance 1 here (pgvector: NaN), and the L2 distance is its length
    assert_eq!(one(&db, "SELECT '[0, 0]' <=> '[1, 0]'"), 1.0);
    assert_eq!(one(&db, "SELECT '[0, 0]' <-> '[3, 4]'"), 5.0);
    // NULL gives NULL, as in pgvector
    assert_eq!(
        rows(&db, "SELECT NULL <=> '[1, 0]'", &[])[0][0],
        Value::Null
    );
}

#[test]
fn the_values_equal_vector_distance_on_stored_vectors() {
    let db = table(None);
    let q = blob(&vector(999));
    let r = rows(
        &db,
        "SELECT embedding <=> ?1, vector_distance(embedding, ?1, 'cosine'), \
                embedding <-> ?1, vector_distance(embedding, ?1, 'l2'), \
                embedding <#> ?1, vector_distance(embedding, ?1, 'ip'), \
                m.embedding <#> ?1 \
         FROM memory m ORDER BY id",
        std::slice::from_ref(&q),
    );
    assert_eq!(r.len(), 200);
    for row in &r {
        assert_eq!(row[0], row[1]);
        assert_eq!(row[2], row[3]);
        assert_eq!(row[4], row[5]);
        assert_eq!(row[4], row[6]);
    }
    // and the inner product by hand for row 1
    let want: f64 = vector(1)
        .iter()
        .zip(vector(999))
        .map(|(a, b)| f64::from(*a) * f64::from(b))
        .sum();
    assert!((real(&r[0][4]) + want).abs() < 1e-9);
}

#[test]
fn order_by_limit_ranks_as_vector_distance_does_with_and_without_an_index() {
    for (index, op, metric) in [
        (None, "<=>", "cosine"),
        (Some("cosine"), "<=>", "cosine"),
        (None, "<->", "l2"),
        (Some("l2"), "<->", "l2"),
        // no index ranks by the inner product: an exact scan
        (None, "<#>", "ip"),
        (Some("cosine"), "<#>", "ip"),
    ] {
        let db = table(index);
        for seed in [1000u64, 1001] {
            for k in [1, 10] {
                let q = [blob(&vector(seed))];
                let want = rows(
                    &db,
                    &format!(
                        "SELECT id, vector_distance(embedding, ?1, '{metric}') FROM memory \
                         ORDER BY vector_distance(embedding, ?1, '{metric}') LIMIT {k}"
                    ),
                    &q,
                );
                let got = rows(
                    &db,
                    &format!(
                        "SELECT id, embedding {op} ?1 FROM memory ORDER BY embedding {op} ?1 \
                         LIMIT {k}"
                    ),
                    &q,
                );
                assert_eq!(want.len(), k);
                assert_eq!(got, want, "{index:?} {op} seed {seed} k {k}");
            }
        }
    }
}

#[test]
fn the_inner_product_ranks_the_largest_product_first() {
    let db = table(None);
    let q = vector(1000);
    let mut by_hand: Vec<(f64, i64)> = (1..=200u64)
        .map(|i| {
            let dot: f64 = vector(i)
                .iter()
                .zip(&q)
                .map(|(a, b)| f64::from(*a) * f64::from(*b))
                .sum();
            (dot, i as i64)
        })
        .collect();
    by_hand.sort_by(|a, b| b.0.total_cmp(&a.0));
    let got = rows(
        &db,
        "SELECT id FROM memory ORDER BY embedding <#> ?1 LIMIT 5",
        &[blob(&q)],
    );
    let want: Vec<Vec<Value>> = by_hand[..5]
        .iter()
        .map(|(_, id)| vec![Value::from(*id)])
        .collect();
    assert_eq!(got, want);
}

#[test]
fn the_filter_and_the_select_list_take_the_operators() {
    let db = table(Some("cosine"));
    let q = [blob(&vector(1000))];
    let want = rows(
        &db,
        "SELECT id FROM memory WHERE owner = 'ada' AND vector_distance(embedding, ?1, 'cosine') < 0.9 \
         ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 5",
        &q,
    );
    let got = rows(
        &db,
        "select id from memory where owner = 'ada' and embedding <=> ?1 < 0.9 \
         order by embedding <=> ?1 limit 5",
        &q,
    );
    assert!(!want.is_empty());
    assert_eq!(got, want);
    // similarity = 1 - distance, an alias, an expression around the operator
    let r = rows(
        &db,
        "SELECT id, 1 - (embedding <=> ?1) AS similarity, -(embedding <#> ?1) AS dot \
         FROM memory ORDER BY similarity DESC LIMIT 3",
        &q,
    );
    let exact = rows(
        &db,
        "SELECT id, 1 - vector_distance(embedding, ?1, 'cosine') FROM memory \
         ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3",
        &q,
    );
    assert_eq!(ids(&r), ids(&exact));
}

fn ids(r: &[Vec<Value>]) -> Vec<Value> {
    r.iter().map(|x| x[0].clone()).collect()
}

#[test]
fn spacing_casts_and_parameters_are_read() {
    let db = table(Some("cosine"));
    let q = || [Value::from("[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]")];
    let want = rows(
        &db,
        "SELECT id FROM memory ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 4",
        &q(),
    );
    for sql in [
        "SELECT id FROM memory ORDER BY embedding<=>?1 LIMIT 4",
        "SELECT id FROM memory ORDER BY   embedding   <=>   ?1   LIMIT 4",
        "SELECT id FROM memory\nORDER BY\n  embedding <=> ?1\nLIMIT 4",
        "SELECT id FROM memory ORDER BY embedding <=> ?1::vector LIMIT 4",
        "SELECT id FROM memory ORDER BY embedding <=> ?1::vector(8) LIMIT 4",
        "SELECT id FROM memory ORDER BY embedding <=> (?1)::vector LIMIT 4",
        "SELECT id FROM memory ORDER BY embedding::vector <=> ?1::VECTOR LIMIT 4",
        "SELECT id FROM memory ORDER BY embedding <=> :q::vector LIMIT 4",
        "SELECT id FROM memory ORDER BY embedding <=> vector_from_json(?1) LIMIT 4",
        "SELECT id FROM memory ORDER BY memory.embedding <=> ?1 ASC LIMIT 4",
        "SELECT id FROM memory AS m ORDER BY m.embedding <=> ?1 LIMIT 4",
        "SELECT id FROM memory ORDER BY \"embedding\" <=> ?1 /* the query */ LIMIT 4 -- note",
        "SELECT id FROM memory ORDER BY embedding <=> '[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]'::vector LIMIT 4",
        "SELECT id FROM memory ORDER BY (embedding) <=> (SELECT ?1) LIMIT 4",
        "SELECT id FROM memory ORDER BY embedding <=> ?1 LIMIT 4;",
    ] {
        let params: Vec<Value> = if sql.contains("'[0.1") {
            vec![]
        } else {
            q().to_vec()
        };
        assert_eq!(rows(&db, sql, &params), want, "{sql}");
    }
    // a parameter for the LIMIT
    let r = rows(
        &db,
        "SELECT id FROM memory ORDER BY embedding <=> ?1 LIMIT ?2",
        &[q()[0].clone(), Value::from(4)],
    );
    assert_eq!(r, want);
    // the text of a string literal or a comment is not an operator
    let r = rows(&db, "SELECT '<=>', 'a <-> b' /* <#> */ -- <=>", &[]);
    assert_eq!(r, vec![vec![Value::from("<=>"), Value::from("a <-> b")]]);
}

#[test]
fn a_block_and_a_batch_read_the_operators_too() {
    let db = table(Some("cosine"));
    let q = [blob(&vector(1000))];
    let want = rows(
        &db,
        "SELECT id FROM memory ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3",
        &q,
    );
    let got = db
        .transaction(|tx| {
            tx.query(
                "SELECT id FROM memory ORDER BY embedding <=> ?1 LIMIT 3",
                &q,
            )
        })
        .unwrap()
        .to_values();
    assert_eq!(got, want);
    db.execute_batch("CREATE VIEW near AS SELECT id FROM memory ORDER BY embedding <=> '[1,0,0,0,0,0,0,0]' LIMIT 2")
        .unwrap();
    assert_eq!(
        rows(&db, "SELECT count(*) FROM near", &[])[0][0],
        Value::from(2)
    );
}

#[test]
fn a_use_that_cannot_be_read_is_refused_with_the_fix() {
    let db = table(None);
    let cases = [
        // another type: HumemDB vectors are float32
        (
            "SELECT id FROM memory ORDER BY embedding <=> ?1::halfvec LIMIT 3",
            "`::halfvec` is not supported",
        ),
        (
            "SELECT id FROM memory ORDER BY embedding::sparsevec <-> ?1 LIMIT 3",
            "drop the cast, or write `::vector`",
        ),
        // a chain: a distance is a number
        (
            "SELECT id FROM memory ORDER BY embedding <=> ?1 <=> ?1 LIMIT 3",
            "compare the distances instead",
        ),
        // an operand beside an arithmetic operator
        (
            "SELECT id FROM memory ORDER BY embedding <=> ?1 + 1 LIMIT 3",
            "wrap each operand of a distance operator in parentheses",
        ),
        (
            "SELECT id FROM memory ORDER BY 1 - embedding <-> ?1 LIMIT 3",
            "wrap each operand of a distance operator in parentheses",
        ),
        // an operand is missing
        (
            "SELECT id FROM memory ORDER BY <=> ?1 LIMIT 3",
            "has no vector on its left",
        ),
        (
            "SELECT id FROM memory ORDER BY embedding <#> LIMIT 3",
            "has no vector on its right",
        ),
    ];
    for (sql, fix) in cases {
        let e = refusal(&db, sql);
        assert!(e.contains(fix), "{sql}: {e}");
        assert!(e.starts_with("misuse: "), "{e}");
    }
    // the parenthesised forms are fine
    let r = rows(
        &db,
        "SELECT id FROM memory ORDER BY (embedding <=> ?1) + 0 LIMIT 3",
        &[Value::from("[1, 0, 0, 0, 0, 0, 0, 0]")],
    );
    assert_eq!(r.len(), 3);
    // the dimensions are still checked, with the fix of vector_distance
    let e = refusal(
        &db,
        "SELECT id FROM memory ORDER BY embedding <=> ?1 LIMIT 3",
    );
    assert!(
        e.contains("the query vector must have the dimensions of the column"),
        "{e}"
    );
}

#[test]
fn an_index_is_not_asked_about_the_inner_product() {
    // `<#>` over a column that has a cosine index runs exact: the rows are those of the exact scan
    let indexed = table(Some("cosine"));
    let plain = table(None);
    let sql = "SELECT id FROM memory ORDER BY embedding <#> ?1 LIMIT 7";
    let q = [blob(&vector(1001))];
    assert_eq!(rows(&indexed, sql, &q), rows(&plain, sql, &q));
}

#[test]
fn sqlite_parameter_names_are_read_whole() {
    let db = table(None);
    // a Tcl-style `$p()` is one parameter, with or without an operator beside it
    assert_eq!(
        rows(&db, "SELECT $p()", &[Value::from(7_i64)]),
        vec![vec![Value::from(7_i64)]]
    );
    let (a, b) = (blob(&vector(1)), blob(&vector(2)));
    let want = rows(
        &db,
        "SELECT vector_distance(?1, ?2, 'l2')",
        &[a.clone(), b.clone()],
    );
    for sql in [
        "SELECT :é <-> :f",
        "SELECT @é <-> $é",
        "SELECT $p() <-> $a::b(1,2)",
    ] {
        assert_eq!(rows(&db, sql, &[a.clone(), b.clone()]), want, "{sql}");
    }
    assert_eq!(
        rows(&db, "SELECT :a::vector <-> :b::vector(8)", &[a, b]),
        want
    );
}

#[test]
fn cast_as_vector_gives_the_rows_of_vector_distance() {
    let db = table(Some("cosine"));
    let q = serde_json_like(&vector(500));
    let want = rows(
        &db,
        "SELECT id FROM memory ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 10",
        &[Value::from(q.clone())],
    );
    assert_eq!(want.len(), 10);
    for sql in [
        "SELECT id FROM memory ORDER BY embedding <=> CAST(?1 AS vector) LIMIT 10",
        "SELECT id FROM memory ORDER BY CAST(embedding AS vector(8)) <=> cast(?1 as VECTOR(8)) LIMIT 10",
    ] {
        assert_eq!(rows(&db, sql, &[Value::from(q.clone())]), want, "{sql}");
    }
}

/// A vector as JSON text, `[a,b,...]`.
fn serde_json_like(v: &[f32]) -> String {
    format!(
        "[{}]",
        v.iter()
            .map(|f| f.to_string())
            .collect::<Vec<_>>()
            .join(",")
    )
}

#[test]
fn a_cast_of_a_value_that_is_not_a_vector_names_the_sqlite_form() {
    // the two recorded answers of #480's task S5 (#618), and each common type
    let db = table(None);
    for (sql, form) in [
        (
            "SELECT id FROM memory WHERE owner = :owner AND created::date >= :since::date \
             ORDER BY embedding <=> (:v)::vector LIMIT 10",
            "date(x)",
        ),
        ("SELECT id::text FROM memory", "CAST(x AS TEXT)"),
        (
            "SELECT id FROM memory WHERE id::int > 3",
            "CAST(x AS INTEGER)",
        ),
        (
            "SELECT id FROM memory WHERE id::BIGINT > 3",
            "CAST(x AS INTEGER)",
        ),
        ("SELECT id::float8 FROM memory", "CAST(x AS REAL)"),
        ("SELECT id::numeric FROM memory", "CAST(x AS REAL)"),
        ("SELECT owner::timestamp FROM memory", "datetime(x)"),
        ("SELECT ?1::date", "date(x)"),
    ] {
        for how in ["query", "execute", "batch"] {
            let e = match how {
                "query" => db.query(sql, &[]).unwrap_err().to_string(),
                "execute" => db.execute(sql, &[]).unwrap_err().to_string(),
                _ => db.execute_batch(sql).unwrap_err().to_string(),
            };
            assert!(e.contains("PostgreSQL's cast"), "{how} {sql}: {e}");
            // the clause picked for this type, not the shared explanation that names every form
            assert!(e.contains(&format!("write {form} for")), "{how} {sql}: {e}");
        }
    }
}

#[test]
fn another_rejected_token_keeps_sqlites_error_even_beside_a_cast() {
    let db = table(None);
    for how in ["query", "batch"] {
        let e = match how {
            "query" => db.query("SELECT !, 1::date", &[]).unwrap_err().to_string(),
            _ => db
                .execute_batch("SELECT !, 1::date")
                .unwrap_err()
                .to_string(),
        };
        assert!(!e.contains("PostgreSQL's cast"), "{how}: {e}");
        assert!(e.contains('!'), "{how}: {e}");
    }
}

#[test]
fn a_double_colon_that_is_not_a_cast_keeps_sqlites_own_answer() {
    let db = table(None);
    // inside a string and a comment it is text, and a statement that fails for another reason
    // is not given the cast hint
    assert!(db.query("SELECT 'a::date'", &[]).is_ok());
    assert!(db.query("SELECT 1 -- x::date", &[]).is_ok());
    let e = db
        .query("SELECT nope FROM memory", &[])
        .unwrap_err()
        .to_string();
    assert!(!e.contains("cast"), "{e}");
    // a vector cast is still read
    assert!(
        db.query(
            "SELECT id FROM memory ORDER BY embedding <=> ?1::vector LIMIT 1",
            &[blob(&vector(1))]
        )
        .is_ok()
    );
}

/// pgvector accepts a cast in a grouping and a cast of a cast: `CAST('[3,4]'::vector AS vector) <->
/// '[1,0]'` and `(CAST('[3,4]' AS vector)) <-> '[1,0]'` are both sqrt(20), the distance of the
/// plain operands (#623).
#[test]
fn casts_in_parentheses_and_nested_casts_give_pgvectors_number() {
    let db = Database::open_in_memory().unwrap();
    let want = 20f64.sqrt();
    for sql in [
        "SELECT CAST('[3, 4]'::vector AS vector) <-> '[1, 0]'",
        "SELECT (CAST('[3, 4]' AS vector)) <-> '[1, 0]'",
        "SELECT '[3, 4]' <-> (CAST('[1, 0]'::vector AS vector(2)))",
        "SELECT ((('[3, 4]'::vector))) <-> ((CAST(CAST('[1, 0]' AS vector) AS vector)))",
    ] {
        let got = one(&db, sql);
        assert!((got - want).abs() < 1e-9, "{sql}: {got}");
    }
    // a cast to another type inside the wrapper is still refused
    assert!(
        db.query("SELECT CAST('[3, 4]'::int AS vector) <-> '[1, 0]'", &[])
            .is_err()
    );
}
