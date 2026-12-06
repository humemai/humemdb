//! A chain of `^` compiles to SQL that grows with the chain, not with the product of its
//! exponents (#390), and answers what a left fold of the products answers.

use humemdb::{Database, Value};

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE nums(id INTEGER PRIMARY KEY, x);
         INSERT INTO nums(x) VALUES (NULL), (0), (1), (-3), (2), (9223372036854775807), (0.5), (-1.5), (1e200), (7);",
    )
    .unwrap();
    db
}

fn sql_length(db: &Database, query: &str) -> usize {
    db.explain(query, &[])
        .unwrap()
        .steps
        .iter()
        .map(|s| s.sql.as_deref().unwrap_or("").len())
        .sum()
}

fn float(db: &Database, query: &str) -> Value {
    db.cypher(query, &[]).unwrap().to_values()[0][0].clone()
}

#[test]
fn the_sql_of_a_chain_grows_with_its_length() {
    let db = database();
    let chain = |n: usize| format!("RETURN {} AS e", vec!["3"; n].join(" ^ "));
    // 255,882 characters at 10 terms, and 20 million at 14, before the base was written once
    let (short, long) = (sql_length(&db, &chain(10)), sql_length(&db, &chain(40)));
    assert!(long < 5 * short, "10 terms {short}, 40 terms {long}");
    assert!(long < 10_000, "{long}");
    // an exponent of 16 over a long base: the base is in the SQL once
    let base = "(x + 1 + 2 + 3 + 4 + 5 + 6 + 7 + 8 + 9)";
    let q = format!("MATCH (n:nums) WITH n.x AS x RETURN {base} ^ 16 AS e");
    let q = sql_length(&db, &q);
    assert!(q < 2_000, "{q}");
}

#[test]
fn a_chain_that_used_to_abort_the_process_answers() {
    let db = database();
    for n in [16, 17, 24, 43, 60] {
        let q = format!("RETURN {} AS e", vec!["3"; n].join(" ^ "));
        assert_eq!(float(&db, &q), Value::Real(f64::INFINITY), "{n} terms");
    }
    // the fuzz inputs: a power of zero at the end of a long chain, and a mix of exponents
    let zero = format!("RETURN {} ^ 0 AS y", vec!["2"; 40].join(" ^ "));
    assert_eq!(float(&db, &zero), Value::Real(1.0));
    let mixed = format!("RETURN 2 ^ {} AS e", vec!["3"; 40].join(" ^ "));
    assert_eq!(float(&db, &mixed), Value::Real(f64::INFINITY));
}

/// The value a chain of `^` has, by Cypher's rule here: each `^` takes a float and a literal
/// exponent, and multiplies from the left; null stays null.
fn left_fold(base: Option<f64>, exponents: &[u32]) -> Option<f64> {
    exponents.iter().fold(base, |acc, &n| {
        acc.map(|x| {
            if n == 0 {
                1.0
            } else {
                (1..n).fold(x, |a, _| a * x)
            }
        })
    })
}

#[test]
fn chains_give_the_float_that_a_left_fold_of_products_gives() {
    let db = database();
    let bases = [
        "0",
        "1",
        "2",
        "3",
        "-2",
        "0.5",
        "1.5",
        "10",
        "9223372036854775807",
        "1e200",
        "null",
        "0.0",
    ];
    let value = |b: &str| match b {
        "null" => None,
        b => Some(b.parse::<f64>().unwrap()),
    };
    let mut checked = 0;
    for b in bases {
        for e1 in [0u32, 1, 2, 3, 5, 16] {
            for e2 in [0u32, 1, 2, 3, 16] {
                for e3 in [None, Some(0u32), Some(1), Some(2), Some(5)] {
                    let mut exponents = vec![e1, e2];
                    let mut text = format!("({b}) ^ {e1} ^ {e2}");
                    if let Some(e3) = e3 {
                        exponents.push(e3);
                        text += &format!(" ^ {e3}");
                    }
                    let want = match left_fold(value(b), &exponents) {
                        Some(f) => Value::Real(f),
                        None => Value::Null,
                    };
                    let got = float(&db, &format!("RETURN {text} AS v"));
                    assert_eq!(got, want, "{text}");
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 12 * 6 * 5 * 5);
}

#[test]
fn a_power_of_a_column_reads_the_column_once() {
    let db = database();
    let rows = db
        .cypher(
            "MATCH (n:nums) RETURN n.id AS i, n.x ^ 3 ^ 2 AS v ORDER BY i",
            &[],
        )
        .unwrap()
        .to_values();
    let xs = [
        None,
        Some(0.0),
        Some(1.0),
        Some(-3.0),
        Some(2.0),
        Some(9223372036854775807.0),
        Some(0.5),
        Some(-1.5),
        Some(1e200),
        Some(7.0),
    ];
    assert_eq!(rows.len(), xs.len());
    for (row, x) in rows.iter().zip(xs) {
        let want = match left_fold(x, &[3, 2]) {
            Some(f) => Value::Real(f),
            None => Value::Null,
        };
        assert_eq!(row[1], want, "{row:?}");
    }
}
