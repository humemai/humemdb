//! One variable over several tables that give a property different types (#1389): each row is
//! compared as what its own table holds, so `true` is not `1` and `1` is not `'1'`.

use humemdb::{Database, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE A(id INT64, flag BOOL, s STRING, l INT64[], seen INT64, PRIMARY KEY (id));
         CREATE NODE TABLE B(id INT64, flag INT64, s INT64, l STRING, seen INT64, PRIMARY KEY (id));
         CREATE REL TABLE RA(FROM A TO A, w BOOL);
         CREATE REL TABLE RB(FROM B TO B, w INT64);
         INSERT INTO A VALUES (1, true, '1', '[1]', 0), (3, false, 'x', '[2]', 0), (5, NULL, NULL, NULL, 0);
         INSERT INTO B VALUES (2, 1, 1, '[1]', 0), (4, 0, 7, 'q', 0);
         INSERT INTO RA(src, dst, w) VALUES (1, 3, true);
         INSERT INTO RB(src, dst, w) VALUES (2, 4, 1);",
    )
    .unwrap();
    db
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => format!("'{t}'"),
        Value::List(xs) => format!("[{}]", xs.iter().map(cell).collect::<Vec<_>>().join(",")),
        Value::Map(m) => {
            let entries: Vec<String> = m.iter().map(|(k, v)| format!("{k}:{}", cell(v))).collect();
            format!("{{{}}}", entries.join(","))
        }
        other => format!("{other:?}"),
    }
}

fn rows(db: &Database, q: &str) -> String {
    match db.cypher(q, &[]) {
        Ok(rows) => rows
            .to_values()
            .iter()
            .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(","))
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => e.to_string(),
    }
}

#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let got = rows(&db, q);
            (got != *want).then(|| format!("{q}\n    got  {got}\n    want {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

const IDS: &str = "RETURN n.id AS i ORDER BY i";

#[test]
fn a_comparison_keeps_the_type_of_each_table() {
    let cases: Vec<(String, &str)> = [
        ("MATCH (n:A|B {flag: true})", "1"),
        ("MATCH (n:A|B) WHERE n.flag = 1", "2"),
        ("MATCH (n:A|B) WHERE n.flag <> true", "2; 3; 4"),
        ("MATCH (n:A|B) WHERE n.flag IN [true, 0]", "1; 4"),
        ("MATCH (n:A|B) WHERE n.flag > false", "1"),
        ("MATCH (n:A|B) WHERE n.flag >= 0", "2; 4"),
        ("MATCH (n:A|B {s: '1'})", "1"),
        ("MATCH (n:A|B) WHERE n.s = 1", "2"),
        ("MATCH (n:A|B) WHERE n.l = [1]", "1"),
        ("MATCH (n:A|B) WHERE n.l = '[1]'", "2"),
        ("MATCH (n:A|B) WITH n.flag AS f, n WHERE f = true", "1"),
    ]
    .into_iter()
    .map(|(q, want)| (format!("{q} {IDS}"), want))
    .collect();
    check(
        &cases
            .iter()
            .map(|(q, w)| (q.as_str(), *w))
            .collect::<Vec<_>>(),
    );
}

#[test]
fn a_result_keeps_the_type_of_each_table() {
    check(&[
        (
            "MATCH (n:A|B) RETURN n.flag, n.s ORDER BY n.id",
            "true,'1'; 1,1; false,'x'; 0,7; null,null",
        ),
        (
            "MATCH (n:A|B) RETURN DISTINCT n.flag AS f ORDER BY f",
            "false; true; 0; 1; null",
        ),
        (
            "MATCH (n:A|B) RETURN n.flag AS f, count(*) ORDER BY f DESC",
            "null,1; 1,1; 0,1; true,1; false,1",
        ),
        ("MATCH (n:A|B) RETURN n.id ORDER BY n.flag", "3; 1; 4; 2; 5"),
        ("MATCH (n:A|B) RETURN count(DISTINCT n.flag)", "4"),
    ]);
}

/// A whole node or relationship, which is returned as typed columns.
#[test]
fn a_whole_entity_keeps_the_type_of_its_table() {
    let db = db();
    for (q, values) in [
        (
            "MATCH (n:A|B {id: 1}) RETURN n",
            "values: [Integer(1), Boolean(true), Text(\"1\"), List([Integer(1)]), Integer(0)]",
        ),
        (
            "MATCH ()-[r:RA|RB {w: true}]->() RETURN r",
            "values: [Boolean(true)]",
        ),
    ] {
        let got = format!("{:?}", db.cypher(q, &[]).unwrap().to_values());
        assert!(got.contains(values), "{q}\n    got {got}");
    }
}

#[test]
fn a_write_touches_only_the_rows_that_match() {
    for (write, left) in [
        ("MATCH (n:A|B {flag: true}) DETACH DELETE n", "2; 3; 4; 5"),
        (
            "MATCH (n:A|B) WHERE n.flag = 1 DETACH DELETE n",
            "1; 3; 4; 5",
        ),
    ] {
        let db = db();
        db.cypher(write, &[]).unwrap();
        assert_eq!(rows(&db, &format!("MATCH (n:A|B) {IDS}")), left, "{write}");
    }
    let db = db();
    db.cypher("MATCH ()-[r:RA|RB {w: true}]->() DELETE r", &[])
        .unwrap();
    assert_eq!(rows(&db, "MATCH ()-[r:RA|RB]->() RETURN type(r)"), "'RB'");
}
