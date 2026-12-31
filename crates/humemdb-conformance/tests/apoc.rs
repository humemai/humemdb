//! The functions of APOC Core that are built (#1285), run on SQLite through the adapter. The
//! expected values are what Neo4j 2026.10.2 with APOC Core answered for the same expressions
//! on 2026-12-31.

use humemdb_conformance::cypher::{Compiler, adapt, prepare};
use humemdb_conformance::{Response, register_functions};
use rusqlite::Connection;
use serde_json::{Value, json};

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    register_functions(&db).unwrap();
    db.execute_batch(
        "CREATE TABLE memo (id INTEGER PRIMARY KEY, name TEXT, note TEXT, score REAL, done INTEGER, tags TEXT, due TEXT);
         INSERT INTO memo VALUES (1, 'a', '', 1.0, 1, '[\"x\",\"y\",\"x\"]', '2026-01-01');",
    )
    .unwrap();
    db
}

/// [`db`] with the index that a comparison of the date column asks for.
fn dated() -> Connection {
    let db = db();
    let q = "MATCH (m:Memo) RETURN DISTINCT m.due AS x";
    let Response::Refused { fix, .. } = answer(&db, q, json!({})) else {
        panic!("{q} is not refused");
    };
    db.execute_batch(&fix[fix.find("CREATE INDEX").unwrap()..])
        .unwrap();
    db
}

fn answer(db: &Connection, q: &str, params: Value) -> Response {
    let prop = |n: &str, t: &str| json!({"name": n, "column": n, "type": t});
    let mapping = json!({
        "nodes": [{"table": "memo", "labels": ["Memo"], "key": ["id"],
            "properties": [prop("id", "integer"), prop("name", "string"), prop("note", "string"),
                           prop("score", "float"), prop("done", "boolean"), prop("tags", "list"),
                           prop("due", "date")]}],
        "relationships": [],
    });
    let mut ad = adapt(&mapping);
    prepare(&mut ad, db).unwrap();
    Compiler.answer(q, &params, &ad, db)
}

fn one(q: &str) -> Value {
    one_with(q, json!({}))
}

fn one_with(q: &str, params: Value) -> Value {
    match answer(&dated(), q, params) {
        Response::Rows { mut rows, .. } => rows.remove(0).remove(0),
        other => panic!("{q}: {other:?}"),
    }
}

fn check(cases: &[(&str, Value)]) {
    for (expression, expected) in cases {
        assert_eq!(
            one(&format!("RETURN {expression} AS x")),
            *expected,
            "{expression}"
        );
    }
}

#[test]
fn remove_keys_keeps_nulls_and_values_as_they_are() {
    check(&[
        (
            "apoc.map.removeKeys({a: 1, b: 2.0, c: null}, ['a'])",
            json!({"b": 2.0, "c": null}),
        ),
        (
            "apoc.map.removeKeys({a: 1, n: null}, ['a', null])",
            json!({"n": null}),
        ),
        (
            "apoc.map.removeKeys({a: true, b: 'x', c: [1, {d: false}]}, [])",
            json!({"a": true, "b": "x", "c": [1, {"d": false}]}),
        ),
        (
            "apoc.map.removeKeys({b: {a: 1, c: 2}, e: {}, f: []}, ['a'])",
            json!({"b": {"a": 1, "c": 2}, "e": {}, "f": []}),
        ),
        (
            "apoc.map.removeKeys({a: {a: 1}, b: {a: 1, c: 2}, l: [{a: 1}, {c: 1}, 1, null, [{a: 2}]], e: {}, f: [], g: [{a: 1}], h: {d: {a: 1}}}, ['a'], {recursive: true})",
            json!({"b": {"c": 2}, "l": [{"c": 1}, 1, null, [{"a": 2}]]}),
        ),
        (
            "apoc.map.removeKeys({a: 1, e: {}}, [], {})",
            json!({"a": 1, "e": {}}),
        ),
    ]);
}

#[test]
fn clean_removes_keys_nulls_and_values_by_value_or_text() {
    check(&[
        (
            "apoc.map.clean({a: 1, b: '', c: null, d: 'x', e: [], f: {}}, ['d'], ['', null])",
            json!({"a": 1, "e": [], "f": {}}),
        ),
        // the text '1' is that of the integer 1, not of the float 1.0
        (
            "apoc.map.clean({a: 1, b: 1.0, c: '1', d: true, e: 'true'}, [], ['1'])",
            json!({"b": 1.0, "d": true, "e": "true"}),
        ),
        (
            "apoc.map.clean({a: 1, b: 1.0, c: '1'}, [], [1])",
            json!({"b": 1.0, "c": "1"}),
        ),
        (
            "apoc.map.clean({a: 1, b: 1.0, c: '1'}, [], [1.0])",
            json!({"a": 1, "c": "1"}),
        ),
        (
            "apoc.map.clean({a: 1, e: true, f: false}, [], [true])",
            json!({"a": 1, "f": false}),
        ),
        (
            "apoc.map.clean({a: [1, 2], b: [1.0, 2], d: {k: 1}, e: {k: 1.0}}, [], [[1, 2], {k: 1}])",
            json!({"b": [1.0, 2], "e": {"k": 1.0}}),
        ),
        (
            "apoc.map.clean({a: [1, 2], b: ['a'], c: [], d: {k: 1}, f: {}}, [], ['[]', '[1, 2]', '{}', '[a]', '{k=1}'])",
            json!({}),
        ),
        (
            "apoc.map.clean({a: 10000000000.0, b: 0.0000001, c: 100.0}, [], ['1.0E10', '1.0E-7', '100.0'])",
            json!({}),
        ),
        (
            "apoc.map.clean({a: {x: '', y: null}, b: [null, '']}, [], [''])",
            json!({"a": {"x": "", "y": null}, "b": [null, ""]}),
        ),
        (
            "apoc.map.clean({a: 1, n: null}, [null], [null])",
            json!({"a": 1}),
        ),
    ]);
}

#[test]
fn to_set_keeps_the_first_of_each_value_in_order() {
    check(&[
        ("apoc.coll.toSet([3, 1, 3, 2, 1])", json!([3, 1, 2])),
        (
            "apoc.coll.toSet([1, 1.0, '1', true, null, null, false, 0, 0.0, -0.0])",
            json!([1, "1", true, null, false, 0]),
        ),
        ("apoc.coll.toSet([1.0, 1])", json!([1.0])),
        (
            "apoc.coll.toSet([[1], [1.0], {a: 1, b: 2}, {b: 2, a: 1.0}, {a: null}, {}, [], [null], [null]])",
            json!([[1], {"a": 1, "b": 2}, {"a": null}, {}, [], [null]]),
        ),
        (
            "apoc.coll.toSet([9007199254740993, 9007199254740992.0, 9007199254740992])",
            json!([9007199254740993_i64, 9007199254740992.0]),
        ),
        ("apoc.coll.toSet(null)", json!(null)),
        ("apoc.coll.toSet([])", json!([])),
        ("size(apoc.coll.toSet(['a', 'a']))", json!(1)),
    ]);
}

#[test]
fn flatten_takes_one_level_or_all_of_them() {
    check(&[
        (
            "apoc.coll.flatten([1, [2, [3, [4]]], [null], [], {a: [1]}])",
            json!([1, 2, [3, [4]], null, {"a": [1]}]),
        ),
        (
            "apoc.coll.flatten([1, [2, [3, [4]]], [], 'a'], true)",
            json!([1, 2, 3, 4, "a"]),
        ),
        (
            "apoc.coll.flatten([1, [2, [3]]], false)",
            json!([1, 2, [3]]),
        ),
        ("apoc.coll.flatten(null)", json!([])),
        ("apoc.coll.flatten(null, true)", json!([])),
    ]);
}

#[test]
fn over_properties_parameters_and_collected_values() {
    let all = json!({"id": 1, "name": "a", "score": 1.0, "done": true, "tags": ["x", "y", "x"], "due": {"$date": "2026-01-01"}});
    assert_eq!(
        one("MATCH (m:Memo) RETURN apoc.map.removeKeys(properties(m), ['note']) AS x"),
        all
    );
    // a node is taken for its properties
    assert_eq!(
        one("MATCH (m:Memo) RETURN apoc.map.clean(m, [], ['']) AS x"),
        all
    );
    // a date is compared by its text, as in APOC
    assert_eq!(
        one(
            "MATCH (m:Memo) RETURN apoc.map.clean(properties(m), ['tags'], ['', '2026-01-01', 'a']) AS x"
        ),
        json!({"id": 1, "score": 1.0, "done": true})
    );
    assert_eq!(
        one(
            "MATCH (m:Memo) RETURN collect({p: CASE WHEN m.done THEN apoc.map.removeKeys(properties(m), ['tags', 'due', 'note', 'score']) ELSE properties(m) END}) AS x"
        ),
        json!([{"p": {"id": 1, "name": "a", "done": true}}])
    );
    assert_eq!(
        one("MATCH (m:Memo) RETURN apoc.coll.toSet(m.tags) AS x"),
        json!(["x", "y"])
    );
    assert_eq!(
        one(
            "MATCH (m:Memo) RETURN apoc.coll.flatten(apoc.coll.toSet(collect([m.name, m.done]))) AS x"
        ),
        json!(["a", true])
    );
    assert_eq!(
        one_with(
            "RETURN apoc.map.clean($m, ['b'], ['']) AS x",
            json!({"m": {"a": 1.0, "b": 2, "c": "", "d": false}})
        ),
        json!({"a": 1.0, "d": false})
    );
    assert_eq!(
        one_with(
            "UNWIND $rows AS row RETURN apoc.coll.toSet(row.l) AS x",
            json!({"rows": [{"l": [true, 1, true]}]})
        ),
        json!([true, 1])
    );
}

#[test]
fn set_writes_the_keys_that_are_left() {
    let stored = |db: &Connection| -> (String, Option<String>, Option<f64>) {
        db.query_row("SELECT name, note, score FROM memo", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap()
    };
    // a key that the table has no column for is refused unless a function removes it
    let rows = json!({"rows": [{"id": 1, "name": "b", "note": "", "score": null, "other": 3}]});
    for (call, expected) in [
        (
            "apoc.map.clean(row, ['other'], [null, ''])",
            ("b".to_owned(), Some(String::new()), Some(1.0)),
        ),
        // without `clean`, a null removes its property
        (
            "apoc.map.removeKeys(row, ['other'])",
            ("b".to_owned(), Some(String::new()), None),
        ),
    ] {
        let db = db();
        let q = format!("UNWIND $rows AS row MATCH (m:Memo {{id: row.id}}) SET m += {call}");
        match answer(&db, &q, rows.clone()) {
            Response::Rows { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
        assert_eq!(stored(&db), expected, "{call}");
    }
    let db = db();
    match answer(
        &db,
        "MATCH (m:Memo) SET m += apoc.map.clean($row, [], [''])",
        json!({"row": {"name": "c", "note": ""}}),
    ) {
        Response::Rows { .. } => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(
        stored(&db),
        ("c".to_owned(), Some(String::new()), Some(1.0))
    );
}

#[test]
fn what_apoc_fails_on_fails_and_other_forms_are_refused() {
    for q in [
        "RETURN apoc.map.removeKeys(null, ['a']) AS x",
        "RETURN apoc.map.removeKeys({a: 1}, null) AS x",
        "RETURN apoc.map.clean(null, [], []) AS x",
        "RETURN apoc.map.clean({a: 1}, null, []) AS x",
        "RETURN apoc.map.clean({a: 1}, [], null) AS x",
        "OPTIONAL MATCH (m:Memo {id: 2}) RETURN apoc.map.removeKeys(properties(m), []) AS x",
        "RETURN apoc.coll.flatten([1, null]) AS x",
        "RETURN apoc.coll.flatten([[null]], true) AS x",
    ] {
        match answer(&db(), q, json!({})) {
            Response::Error { class, message } => assert!(
                format!("{class} {message}").contains("ProcedureCall"),
                "{q}: {class} {message}"
            ),
            other => panic!("{q}: {other:?}"),
        }
    }
    for q in [
        "RETURN apoc.coll.flatten([1], $deep) AS x",
        "RETURN apoc.map.removeKeys({a: 1}, ['a'], $config) AS x",
        "RETURN apoc.map.removeKeys({a: 1}, ['a'], {recursive: 'true'}) AS x",
        "RETURN apoc.map.removeKeys({a: 1}, ['a'], {other: true}) AS x",
        "MATCH (m:Memo) SET m = apoc.map.clean($m, [], [])",
        "MATCH (m:Memo) SET m += apoc.map.removeKeys($m, [], {recursive: true})",
        // Neo4j reads these names in one case only
        "RETURN apoc.coll.toset([1]) AS x",
        "RETURN apoc.text.upperCamelCase('a b') AS x",
    ] {
        match answer(&db(), q, json!({"deep": true, "config": {}, "m": {}})) {
            Response::Refused { fix, .. } => assert!(!fix.is_empty(), "{q}"),
            other => panic!("{q}: {other:?}"),
        }
    }
    for q in [
        "RETURN apoc.coll.toSet('ab') AS x",
        "RETURN apoc.coll.toSet([1], [2]) AS x",
        "RETURN apoc.map.removeKeys({a: 1}, [1]) AS x",
        "RETURN apoc.map.clean([1], [], []) AS x",
    ] {
        match answer(&db(), q, json!({})) {
            Response::Error { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn set_removes_before_it_reads_types_and_vectors() {
    // what removeKeys() removes is never read, and what clean() removes is not checked
    for q in [
        "UNWIND $rows AS row MATCH (m:Memo {id: row.id}) SET m += apoc.map.removeKeys(row, ['score', 'id'])",
        "UNWIND $rows AS row MATCH (m:Memo {id: row.id}) SET m += apoc.map.clean(row, ['id'], ['none'])",
        "UNWIND $rows AS row MATCH (m:Memo {id: row.id}) SET m += apoc.map.clean(row, ['id'], $drop)",
    ] {
        let db = db();
        let params = json!({"rows": [{"id": 1, "name": "b", "score": "none"}], "drop": ["none"]});
        match answer(&db, q, params) {
            Response::Rows { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
        let row: (String, f64) = db
            .query_row("SELECT name, score FROM memo", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(row, ("b".to_owned(), 1.0), "{q}");
    }
    // the keys and values are not read from what the statement changes
    for q in [
        "MATCH (m:Memo) SET m.note = 'b' SET m += apoc.map.clean($row, [], [m.note])",
        "MATCH (m:Memo) SET m += apoc.map.clean($row, [m.note], [])",
        "MATCH (m:Memo) SET m += apoc.map.removeKeys($row, $keys)",
    ] {
        match answer(&db(), q, json!({"row": {"name": "b"}, "keys": []})) {
            Response::Refused { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn what_a_list_does_not_tell_apart_is_refused() {
    for q in [
        "MATCH (m:Memo) RETURN apoc.coll.toSet(collect(m)) AS x",
        "MATCH (m:Memo) WITH collect(m) AS ms RETURN apoc.coll.toSet(ms) AS x",
        "MATCH (m:Memo) RETURN apoc.coll.toSet([{n: m}]) AS x",
        "MATCH (m:Memo) RETURN apoc.coll.toSet([m.due, '2026-01-01']) AS x",
        "MATCH (m:Memo) RETURN apoc.coll.toSet(collect([m.due, '2026-01-01'])) AS x",
        "MATCH (m:Memo) RETURN apoc.map.clean({a: '2026-01-01'}, [], [m.due]) AS x",
        "MATCH (m:Memo) UNWIND [m] AS x RETURN apoc.map.clean(x, [], []) AS p",
        "RETURN apoc.map.clean({t: localdatetime('2026-01-01T12:34:56')}, [], ['2026-01-01T12:34:56']) AS x",
    ] {
        match answer(&db(), q, json!({})) {
            Response::Refused { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
    check(&[(
        "toInteger(head(apoc.coll.flatten([[[1]]], true)))",
        json!(1),
    )]);
    assert_eq!(
        one("MATCH (m:Memo) RETURN apoc.coll.toSet(collect(m.due)) AS x"),
        json!([{"$date": "2026-01-01"}])
    );
}

#[test]
fn what_went_through_with_is_still_told_apart() {
    for q in [
        "MATCH (m:Memo) WITH collect({n: m}) AS rows RETURN apoc.coll.toSet(rows) AS x",
        "MATCH (m:Memo) WITH apoc.coll.flatten([collect(m)]) AS ms RETURN apoc.coll.toSet(ms) AS x",
        "WITH [date('2026-01-01'), '2026-01-01'] AS xs RETURN apoc.coll.toSet(xs) AS x",
        "MATCH (m:Memo) RETURN apoc.map.clean({a: '2026-01-01'}, [], collect(m.due)) AS x",
    ] {
        match answer(&db(), q, json!({})) {
            Response::Refused { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
    // a removed key is not read, and a number with a sign is written out
    for q in [
        "MATCH (m:Memo) SET m += apoc.map.removeKeys($row, ['due'])",
        "MATCH (m:Memo) SET m += apoc.map.clean($row, ['due'], [-1])",
    ] {
        match answer(
            &db(),
            q,
            json!({"row": {"name": "b", "due": {"$datetime": "2026-01-01T00:00:00+00:00"}}}),
        ) {
            Response::Rows { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn to_set_checks_the_form_of_stored_dates() {
    let db = db();
    db.execute_batch("INSERT INTO memo (id, name, due) VALUES (2, 'b', '2026-1-1');")
        .unwrap();
    for q in [
        "MATCH (m:Memo) RETURN apoc.coll.toSet(collect(m.due)) AS x",
        "MATCH (m:Memo) RETURN collect(DISTINCT m.due) AS x",
    ] {
        match answer(&db, q, json!({})) {
            Response::Refused { feature, .. } => assert_eq!(feature, "read.temporal", "{q}"),
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn a_set_makes_no_call_where_there_is_no_map() {
    let db = db();
    for q in [
        "OPTIONAL MATCH (m:Memo {id: 9}) SET m += apoc.map.clean($row, [], [])",
        "OPTIONAL MATCH (m:Memo {id: 9}) SET m += apoc.map.removeKeys($row, ['due'])",
        // the node is created, so ON MATCH SET does not run
        "MERGE (m:Memo {id: 2}) ON MATCH SET m += apoc.map.clean($row, [], [])",
        "MERGE (m:Memo {id: 3}) ON MATCH SET m += apoc.map.clean($rows.p, [], [])",
    ] {
        match answer(&db, q, json!({"row": null, "rows": {"p": null}})) {
            Response::Rows { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
    // a node that is there takes a map, as APOC fails on a null one
    for q in [
        "MATCH (m:Memo {id: 1}) SET m += apoc.map.clean($row, [], [])",
        "MERGE (m:Memo {id: 1}) ON MATCH SET m += apoc.map.removeKeys($row, [])",
        "MATCH (m:Memo {id: 1}) SET m += apoc.map.clean($rows.p, [], [])",
        "MERGE (m:Memo {id: 1}) ON MATCH SET m += apoc.map.removeKeys($rows.p, [])",
    ] {
        match answer(&db, q, json!({"row": null, "rows": {"p": null}})) {
            Response::Refused { fix, .. } => assert!(fix.contains("from a map"), "{q}: {fix}"),
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn a_date_or_a_path_taken_through_a_list_is_still_told_apart() {
    let mixed = "[date('2026-01-01'), 'other']";
    let clean = |x: &str| format!("apoc.map.clean({{x: '2026-01-01'}}, [], [{x}]) AS x");
    let mut queries: Vec<String> = [
        format!("head({mixed})"),
        "last(['other', date('2026-01-01')])".to_owned(),
        format!("{mixed}[0]"),
    ]
    .iter()
    .map(|x| format!("RETURN {}", clean(x)))
    .collect();
    queries.push(format!("WITH head({mixed}) AS d RETURN {}", clean("d")));
    queries.push(format!("UNWIND {mixed} AS d RETURN {}", clean("d")));
    queries.push(format!(
        "RETURN [d IN {mixed} | {}]",
        clean("d").replace(" AS x", "")
    ));
    queries.push(
        "MATCH p = (m:Memo), q = (n:Memo) RETURN apoc.coll.flatten([nodes(p)]) = apoc.coll.flatten([nodes(q)]) AS x"
            .to_owned(),
    );
    for q in &queries {
        match answer(&db(), q, json!({})) {
            Response::Refused { .. } => {}
            other => panic!("{q}: {other:?}"),
        }
    }
}
