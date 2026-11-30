//! Dates and datetimes inside maps, run on SQLite through the adapter: `properties()`, map
//! projections, and map literals tag them with their type, and a key read from such a map is
//! refused with the fix, so that none comes back as plain text.

use humemdb_conformance::Response;
use humemdb_conformance::cypher::{Compiler, adapt};
use rusqlite::Connection;
use serde_json::{Value, json};

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE event (_key INTEGER PRIMARY KEY, name TEXT, at TEXT, day TEXT);
         CREATE TABLE note (_key INTEGER PRIMARY KEY, name TEXT, at TEXT);
         INSERT INTO event VALUES (1, 'launch', '2026-01-01T00:00:00Z', '2026-01-01'),
                                  (2, 'draft', NULL, NULL);
         INSERT INTO note VALUES (1, 'memo', 'soon');",
    )
    .unwrap();
    db
}

fn mapping(note_at: &str) -> Value {
    let prop = |n: &str, t: &str| json!({"name": n, "column": n, "type": t});
    json!({
        "nodes": [
            {"table": "event", "labels": ["Event", "Thing"], "key": ["_key"],
             "properties": [prop("name", "string"), prop("at", "datetime"), prop("day", "date")]},
            {"table": "note", "labels": ["Note", "Thing"], "key": ["_key"],
             "properties": [prop("name", "string"), prop("at", note_at)]},
        ],
        "relationships": [],
    })
}

fn answer(q: &str, note_at: &str) -> Response {
    Compiler.answer(q, &json!({}), &adapt(&mapping(note_at)), &db())
}

fn rows(q: &str) -> Vec<Vec<Value>> {
    match answer(q, "datetime") {
        Response::Rows { rows, .. } => rows,
        other => panic!("{q}: {other:?}"),
    }
}

fn refused(q: &str, note_at: &str) -> String {
    match answer(q, note_at) {
        Response::Refused { feature, .. } => feature,
        other => panic!("{q}: {other:?}"),
    }
}

fn launch() -> Value {
    json!({"name": "launch", "at": {"$datetime": "2026-01-01T00:00:00Z"}, "day": {"$date": "2026-01-01"}})
}

#[test]
fn properties_tags_dates_and_drops_nulls() {
    assert_eq!(
        rows("MATCH (e:Event) RETURN properties(e) AS p ORDER BY e.name DESC"),
        [vec![launch()], vec![json!({"name": "draft"})]]
    );
}

#[test]
fn map_projections_and_literals_tag_dates() {
    assert_eq!(
        rows(
            "MATCH (e:Event) RETURN e {.*} AS p, e {.at, d: e.day} AS q, {at: e.at, n: 1} AS r ORDER BY e.name DESC"
        ),
        [
            vec![
                launch(),
                json!({"at": {"$datetime": "2026-01-01T00:00:00Z"}, "d": {"$date": "2026-01-01"}}),
                json!({"at": {"$datetime": "2026-01-01T00:00:00Z"}, "n": 1}),
            ],
            vec![
                json!({"name": "draft"}),
                json!({"at": null, "d": null}),
                json!({"at": null, "n": 1}),
            ],
        ]
    );
}

#[test]
fn the_tag_survives_with_collect_and_a_label_over_two_tables() {
    assert_eq!(
        rows("MATCH (e:Event {name: 'launch'}) WITH properties(e) AS p RETURN collect(p) AS ps"),
        [vec![json!([launch()])]]
    );
    assert_eq!(
        rows("MATCH (t:Thing) WHERE t.at IS NOT NULL RETURN properties(t) AS p ORDER BY t.name"),
        [
            vec![launch()],
            vec![json!({"name": "memo", "at": {"$datetime": "soon"}})]
        ]
    );
    // a node keeps its dates as text, typed by its labels
    assert_eq!(
        rows("MATCH (e:Event {name: 'launch'}) RETURN e"),
        [vec![
            json!({"$node": {"labels": ["Event", "Thing"], "properties": launch()}})
        ]]
    );
}

#[test]
fn a_key_read_from_a_tagged_map_is_refused() {
    for q in [
        "MATCH (e:Event) RETURN properties(e).at AS a",
        "MATCH (e:Event) RETURN properties(e)['day'] AS a",
        "MATCH (e:Event) RETURN {d: e.day, n: e.name}.d AS a",
        "MATCH (e:Event) WITH e {.*} AS m RETURN m.name AS a",
        "MATCH (e:Event) WITH collect({at: e.at}) AS ms UNWIND ms AS m RETURN m.at AS a",
        "MATCH (e:Event) RETURN {ds: collect(e.day)} AS m",
    ] {
        assert_eq!(refused(q, "datetime"), "read.map_list", "{q}");
    }
    // maps without a date read as before, and so does a key that is not a date
    assert_eq!(
        rows("MATCH (e:Event {name: 'launch'}) RETURN {n: e.name}.n AS a"),
        [[json!("launch")]]
    );
    assert_eq!(
        rows(
            "MATCH (e:Event {name: 'launch'}) RETURN properties(e).name AS a, properties(e)['name'] AS b, {at: e.at, n: e.name}.n AS c"
        ),
        [["launch", "launch", "launch"].map(|s| json!(s)).to_vec()]
    );
}

#[test]
fn a_property_that_is_a_date_on_one_table_only_is_refused_in_a_map() {
    assert_eq!(
        refused("MATCH (t:Thing) RETURN properties(t) AS p", "string"),
        "read.functions.graph"
    );
    assert_eq!(
        refused("MATCH (t:Thing) RETURN t {.*} AS p", "string"),
        "read.functions.graph"
    );
}
