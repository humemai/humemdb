//! A node or relationship that is a whole column of a read (`RETURN n`) comes as typed SQL columns
//! and not as JSON text (#268). Its value is the map it always was: the properties that are not
//! null, with `_labels` or `_type`. The expected value of each case is the same entity read the
//! other way, as `labels(n)` and `properties(n)`, which are JSON maps.

use humemdb::{Database, Mapping, Options, Value};
use humemdb_cypher::mapping::{
    End, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};
use std::collections::BTreeMap;

fn property(name: &str, value_type: ValueType) -> Property {
    Property {
        name: name.into(),
        column: name.into(),
        value_type,
    }
}

fn database() -> Database {
    let mapping = Mapping {
        nodes: vec![NodeSource {
            labels: vec!["P".into()],
            table: "p".into(),
            key: vec!["id".into()],
            properties: vec![
                property("id", ValueType::Integer),
                property("name", ValueType::String),
                property("age", ValueType::Integer),
                property("score", ValueType::Float),
                property("ok", ValueType::Boolean),
                property("tags", ValueType::Json),
                property("born", ValueType::Date),
            ],
        }],
        relationships: vec![RelationshipSource {
            rel_type: "KNOWS".into(),
            origin: RelationshipOrigin::Table {
                table: "knows".into(),
                key: vec!["id".into()],
            },
            from: End {
                table: "p".into(),
                columns: vec!["a".into()],
                referenced: vec!["id".into()],
            },
            to: End {
                table: "p".into(),
                columns: vec!["b".into()],
                referenced: vec!["id".into()],
            },
            properties: vec![property("since", ValueType::Integer)],
            enforced: false,
        }],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute_batch(
        "CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL, ok INTEGER, \
         tags TEXT, born TEXT);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, since INTEGER);
         INSERT INTO p VALUES (1, 'Ada', 36, 0.5, 1, '{\"k\": null, \"n\": {\"x\": null, \"y\": 2}, \"l\": [{\"z\": null}]}', '1815-12-10');
         INSERT INTO p VALUES (2, NULL, NULL, NULL, 0, NULL, NULL);
         INSERT INTO knows VALUES (1, 1, 2, 1843);
         INSERT INTO knows VALUES (2, 2, 1, NULL);",
    )
    .unwrap();
    db
}

/// The map an entity stands for, after checking that it is one.
fn entity_map(v: &Value) -> BTreeMap<String, Value> {
    match v {
        Value::Entity(e) => e.to_map(),
        other => panic!("not an entity: {other:?}"),
    }
}

fn one(db: &Database, query: &str) -> Vec<Vec<Value>> {
    db.cypher(query, &[])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
}

/// `v` as a node holds it: no null in a map, and a date or datetime that `properties()` tags as
/// `{"$date": text}` as the text.
fn strip(v: Value) -> Value {
    match v {
        Value::Map(mut m)
            if m.len() == 1
                && ["$date", "$datetime", "$localdatetime"]
                    .iter()
                    .any(|k| m.contains_key(*k)) =>
        {
            m.pop_first().map(|(_, t)| t).unwrap()
        }
        Value::Map(m) => Value::Map(
            m.into_iter()
                .filter(|(_, x)| *x != Value::Null)
                .map(|(k, x)| (k, strip(x)))
                .collect(),
        ),
        v => v,
    }
}

/// The map of a node read as `RETURN n`, against `labels(n)` and `properties(n)`.
fn same_as_properties(db: &Database, var_match: &str, var: &str, tag: &str) {
    let entity = one(db, &format!("{var_match} RETURN {var} ORDER BY {var}.id"));
    let flat = one(
        db,
        &format!("{var_match} RETURN {tag}, properties({var}) ORDER BY {var}.id"),
    );
    assert_eq!(entity.len(), flat.len());
    for (e, f) in entity.iter().zip(&flat) {
        let map = &entity_map(&e[0]);
        let Value::Map(props) = &f[1] else {
            panic!("not a map: {:?}", f[1]);
        };
        // a node never holds a null, in a map of its own either (`json_patch` of old)
        let mut want: BTreeMap<String, Value> = props
            .iter()
            .map(|(k, v)| (k.clone(), strip(v.clone())))
            .collect();
        want.retain(|_, v| *v != Value::Null);
        let key = if tag.starts_with("type") {
            "_type"
        } else {
            "_labels"
        };
        want.insert(key.into(), f[0].clone());
        assert_eq!(map, &want, "{var_match} RETURN {var}");
    }
}

#[test]
fn a_node_column_is_the_map_of_its_properties_and_labels() {
    let db = database();
    same_as_properties(&db, "MATCH (n:P)", "n", "labels(n)");
    let rows = one(&db, "MATCH (n:P) RETURN n ORDER BY n.id");
    let ada = &entity_map(&rows[0][0]);
    assert_eq!(ada["_labels"], Value::List(vec![Value::from("P")]));
    assert_eq!(ada["name"], Value::from("Ada"));
    assert_eq!(ada["ok"], Value::Boolean(true));
    assert_eq!(ada["born"], Value::from("1815-12-10"));
    // a null property is not there, at any depth of a map, and a list keeps what it holds
    let Value::Map(tags) = &ada["tags"] else {
        panic!()
    };
    assert!(!tags.contains_key("k"));
    let Value::Map(n) = &tags["n"] else { panic!() };
    assert_eq!(n.keys().collect::<Vec<_>>(), ["y"]);
    let Value::List(l) = &tags["l"] else { panic!() };
    assert_eq!(l.len(), 1);
    // the node with nothing but false and its key
    let bare = &entity_map(&rows[1][0]);
    assert_eq!(
        bare.keys().map(String::as_str).collect::<Vec<_>>(),
        ["_labels", "id", "ok"]
    );
    assert_eq!(bare["ok"], Value::Boolean(false));
}

#[test]
fn a_relationship_column_is_the_map_of_its_properties_and_type() {
    let db = database();
    same_as_properties(&db, "MATCH ()-[r:KNOWS]->()", "r", "type(r)");
    let rows = one(&db, "MATCH ()-[r:KNOWS]->() RETURN r ORDER BY r.since");
    let r = &entity_map(&rows[0][0]);
    assert_eq!(r["_type"], Value::from("KNOWS"));
    assert_eq!(r["since"], Value::from(1843));
}

#[test]
fn an_absent_node_is_null_and_columns_around_it_keep_their_places() {
    let db = database();
    let rows = one(
        &db,
        "MATCH (a:P {id: 2}) OPTIONAL MATCH (a)-[:KNOWS]->(b:P) WHERE b.id = 99 \
         RETURN a.id, b, a, 7 AS seven, b.name",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::from(2));
    assert_eq!(rows[0][1], Value::Null);
    assert!(matches!(rows[0][2], Value::Entity(_)));
    assert_eq!(rows[0][3], Value::from(7));
    assert_eq!(rows[0][4], Value::Null);
    // the same node twice, and between two scalars
    let rows = one(
        &db,
        "MATCH (n:P {id: 1}) RETURN n.name, n, n AS again, n.age",
    );
    assert_eq!(rows[0][0], Value::from("Ada"));
    assert_eq!(rows[0][1], rows[0][2]);
    assert_eq!(rows[0][3], Value::from(36));
}

#[test]
fn a_node_inside_a_list_or_a_map_is_still_a_map() {
    let db = database();
    let rows = one(
        &db,
        "MATCH (n:P {id: 1}) RETURN collect(n) AS nodes, {n: n} AS m",
    );
    let Value::List(nodes) = &rows[0][0] else {
        panic!()
    };
    let Value::Map(m) = &rows[0][1] else { panic!() };
    assert_eq!(nodes[0], m["n"]);
    let direct = one(&db, "MATCH (n:P {id: 1}) RETURN n");
    assert_eq!(nodes[0], Value::Map(entity_map(&direct[0][0])));
}

#[test]
fn the_entities_of_a_column_share_their_names_and_labels() {
    let db = database();
    let rows = one(&db, "MATCH (n:P) RETURN n ORDER BY n.id");
    let (Value::Entity(a), Value::Entity(b)) = (&rows[0][0], &rows[1][0]) else {
        panic!()
    };
    assert!(std::sync::Arc::ptr_eq(a.columns().0, b.columns().0));
    assert!(std::sync::Arc::ptr_eq(a.tag(), b.tag()));
    assert_eq!(a.labels(), ["P".to_owned()]);
    assert_eq!(a.rel_type(), None);
    assert_eq!(a.get("name"), Some(&Value::from("Ada")));
    // a null property is none, and the properties come in the order of the mapping
    assert_eq!(b.get("name"), None);
    assert_eq!(
        b.properties().map(|(k, _)| k).collect::<Vec<_>>(),
        ["id", "ok"]
    );
    // the JSON of an entity is the map's
    assert_eq!(
        Value::Entity(a.clone()).to_json(),
        Value::Map(a.to_map()).to_json()
    );
}
