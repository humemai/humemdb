//! HumemDB reads the schema through SQLite's table-valued pragmas, and a table, view, or
//! attached table named `pragma_table_info` is read in place of the pragma of the name. HumemDB
//! writes `temp.pragma_table_info`, which only a temporary table of the name hides (#1380).

use std::path::Path;

use humemdb::{Database, Value};

const PRAGMAS: [&str; 12] = [
    "database_list",
    "foreign_key_list",
    "foreign_keys",
    "index_info",
    "index_list",
    "index_xinfo",
    "locking_mode",
    "module_list",
    "schema_version",
    "table_info",
    "table_list",
    "table_xinfo",
];

#[test]
fn tables_and_views_named_as_pragmas_do_not_hide_the_schema() {
    for view in [false, true] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id)); \
             CREATE TABLE person(id INTEGER PRIMARY KEY, city_id INTEGER REFERENCES city(id), \
             note TEXT, e BLOB)",
        )
        .unwrap();
        for p in PRAGMAS {
            let sql = if view {
                format!("CREATE VIEW pragma_{p} AS SELECT 1 AS x")
            } else {
                format!("CREATE TABLE pragma_{p}(x)")
            };
            db.execute(&sql, &[]).unwrap();
        }
        let cypher = |q: &str| {
            db.cypher(q, &[])
                .unwrap_or_else(|e| panic!("view {view}: {q}: {e}"))
                .to_values()
        };
        cypher("CREATE (:city {id: 1, name: 'Delft'})");
        cypher("MATCH (c:city) CREATE (:person {id: 1, note: 'kiwi'})-[:city_id]->(c)");
        cypher("CREATE FULLTEXT INDEX f IF NOT EXISTS FOR (p:person) ON EACH [p.note]");
        db.execute(
            "CREATE VECTOR INDEX v ON person(e) WITH (metric = 'l2', dimensions = 2)",
            &[],
        )
        .unwrap();
        cypher("CREATE CONSTRAINT IF NOT EXISTS FOR (c:city) REQUIRE c.name IS UNIQUE");
        assert_eq!(
            cypher("MATCH (p:person)-[:city_id]->(c:city) RETURN p.id, c.name"),
            [[Value::Integer(1), Value::Text("Delft".into())]]
        );
        db.execute("ALTER TABLE city RENAME TO town", &[]).unwrap();
        cypher("MATCH (c:town) DETACH DELETE c");
        db.execute("DROP TABLE person", &[]).unwrap();
    }
}

/// A declared table may have such a name.
#[test]
fn a_declared_table_is_renamed_to_the_name_of_a_pragma() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE NODE TABLE city(id INT64, PRIMARY KEY (id))")
        .unwrap();
    db.execute("ALTER TABLE city RENAME TO pragma_table_list", &[])
        .unwrap();
    db.cypher("CREATE (:pragma_table_list {id: 1})", &[])
        .unwrap();
    assert_eq!(
        db.cypher("MATCH (c:pragma_table_list) RETURN c.id", &[])
            .unwrap()
            .to_values(),
        [[Value::Integer(1)]]
    );
}

/// A vector index of a database in a file asks for its locking mode as it writes.
#[test]
fn a_vector_index_of_a_file_is_written_beside_a_table_named_as_a_pragma() {
    let dir = std::env::temp_dir().join(format!("humemdb-1380-pragma-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("p.db")).unwrap();
    db.execute("CREATE TABLE pragma_locking_mode(x)", &[])
        .unwrap();
    db.execute("CREATE TABLE z(id INTEGER PRIMARY KEY, e BLOB)", &[])
        .unwrap();
    db.execute(
        "CREATE VECTOR INDEX v ON z(e) WITH (metric = 'l2', dimensions = 2)",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO z VALUES (1, vector_from_json('[1,0]'))", &[])
        .unwrap();
    let rows = db
        .query(
            "SELECT id FROM z ORDER BY vector_distance(e, vector_from_json('[1,0]'), 'l2') LIMIT 1",
            &[],
        )
        .unwrap();
    assert_eq!(rows.to_values(), [[Value::Integer(1)]]);
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// No source of a crate reads a pragma as a table without `temp.`.
#[test]
fn every_pragma_read_names_the_temp_schema() {
    fn scan(dir: &Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                scan(&path, found);
                continue;
            }
            if path.extension().is_none_or(|e| e != "rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            for (n, line) in text.lines().enumerate() {
                // comments, and the callers' own statements that a test refuses
                if line.trim_start().starts_with("//") || line.contains("\"SELECT * FROM pragma_") {
                    continue;
                }
                for (at, _) in line.match_indices("pragma_") {
                    let before = &line[..at];
                    // not the end of a longer identifier, and not one of rusqlite or HumemDB
                    let part = before.ends_with(|c: char| c.is_alphanumeric() || c == '_');
                    let rest = &line[at + "pragma_".len()..];
                    let identifier = ["name", "value", "update", "query"]
                        .iter()
                        .any(|i| rest.starts_with(i));
                    // a prefix on its own, as in a search of the caller's text, names no pragma
                    let named = rest.starts_with(|c: char| c.is_ascii_lowercase());
                    if named && !part && !identifier && !before.ends_with("temp.") {
                        found.push(format!("{}:{}", path.display(), n + 1));
                    }
                }
            }
        }
    }
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut found = Vec::new();
    for name in [
        "humemdb",
        "humemdb-cypher",
        "humemdb-server",
        "humemdb-vector",
    ] {
        scan(&crates.join(name).join("src"), &mut found);
    }
    assert!(found.is_empty(), "write temp.pragma_...: {found:?}");
}
