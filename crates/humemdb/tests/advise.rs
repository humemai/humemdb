//! `advise` (#901): the index statements it returns run as they are, the plan then uses them, and
//! nothing is created by asking.

use humemdb::{Database, Value};

/// `(action, statement, why)` of each row.
fn advise(db: &Database, statement: &str) -> Vec<(String, String, String)> {
    let rows = db.advise(statement, &[]).unwrap();
    assert_eq!(rows.columns.as_ref(), ["action", "statement", "why"]);
    rows.to_values()
        .into_iter()
        .map(|r| {
            let text = |v: &Value| match v {
                Value::Text(t) => t.clone(),
                other => panic!("not text: {other:?}"),
            };
            (text(&r[0]), text(&r[1]), text(&r[2]))
        })
        .collect()
}

fn statements(db: &Database, statement: &str) -> Vec<String> {
    advise(db, statement).into_iter().map(|r| r.1).collect()
}

fn plan(db: &Database, sql: &str) -> String {
    let values = vec![Value::Null; sql.matches('?').count()];
    let rows = db
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), &values)
        .unwrap();
    format!("{:?}", rows.to_values())
}

fn events() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE event(id INTEGER PRIMARY KEY, kind TEXT, at INTEGER, doc TEXT);
         CREATE TABLE knows(src INTEGER, dst INTEGER);",
    )
    .unwrap();
    db
}

fn schema(db: &Database) -> Vec<Vec<Value>> {
    db.query("SELECT name, sql FROM sqlite_schema ORDER BY name", &[])
        .unwrap()
        .to_values()
}

/// The three rows of the table in the issue.
#[test]
fn a_json_field_with_no_index_with_one_and_written_another_way() {
    let db = events();
    let a = "SELECT id FROM event WHERE json_extract(doc, '$.user') = ?1";
    let b = "SELECT id FROM event WHERE doc ->> '$.user' = ?1";

    let before = schema(&db);
    let found = advise(&db, a);
    assert_eq!(schema(&db), before, "asking made something");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, "create index");
    assert_eq!(
        found[0].1,
        "CREATE INDEX IF NOT EXISTS event_user ON event (json_extract(doc, '$.user'))"
    );
    db.execute(&found[0].1, &[]).unwrap();
    assert!(plan(&db, a).contains("INDEX event_user (<expr>=?)"));
    assert_eq!(advise(&db, a), []);

    assert!(plan(&db, b).contains("SCAN event"));
    let found = advise(&db, b);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!((found[0].0.as_str(), found[0].1.as_str()), ("rewrite", a));
    assert!(plan(&db, &found[0].1).contains("INDEX event_user"));
}

#[test]
fn a_rewrite_keeps_the_table_name_of_the_statement() {
    let db = events();
    db.execute("CREATE INDEX u ON event((doc ->> '$.user'))", &[])
        .unwrap();
    assert_eq!(
        statements(
            &db,
            "SELECT e.id FROM event AS e WHERE json_extract(e.doc, '$.user') = 'u3'"
        ),
        ["SELECT e.id FROM event AS e WHERE e.doc ->> '$.user' = 'u3'"]
    );
}

#[test]
fn every_suggestion_runs_and_the_plan_then_uses_it() {
    for sql in [
        "SELECT id FROM event WHERE kind = ?",
        "SELECT id FROM event WHERE at > ?",
        "SELECT id FROM event WHERE kind = ? AND at BETWEEN ? AND ?",
        "SELECT doc FROM event WHERE kind = ? ORDER BY at DESC",
        "SELECT id FROM event WHERE lower(kind) = ?",
        "SELECT id FROM event AS e WHERE e.doc ->> '$.kind' IN ('a', 'b')",
        "SELECT e.doc FROM knows k JOIN event e ON e.id = k.dst WHERE k.src = ?",
        "WITH x AS (SELECT id FROM event WHERE kind = 'a') SELECT * FROM x",
        "SELECT id FROM knows WHERE src IN (SELECT id FROM event WHERE kind = ?)",
        "UPDATE event SET at = 0 WHERE kind = ?",
        "DELETE FROM event WHERE at < ?",
    ] {
        let sql = sql.replace("SELECT id FROM knows", "SELECT dst FROM knows");
        let db = events();
        let found = advise(&db, &sql);
        assert!(!found.is_empty(), "{sql}");
        for (action, create, why) in &found {
            assert_eq!(action, "create index", "{sql}: {why}");
            db.execute(create, &[]).unwrap();
            let name = create.split_whitespace().nth(5).unwrap();
            assert!(
                plan(&db, &sql).contains(&format!("INDEX {name}")),
                "{sql}: {create}"
            );
        }
        assert_eq!(statements(&db, &sql), [""; 0], "{sql}");
    }
}

#[test]
fn a_statement_that_is_served_or_that_no_index_helps_gives_none() {
    let db = events();
    db.execute("CREATE INDEX k ON event(kind, at)", &[])
        .unwrap();
    for sql in [
        "SELECT * FROM event",
        "SELECT * FROM event WHERE id = ?",
        "SELECT * FROM event WHERE id = ? AND at = ?",
        "SELECT * FROM event WHERE kind = ?",
        "SELECT * FROM event WHERE kind = ? AND at > ? ORDER BY at",
        "SELECT * FROM event WHERE kind <> ?",
        "SELECT * FROM event WHERE doc LIKE '%x%'",
        "INSERT INTO event(kind) VALUES (?)",
    ] {
        assert_eq!(statements(&db, sql), [""; 0], "{sql}");
    }
    assert!(db.advise("SELECT * FROM nothing", &[]).is_err());
}

#[test]
fn an_index_that_holds_part_of_the_filter_is_said() {
    let db = events();
    db.execute("CREATE INDEX k ON event(kind)", &[]).unwrap();
    let found = advise(&db, "SELECT * FROM event WHERE kind = ? AND at > ?");
    assert_eq!(
        found[0].1,
        "CREATE INDEX IF NOT EXISTS event_kind_at ON event (kind, at)"
    );
}

#[test]
fn cypher_on_declared_tables_and_in_a_transaction() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id), \
         dst INTEGER REFERENCES person(id), since INTEGER);",
    )
    .unwrap();
    let query = "MATCH (p:person {name: $name}) RETURN p.id";
    let found = advise(&db, query);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].1.contains("ON person (name)"), "{found:?}");
    db.transaction(|tx| {
        tx.execute(&found[0].1, &[])?;
        assert!(tx.advise(query, &[])?.to_values().is_empty());
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_property_of_the_open_graph() {
    let options = humemdb::Options::default().with_open_graph(true);
    let db = Database::open_in_memory_with(options).unwrap();
    db.cypher("CREATE (:City {name: 'a'})", &[]).unwrap();
    let query = "MATCH (c:City) WHERE c.name = 'a' RETURN c.name";
    let found = advise(&db, query);
    assert_eq!(found.len(), 1, "{found:?}");
    db.execute(&found[0].1, &[]).unwrap();
    assert_eq!(advise(&db, query), []);
}

/// A column of a flattened subquery is known to its own `SELECT` only.
#[test]
fn a_subquery_in_one_arm_is_not_seen_by_the_next() {
    let db = events();
    let sql = "SELECT x.kind FROM knows k, (SELECT id, kind FROM event) AS x WHERE x.id = k.dst \
               UNION SELECT kind FROM event WHERE kind = ?";
    assert!(
        statements(&db, sql)
            .iter()
            .any(|s| s.contains("event_kind"))
    );
}

#[test]
fn a_cypher_write_is_advised_for_its_lookup() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER)")
        .unwrap();
    for query in [
        "MATCH (p:person {name: $n}) SET p.age = 1",
        "MATCH (p:person {name: $n}) DELETE p",
    ] {
        let found = statements(&db, query);
        assert!(
            found.iter().any(|s| s.contains("(name)")),
            "{query}: {found:?}"
        );
    }
}

#[test]
fn a_quoted_label_is_not_a_path() {
    let db = events();
    db.execute("CREATE INDEX p ON event(doc ->> '$.a.b')", &[])
        .unwrap();
    let found = advise(
        &db,
        "SELECT id FROM event WHERE json_extract(doc, '$.\"a.b\"') = ?",
    );
    assert!(found.iter().all(|f| f.0 == "create index"), "{found:?}");
}

#[test]
fn a_rewrite_changes_the_filter_alone_and_keeps_its_meaning() {
    let db = events();
    db.execute("CREATE INDEX u ON event(doc ->> '$.u')", &[])
        .unwrap();
    assert_eq!(
        statements(
            &db,
            "SELECT json_extract(doc, '$.u') FROM event WHERE json_extract(doc, '$.u') = ?"
        ),
        ["SELECT json_extract(doc, '$.u') FROM event WHERE doc ->> '$.u' = ?"]
    );
    assert_eq!(
        statements(
            &db,
            "SELECT id FROM event WHERE json_extract(doc, '$.u') >= ? \
                         AND json_extract(doc, '$.u') < ?"
        ),
        ["SELECT id FROM event WHERE doc ->> '$.u' >= ? AND doc ->> '$.u' < ?"]
    );
    assert_eq!(
        statements(
            &db,
            "SELECT id FROM event WHERE 'x' || json_extract(doc, '$.u') = kind \
                         AND json_extract(doc, '$.u') = ?"
        ),
        [
            "SELECT id FROM event WHERE 'x' || json_extract(doc, '$.u') = kind \
          AND doc ->> '$.u' = ?"
        ]
    );
}

#[test]
fn an_index_in_another_order_does_not_serve() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE u(id INTEGER PRIMARY KEY, email TEXT);
         CREATE UNIQUE INDEX e ON u(email COLLATE NOCASE);",
    )
    .unwrap();
    let found = statements(&db, "SELECT * FROM u WHERE email = ?");
    assert_eq!(found.len(), 1, "{found:?}");
}

#[test]
fn temporary_tables_and_pgvector_text() {
    let db = events();
    db.execute("CREATE TEMP TABLE event(id INTEGER, kind TEXT)", &[])
        .unwrap();
    assert_eq!(
        statements(&db, "SELECT * FROM temp.event WHERE kind = ?").len(),
        1
    );
    assert_eq!(
        statements(&db, "SELECT * FROM main.knows WHERE src = ?").len(),
        1
    );
    let sql = "WITH c AS (SELECT * FROM knows WHERE src = ?) SELECT * FROM c \
               ORDER BY dst <=> ?";
    assert_eq!(statements(&db, sql).len(), 1);
}

/// The filter of a nearest-rows search, in Cypher and in SQL, reads the whole table without an index of its column.
#[test]
fn the_filter_of_a_vector_search() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, owner TEXT, embedding BLOB);
         CREATE VECTOR INDEX memory_v ON memory(embedding) WITH (metric = 'cosine', dimensions = 4)",
    )
    .unwrap();
    let cypher = "MATCH (m:memory) SEARCH m IN (VECTOR INDEX memory_v FOR $q WHERE m.owner = 'ada' LIMIT 3) RETURN m.id";
    let sql = "SELECT id FROM memory WHERE owner = 'ada' ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3";
    for statement in [cypher, sql] {
        let found = statements(&db, statement);
        assert_eq!(found.len(), 1, "{statement}: {found:?}");
        assert!(found[0].contains("owner"), "{statement}: {found:?}");
    }
}

#[test]
fn an_expression_that_starts_and_ends_with_a_parenthesis() {
    let db = events();
    let sql = "SELECT id FROM event WHERE (at + 1) * (id + 1) = ?";
    assert_eq!(statements(&db, sql).len(), 1);
}

#[test]
fn two_properties_of_the_open_graph() {
    let options = humemdb::Options::default().with_open_graph(true);
    let db = Database::open_in_memory_with(options).unwrap();
    db.cypher("CREATE (:City {name: 'a', code: 'x'})", &[])
        .unwrap();
    let query = "MATCH (c:City) WHERE c.name = 'a' AND c.code = 'x' RETURN c.name";
    let found = advise(&db, query);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(!found[0].2.contains("code"), "{found:?}");
    db.execute(&found[0].1, &[]).unwrap();
    assert_eq!(advise(&db, query), []);
}

/// `events()` with an index, and what `advise` says of a statement that it serves or not.
fn with(index: &str) -> Database {
    let db = events();
    db.execute_batch(index).unwrap();
    db
}

#[test]
fn p01_a_schema_before_the_table() {
    let db = with("CREATE INDEX k ON event(at, kind)");
    let sql = "SELECT * FROM main.event WHERE kind = ? AND at = ?";
    assert_eq!(statements(&db, sql), [""; 0]);
    let db = events();
    let found = statements(&db, "SELECT * FROM main.event WHERE main.event.kind = ?");
    assert_eq!(
        found,
        ["CREATE INDEX IF NOT EXISTS event_kind ON event (kind)"]
    );
}

#[test]
fn p02_subqueries_and_ctes_anywhere() {
    for sql in [
        "SELECT id FROM event e WHERE NOT EXISTS (SELECT 1 FROM knows k WHERE k.dst = e.id)",
        "SELECT id FROM event WHERE id NOT IN (SELECT src FROM knows WHERE dst = ?)",
        "SELECT (SELECT count(*) FROM knows WHERE dst = e.id) FROM event e",
        "UPDATE event SET at = (SELECT count(*) FROM knows WHERE dst = event.id)",
        "WITH x AS (SELECT src FROM knows WHERE dst = ?) UPDATE event SET at = 0 \
         WHERE id IN x",
        "WITH x AS (SELECT src FROM knows WHERE dst = ?) DELETE FROM event WHERE id IN x",
    ] {
        let found = statements(&events(), sql);
        assert!(
            found.iter().any(|s| s.contains("ON knows (dst")),
            "{sql}: {found:?}"
        );
    }
}

#[test]
fn p03_a_unique_column_that_many_rows_may_match() {
    let db = with("CREATE UNIQUE INDEX u ON event(doc)");
    for sql in [
        "SELECT * FROM event WHERE doc IS NULL AND kind = ?",
        "SELECT * FROM event WHERE doc IN (?, ?, ?) AND kind = ?",
    ] {
        let found = statements(&db, sql);
        assert!(found.iter().any(|s| s.contains("kind")), "{sql}: {found:?}");
    }
}

#[test]
fn p04_a_sort_of_the_last_terms_is_a_sort() {
    let db = events();
    let sql = "SELECT * FROM event WHERE at > ? ORDER BY at, kind";
    assert_eq!(
        statements(&db, sql),
        ["CREATE INDEX IF NOT EXISTS event_at_kind ON event (at, kind)"]
    );
}

#[test]
fn p05_an_order_in_other_directions() {
    let db = with("CREATE INDEX k ON event(kind, at, doc)");
    let sql = "SELECT * FROM event WHERE kind = ? ORDER BY at DESC, doc";
    let found = statements(&db, sql);
    assert_eq!(found.len(), 1, "{found:?}");
    db.execute(&found[0], &[]).unwrap();
    assert!(!plan(&db, sql).contains("TEMP B-TREE"));
    assert_eq!(statements(&db, sql), [""; 0]);
    let both = "SELECT * FROM event WHERE kind = ? ORDER BY at DESC, doc DESC";
    assert_eq!(statements(&db, both), [""; 0]);
}

#[test]
fn p06_an_attached_database_is_named() {
    let db = events();
    db.execute_batch("ATTACH ':memory:' AS other; CREATE TABLE other.t(x)")
        .unwrap();
    let e = db
        .advise("SELECT * FROM other.t WHERE x = ?", &[])
        .unwrap_err();
    assert!(e.to_string().contains("attached database"), "{e}");
}

#[test]
fn p07_joins_by_using_and_natural() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE a(k INTEGER, x); CREATE TABLE b(k INTEGER, y)")
        .unwrap();
    for sql in [
        "SELECT * FROM a JOIN b USING (k) WHERE a.x = ?",
        "SELECT * FROM a NATURAL JOIN b WHERE a.x = ?",
    ] {
        let found = statements(&db, sql);
        assert!(
            found.iter().any(|s| s.contains("ON b (k)")),
            "{sql}: {found:?}"
        );
    }
}

#[test]
fn p08_a_renamed_column_of_a_subquery() {
    let found = statements(
        &events(),
        "SELECT x FROM (SELECT kind AS x FROM event) WHERE x = ?",
    );
    assert_eq!(
        found,
        ["CREATE INDEX IF NOT EXISTS event_kind ON event (kind)"]
    );
}

#[test]
fn p09_one_table_read_twice() {
    let db = with("CREATE INDEX k ON event(at, kind)");
    let sql = "SELECT id FROM event UNION ALL SELECT id FROM event WHERE kind = ? AND at = ?";
    assert_eq!(statements(&db, sql), [""; 0]);
}

#[test]
fn p10_the_tables_of_a_cypher_write_are_left_alone() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TEMP TABLE humemdb_held(c INTEGER); CREATE TABLE n(k INTEGER)")
        .unwrap();
    let sql = "SELECT * FROM n, humemdb_held AS h WHERE h.c = n.k AND n.k = ?";
    let found = statements(&db, sql);
    assert!(
        !found.iter().any(|s| s.contains("ON humemdb_held")),
        "{found:?}"
    );
}

#[test]
fn a_main_table_under_a_temporary_table_of_the_same_name() {
    let db = events();
    db.execute("CREATE TEMP TABLE event(id INTEGER, kind TEXT)", &[])
        .unwrap();
    let q = "SELECT * FROM main.event WHERE kind = ?1";
    let found = statements(&db, q);
    assert_eq!(found.len(), 1, "{found:?}");
    db.execute(&found[0], &[]).unwrap();
    assert!(plan(&db, q).contains("INDEX event_kind"));
    assert_eq!(advise(&db, q), []);
}

#[test]
fn a_subquery_in_any_clause_is_looked_at() {
    let db = events();
    let sub = "(SELECT id FROM event WHERE kind = ?1)";
    for q in [
        format!("INSERT INTO knows(src) VALUES ({sub})"),
        format!("VALUES ({sub})"),
        format!("SELECT count(*) FROM knows GROUP BY src HAVING count(*) > {sub}"),
        format!("SELECT count(*) FROM knows GROUP BY dst + {sub}"),
        format!("SELECT src FROM knows ORDER BY {sub}"),
        format!("SELECT src FROM knows LIMIT {sub}"),
        format!("SELECT src FROM knows LIMIT 1 OFFSET {sub}"),
    ] {
        assert_eq!(
            statements(&db, &q),
            ["CREATE INDEX IF NOT EXISTS event_kind ON event (kind)"],
            "{q}"
        );
    }
}

#[test]
fn sql_that_starts_with_explain_create_or_pragma_is_read_as_sql() {
    let db = events();
    let select = "SELECT id FROM event WHERE kind = ?1";
    for q in [
        format!("EXPLAIN {select}"),
        format!("explain query plan {select}"),
        "CREATE TABLE picked AS SELECT id FROM event WHERE kind = 'a'".to_owned(),
    ] {
        assert_eq!(
            statements(&db, &q),
            ["CREATE INDEX IF NOT EXISTS event_kind ON event (kind)"],
            "{q}"
        );
    }
    assert_eq!(advise(&db, "CREATE INDEX i ON event(at)"), []);
    assert_eq!(advise(&db, "PRAGMA table_info(event)"), []);
    assert_eq!(advise(&db, "EXPLAIN PRAGMA table_info(event)"), []);
}

#[test]
fn an_indexed_json_field_filtered_through_a_subquery_is_rewritten() {
    let db = events();
    db.execute("CREATE INDEX a ON event((doc ->> '$.a'))", &[])
        .unwrap();
    for q in [
        "SELECT x FROM (SELECT json_extract(doc, '$.a') AS x FROM event) WHERE x = ?1",
        "SELECT * FROM (SELECT id, doc FROM event) AS s WHERE json_extract(s.doc, '$.a') = ?1",
    ] {
        let found = advise(&db, q);
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].0, "rewrite", "{found:?}");
        assert!(plan(&db, &found[0].1).contains("INDEX a"), "{found:?}");
    }
}
