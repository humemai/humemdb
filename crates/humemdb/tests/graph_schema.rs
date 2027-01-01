//! The graph schema in graph terms (#511): `CREATE NODE TABLE`, `CREATE REL TABLE`, `ALTER
//! TABLE`, and the Neo4j constraints compile to the tables, their foreign keys, the traversal
//! indexes of #510, and the record of the mapping, in one transaction.

use humemdb::{Database, Error, Mapping, Options, Value};
use humemdb_cypher::mapping::{NodeSource, Property, ValueType};

fn db() -> Database {
    Database::open_in_memory().unwrap()
}

const SCHEMA: &str = "
CREATE NODE TABLE person(id INT64, name STRING, born DATE, PRIMARY KEY (id));
CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id));
CREATE REL TABLE lives_in(FROM person TO city, since INT64);
CREATE REL TABLE knows(FROM person TO person);
";

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[]).unwrap().to_values()
}

fn texts(db: &Database, sql: &str) -> Vec<String> {
    rows(db, sql)
        .into_iter()
        .map(|mut r| match r.remove(0) {
            Value::Text(t) => t,
            other => format!("{other:?}"),
        })
        .collect()
}

fn sql_of(db: &Database, table: &str) -> String {
    texts(
        db,
        &format!("SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = '{table}'"),
    )
    .remove(0)
}

fn plan(db: &Database, sql: &str) -> String {
    rows(db, &format!("EXPLAIN QUERY PLAN {sql}"))
        .into_iter()
        .map(|r| match &r[3] {
            Value::Text(t) => t.clone(),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

fn cypher_error(db: &Database, q: &str) -> String {
    db.cypher(q, &[]).unwrap_err().to_string()
}

fn indexes(db: &Database, table: &str) -> Vec<String> {
    texts(
        db,
        &format!("SELECT name FROM pragma_index_list('{table}') WHERE origin = 'c' ORDER BY name"),
    )
}

fn count(db: &Database, sql: &str) -> i64 {
    match rows(db, sql)[0][0] {
        Value::Integer(i) => i,
        ref other => panic!("{other:?}"),
    }
}

/// The declarations of the graph as the record holds them, one element for each table.
fn declarations(db: &Database) -> String {
    texts(
        db,
        "SELECT sql FROM humemdb_objects WHERE kind = 'GRAPH TABLE' ORDER BY name",
    )
    .join("; ")
}

fn schema_dump(db: &Database) -> Vec<String> {
    texts(
        db,
        "SELECT coalesce(sql, name) FROM sqlite_schema ORDER BY name",
    )
}

#[test]
fn a_script_of_graph_statements_makes_tables_keys_indexes_and_the_mapping() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    // the tables, as a graph user would never read them: the key is the rowid alias
    assert!(sql_of(&db, "person").contains("\"id\" INTEGER NOT NULL"));
    assert!(sql_of(&db, "person").contains("PRIMARY KEY (\"id\")"));
    assert!(sql_of(&db, "person").contains("\"born\" TEXT"));
    // foreign keys of a relationship table reference the keys of its node tables
    let fks = rows(
        &db,
        "SELECT \"from\", \"table\", \"to\" FROM pragma_foreign_key_list('lives_in') ORDER BY \"from\"",
    );
    assert_eq!(
        fks,
        [
            vec![
                Value::Text("dst".into()),
                Value::Text("city".into()),
                Value::Text("id".into())
            ],
            vec![
                Value::Text("src".into()),
                Value::Text("person".into()),
                Value::Text("id".into())
            ],
        ]
    );
    // the mapping includes the labels and the types, and a write and a read go through it
    db.cypher(
        "CREATE (:person {id: 1, name: 'Ada', born: date('1815-12-10')})",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:city {id: 1, name: 'Delft'})", &[])
        .unwrap();
    db.cypher(
        "MATCH (p:person {id: 1}), (c:city {id: 1}) CREATE (p)-[:lives_in {since: 2020}]->(c)",
        &[],
    )
    .unwrap();
    let r = db
        .cypher(
            "MATCH (p:person)-[l:lives_in]->(c:city) RETURN p.name AS p, c.name AS c, l.since AS s",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        r,
        [vec![
            Value::Text("Ada".into()),
            Value::Text("Delft".into()),
            Value::Integer(2020)
        ]]
    );
    let born = db
        .cypher("MATCH (p:person) RETURN p.born AS b", &[])
        .unwrap();
    assert_eq!(born.to_values(), [vec![Value::Text("1815-12-10".into())]]);
    // the record declares every label and type
    let graph = declarations(&db);
    for want in [
        "person KEY",
        "city KEY",
        "lives_in KEY",
        "knows KEY",
        "CAST(born AS DATE) AS born",
    ] {
        assert!(graph.contains(want), "{want}: {graph}");
    }
}

#[test]
fn a_relationship_is_indexed_both_ways_and_the_indexes_are_recorded() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    for (table, column) in [
        ("lives_in", "src"),
        ("lives_in", "dst"),
        ("knows", "src"),
        ("knows", "dst"),
    ] {
        let p = plan(&db, &format!("SELECT * FROM {table} WHERE {column} = 1"));
        assert!(
            p.contains("SEARCH") && p.contains("humemdb_traversal_") && !p.contains("SCAN"),
            "{table}.{column}: {p}"
        );
    }
    let recorded = texts(
        &db,
        "SELECT tbl || ':' || object FROM humemdb_objects WHERE kind = 'TRAVERSAL' ORDER BY object",
    );
    assert_eq!(recorded.len(), 4, "{recorded:?}");
    // a relationship type is a table of its own with an identity for each edge: parallel edges
    db.cypher(
        "CREATE (:person {id: 1, name: 'A'}), (:person {id: 2, name: 'B'})",
        &[],
    )
    .unwrap();
    for _ in 0..2 {
        db.cypher(
            "MATCH (a:person {id: 1}), (b:person {id: 2}) CREATE (a)-[:knows]->(b)",
            &[],
        )
        .unwrap();
    }
    assert_eq!(count(&db, "SELECT count(*) FROM knows"), 2);
}

#[test]
fn every_type_has_a_sqlite_column_and_a_property_type() {
    let db = db();
    db.execute_batch(
        "CREATE NODE TABLE t(id SERIAL PRIMARY KEY, a INT32, b DOUBLE, c STRING, d BOOL, e DATE, \
         f TIMESTAMP, g TIMESTAMPTZ, h BLOB, i INT64 DEFAULT 7, j STRING DEFAULT 'x' NOT NULL);",
    )
    .unwrap();
    let sql = sql_of(&db, "t");
    for want in [
        "\"id\" INTEGER NOT NULL",
        "\"a\" INTEGER",
        "\"b\" REAL",
        "\"c\" TEXT",
        "\"d\" BOOLEAN",
        "\"e\" TEXT",
        "\"h\" BLOB",
        "\"i\" INTEGER DEFAULT 7",
        "\"j\" TEXT NOT NULL DEFAULT 'x'",
    ] {
        assert!(sql.contains(want), "{want}: {sql}");
    }
    let graph = declarations(&db);
    for want in [
        "CAST(e AS DATE) AS e",
        "CAST(f AS TIMESTAMP) AS f",
        "CAST(g AS TIMESTAMP WITH TIME ZONE) AS g",
    ] {
        assert!(graph.contains(want), "{want}: {graph}");
    }
    db.cypher("CREATE (:t {a: 1})", &[]).unwrap();
    let r = db
        .cypher("MATCH (n:t) RETURN n.i AS i, n.j AS j", &[])
        .unwrap()
        .to_values();
    assert_eq!(r, [vec![Value::Integer(7), Value::Text("x".into())]]);
}

#[test]
fn a_composite_key_and_an_if_not_exists_are_built() {
    let db = db();
    db.execute_batch(
        "CREATE NODE TABLE IF NOT EXISTS pair(a INT64, b STRING, v INT64, PRIMARY KEY (a, b));\
         CREATE NODE TABLE IF NOT EXISTS pair(a INT64, b STRING, v INT64, PRIMARY KEY (a, b));\
         CREATE REL TABLE link(FROM pair TO pair);",
    )
    .unwrap();
    let fks = rows(
        &db,
        "SELECT \"from\", \"to\" FROM pragma_foreign_key_list('link') ORDER BY id, seq",
    );
    assert_eq!(fks.len(), 4, "{fks:?}");
    let columns = texts(
        &db,
        "SELECT name FROM pragma_table_info('link') ORDER BY cid",
    );
    assert_eq!(columns, ["humemdb_id", "src_a", "src_b", "dst_a", "dst_b"]);
    db.cypher(
        "CREATE (:pair {a: 1, b: 'x', v: 1}), (:pair {a: 2, b: 'y', v: 2})",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO link(src_a, src_b, dst_a, dst_b) VALUES (1, 'x', 2, 'y')",
        &[],
    )
    .unwrap();
    let linked = db
        .cypher(
            "MATCH (p:pair)-[:link]->(q:pair) RETURN p.a AS a, q.b AS b",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(linked, [vec![Value::Integer(1), Value::Text("y".into())]]);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM link WHERE src_a = 1 AND dst_b = 'y'"
        ),
        1
    );
    for column in ["src_a", "dst_a"] {
        let p = plan(&db, &format!("SELECT * FROM link WHERE {column} = 1"));
        assert!(p.contains("INDEX") && !p.contains("SCAN"), "{p}");
    }
    // the second IF NOT EXISTS changed nothing, the plain second statement is refused
    let e = db
        .execute_batch("CREATE NODE TABLE pair(a INT64, PRIMARY KEY (a))")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("declared already") && e.contains("ALTER TABLE pair"),
        "{e}"
    );
}

#[test]
fn alter_table_adds_drops_and_renames_a_property_and_keeps_the_mapping() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher("CREATE (:person {id: 1, name: 'Ada'})", &[])
        .unwrap();
    db.cypher("ALTER TABLE person ADD age INT64 DEFAULT 40", &[])
        .unwrap();
    db.cypher("ALTER TABLE person ADD joined DATE", &[])
        .unwrap();
    let r = db
        .cypher("MATCH (p:person) RETURN p.age AS a", &[])
        .unwrap()
        .to_values();
    assert_eq!(r, [vec![Value::Integer(40)]]);
    assert!(declarations(&db).contains("CAST(joined AS DATE) AS joined"));
    db.cypher("ALTER TABLE person RENAME age TO years", &[])
        .unwrap();
    let r = db
        .cypher("MATCH (p:person) RETURN p.years AS a", &[])
        .unwrap()
        .to_values();
    assert_eq!(r, [vec![Value::Integer(40)]]);
    db.cypher("ALTER TABLE person DROP years", &[]).unwrap();
    let r = db
        .cypher("MATCH (p:person) RETURN p.years AS a", &[])
        .unwrap();
    assert!(
        !r.notices.is_empty(),
        "the property is gone: {:?}",
        r.notices
    );
    // a relationship table takes the same
    db.cypher("ALTER TABLE lives_in ADD note STRING", &[])
        .unwrap();
    db.cypher("ALTER TABLE lives_in RENAME note TO remark", &[])
        .unwrap();
    assert!(declarations(&db).contains("remark"));
    // SQL entry points take the graph form for a declared table, and SQLite's own form too
    db.execute("ALTER TABLE person ADD COLUMN nick TEXT", &[])
        .unwrap();
    db.execute("ALTER TABLE person DROP nick", &[]).unwrap();
    // the key and the ends cannot be dropped or renamed
    for q in [
        "ALTER TABLE person DROP id",
        "ALTER TABLE person RENAME id TO pid",
        "ALTER TABLE lives_in DROP src",
        "ALTER TABLE lives_in ADD src INT64",
        "ALTER TABLE person ADD humemdb_x INT64",
        "ALTER TABLE nothing ADD x INT64",
    ] {
        let before = schema_dump(&db);
        assert!(db.cypher(q, &[]).is_err(), "{q}");
        assert_eq!(schema_dump(&db), before, "{q}");
    }
}

#[test]
fn drop_table_forgets_the_label_its_indexes_and_its_record() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    let e = cypher_error(&db, "DROP TABLE person");
    assert!(
        e.contains("is an end of") && e.contains("DROP TABLE lives_in"),
        "{e}"
    );
    db.cypher("DROP TABLE lives_in", &[]).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE tbl = 'lives_in'"
        ),
        0
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE tbl_name = 'lives_in'"
        ),
        0
    );
    db.cypher("DROP TABLE knows", &[]).unwrap();
    db.execute("DROP TABLE person", &[]).unwrap();
    db.cypher("DROP TABLE IF EXISTS person", &[]).unwrap();
    let r = db.cypher("MATCH (p:person) RETURN p", &[]).unwrap();
    assert!(r.to_values().is_empty() && !r.notices.is_empty());
}

#[test]
fn a_failed_statement_leaves_nothing_and_a_script_is_one_transaction() {
    let db = db();
    let before = schema_dump(&db);
    // the third statement ends at a label that was never declared: the first two are gone too
    let e = db
        .execute_batch(
            "CREATE NODE TABLE a(id INT64, PRIMARY KEY (id));\
             CREATE NODE TABLE b(id INT64, PRIMARY KEY (id));\
             CREATE REL TABLE r(FROM a TO c);",
        )
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("the node label c has no table") && e.contains("CREATE NODE TABLE c"),
        "{e}"
    );
    assert_eq!(schema_dump(&db), before);
    // in a transaction block, a rollback takes the tables, the indexes and the record
    let out: Result<(), Error> = db.transaction(|tx| {
        tx.cypher("CREATE NODE TABLE a(id INT64, PRIMARY KEY (id))", &[])?;
        tx.cypher("CREATE REL TABLE r(FROM a TO a, w INT64)", &[])?;
        assert_eq!(
            tx.query(
                "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE'",
                &[]
            )?
            .to_values()[0][0],
            Value::Integer(2)
        );
        Err(Error::Misuse("stop".into()))
    });
    assert!(out.is_err());
    assert_eq!(schema_dump(&db), before);
    // a failed statement inside a block leaves the block and its earlier statements in place
    db.transaction(|tx| {
        tx.cypher("CREATE NODE TABLE a(id INT64, PRIMARY KEY (id))", &[])?;
        assert!(tx.cypher("CREATE REL TABLE r(FROM a TO zzz)", &[]).is_err());
        tx.cypher("CREATE REL TABLE r(FROM a TO a)", &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE'"
        ),
        2
    );
}

#[test]
fn refusals_name_the_fix() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    for (q, want) in [
        ("CREATE NODE TABLE x(id UUID, PRIMARY KEY (id))", "INT64"),
        (
            "CREATE NODE TABLE x(id INT64, tags DATE[], PRIMARY KEY (id))",
            "not built",
        ),
        (
            "CREATE NODE TABLE x(id INT64, name STRING)",
            "needs a primary key",
        ),
        (
            "CREATE NODE TABLE x(id INT64, PRIMARY KEY (nope))",
            "not a column",
        ),
        (
            "CREATE NODE TABLE humemdb_x(id INT64, PRIMARY KEY (id))",
            "not allowed",
        ),
        (
            "CREATE NODE TABLE person(id INT64, PRIMARY KEY (id))",
            "declared already",
        ),
        (
            "CREATE REL TABLE r(FROM person TO city, FROM person TO person)",
            "one relationship table per pair",
        ),
        (
            "CREATE REL TABLE r(FROM person TO city, MANY_ONE)",
            "multiplicity",
        ),
        (
            "CREATE REL TABLE r(FROM person TO nowhere)",
            "CREATE NODE TABLE nowhere",
        ),
        (
            "CREATE REL TABLE r(FROM person TO city, src INT64)",
            "src and dst",
        ),
        ("CREATE REL TABLE r(w INT64)", "names its two ends"),
        (
            "CREATE REL TABLE person(FROM city TO city)",
            "declared already",
        ),
    ] {
        let before = schema_dump(&db);
        let e = cypher_error(&db, q);
        assert!(e.contains(want), "{q}: {e}");
        assert_eq!(schema_dump(&db), before, "{q}");
    }
    // a table of the user is SQL, and its label maps already
    db.execute("CREATE TABLE plain(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    let e = cypher_error(&db, "CREATE NODE TABLE plain(id INT64, PRIMARY KEY (id))");
    assert!(e.contains("HumemDB did not declare it"), "{e}");
    let e = cypher_error(&db, "ALTER TABLE plain ADD x INT64");
    assert!(e.contains("conn.execute"), "{e}");
}

// ---- Neo4j constraints -------------------------------------------------------------------

#[test]
fn a_key_that_leaves_its_column_untyped_says_so_and_a_typed_one_does_not() {
    let db = db();
    let r = db
        .cypher(
            "CREATE CONSTRAINT FOR (p:Person) REQUIRE (p.country, p.name) IS NODE KEY",
            &[],
        )
        .unwrap();
    assert_eq!(r.notices.len(), 2, "{:?}", r.notices);
    for (n, p) in r.notices.iter().zip(["country", "name"]) {
        assert!(
            n.contains(&format!("the property {p} of Person has no type"))
                && n.contains(&format!("REQUIRE n.{p} IS :: <TYPE>")),
            "{n}"
        );
    }
    let r = db
        .cypher(
            "CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS UNIQUE",
            &[],
        )
        .unwrap();
    assert_eq!(r.notices.len(), 1, "{:?}", r.notices);
    assert!(
        r.notices[0].contains("the property email of User"),
        "{:?}",
        r.notices
    );
    // names that need quoting are quoted as the parser reads them, so the hint can be pasted
    let r = db
        .cypher(
            "CREATE CONSTRAINT FOR (m:`My Label`) REQUIRE m.`first``name` IS UNIQUE",
            &[],
        )
        .unwrap();
    assert_eq!(r.notices.len(), 1, "{:?}", r.notices);
    assert!(
        r.notices[0].contains("the property `first``name` of `My Label` has no type")
            && r.notices[0].contains("FOR (n:`My Label`) REQUIRE n.`first``name` IS :: <TYPE>"),
        "{:?}",
        r.notices
    );
    // the type constraint that follows is the fix: it says nothing, and neither does a key on
    // a column that has a type already
    let r = db
        .cypher(
            "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.age IS :: INTEGER",
            &[],
        )
        .unwrap();
    assert!(r.notices.is_empty(), "{:?}", r.notices);
    let r = db
        .cypher(
            "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.age IS UNIQUE",
            &[],
        )
        .unwrap();
    assert!(r.notices.is_empty(), "{:?}", r.notices);
}

#[test]
fn a_node_key_on_an_undeclared_label_is_the_primary_key() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.id IS NODE KEY",
        &[],
    )
    .unwrap();
    let sql = sql_of(&db, "Person");
    assert!(
        sql.contains("PRIMARY KEY (\"id\")") && !sql.contains("humemdb_id"),
        "{sql}"
    );
    assert!(sql.contains("\"id\" NOT NULL"), "{sql}");
    db.cypher(
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.age IS :: INTEGER",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.name IS NOT NULL",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.id IS :: INTEGER",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:Person {id: 1, age: 36, name: 'Ada'})", &[])
        .unwrap();
    let r = db
        .cypher("MATCH (p:Person) RETURN p.id AS id, p.age AS age", &[])
        .unwrap()
        .to_values();
    assert_eq!(r, [vec![Value::Integer(1), Value::Integer(36)]]);
    // the key is enforced, and NOT NULL too
    assert!(
        db.cypher("CREATE (:Person {id: 1, age: 1, name: 'dup'})", &[])
            .is_err()
    );
    assert!(db.cypher("CREATE (:Person {id: 2, age: 1})", &[]).is_err());
    // a composite key is one primary key
    db.cypher(
        "CREATE CONSTRAINT FOR (c:City) REQUIRE (c.country, c.name) IS NODE KEY",
        &[],
    )
    .unwrap();
    assert!(sql_of(&db, "City").contains("PRIMARY KEY (\"country\", \"name\")"));
}

#[test]
fn a_uniqueness_constraint_on_an_undeclared_label_allows_null_and_gets_a_made_key() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS UNIQUE",
        &[],
    )
    .unwrap();
    let sql = sql_of(&db, "User");
    assert!(
        sql.contains("\"humemdb_id\" INTEGER") && sql.contains("PRIMARY KEY (\"humemdb_id\")"),
        "{sql}"
    );
    assert!(!sql.contains("\"email\" NOT NULL"), "{sql}");
    assert_eq!(indexes(&db, "User").len(), 1, "{:?}", indexes(&db, "User"));
    db.cypher("CREATE (:User {email: 'a@x'}), (:User {email: 'b@x'}), (:User {name: 'none'}), (:User {name: 'none2'})", &[]).ok();
    // a missing value repeats, a value does not
    db.execute(
        "INSERT INTO \"User\"(email) VALUES (NULL), (NULL), ('c@x')",
        &[],
    )
    .unwrap();
    assert!(
        db.execute("INSERT INTO \"User\"(email) VALUES ('c@x')", &[])
            .is_err()
    );
    // a lookup by the property uses the index
    let p = plan(&db, "SELECT * FROM \"User\" WHERE email = 'a'");
    assert!(p.contains("INDEX") && !p.contains("SCAN"), "{p}");
    // the property is a property, the made key is not
    let r = db.cypher("MATCH (u:User {email: 'a@x'}) RETURN u.email AS e", &[]);
    assert!(r.is_ok());
    let graph = declarations(&db);
    assert!(
        graph.contains("KEY (humemdb_id) PROPERTIES (email)"),
        "{graph}"
    );
    // the constraint is a Cypher constraint: DROP CONSTRAINT works on it
    let name = texts(
        &db,
        "SELECT name FROM humemdb_objects WHERE kind = 'UNIQUENESS'",
    )
    .remove(0);
    db.cypher(&format!("DROP CONSTRAINT {name}"), &[]).unwrap();
    assert!(indexes(&db, "User").is_empty());
}

#[test]
fn not_null_on_an_undeclared_label_is_not_null() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (a:Account) REQUIRE a.owner IS NOT NULL",
        &[],
    )
    .unwrap();
    assert!(sql_of(&db, "Account").contains("\"owner\" NOT NULL"));
    assert!(
        db.execute("INSERT INTO \"Account\"(owner) VALUES (NULL)", &[])
            .is_err()
    );
}

#[test]
fn a_later_node_key_names_the_key_of_an_empty_table_and_is_refused_with_rows() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.id IS NODE KEY",
        &[],
    )
    .unwrap();
    let sql = sql_of(&db, "User");
    assert!(
        sql.contains("PRIMARY KEY (\"id\")") && !sql.contains("humemdb_id"),
        "{sql}"
    );
    // the uniqueness constraint came with the table made again
    assert_eq!(indexes(&db, "User").len(), 1, "{:?}", indexes(&db, "User"));
    assert!(
        db.execute(
            "INSERT INTO \"User\"(id, email) VALUES (1, 'a'), (2, 'a')",
            &[]
        )
        .is_err()
    );
    // with rows, the same change cannot be done safely: refused, nothing changed
    let db = self::db();
    db.cypher(
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:User {email: 'a@x'})", &[]).unwrap();
    let before = schema_dump(&db);
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.id IS NODE KEY",
    );
    assert!(
        e.contains("it holds rows")
            && e.contains("INSERT ... SELECT")
            && e.contains("CREATE NODE TABLE"),
        "{e}"
    );
    assert_eq!(schema_dump(&db), before);
    assert_eq!(count(&db, "SELECT count(*) FROM \"User\""), 1);
    // NOT NULL on a column that exists nullable: the same rule
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS NOT NULL",
    );
    assert!(e.contains("it holds rows"), "{e}");
}

#[test]
fn create_node_table_completes_a_table_that_constraints_made() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.age IS :: INTEGER",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE NODE TABLE person(id INT64, email STRING, age INT64, name STRING, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    let sql = sql_of(&db, "person");
    assert!(
        sql.contains("PRIMARY KEY (\"id\")")
            && !sql.contains("humemdb_id")
            && sql.contains("\"name\" TEXT"),
        "{sql}"
    );
    // it is declared now: an unknown property is refused with the ALTER TABLE
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.nick IS UNIQUE",
    );
    assert!(e.contains("ALTER TABLE person ADD nick"), "{e}");
    // a type that disagrees is refused
    let db2 = self::db();
    db2.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.age IS :: INTEGER",
        &[],
    )
    .unwrap();
    let before = schema_dump(&db2);
    let e = cypher_error(
        &db2,
        "CREATE NODE TABLE person(id INT64, age STRING, PRIMARY KEY (id))",
    );
    assert!(
        e.contains("nothing is changed") && e.contains("ALTER TABLE person ADD"),
        "{e}"
    );
    assert_eq!(schema_dump(&db2), before);
}

#[test]
fn constraints_on_a_declared_label_key_it_by_a_unique_index_and_check_its_types() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    // a key on a declared label with another key is a unique index
    db.cypher("ALTER TABLE person ADD email STRING", &[])
        .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.email IS NODE KEY",
        &[],
    )
    .unwrap();
    assert_eq!(indexes(&db, "person").len(), 1);
    // the key already: nothing to do
    let before = schema_dump(&db);
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.id IS NODE KEY",
        &[],
    )
    .unwrap();
    assert_eq!(schema_dump(&db), before);
    // a type that matches is accepted, one that conflicts is refused and changes nothing
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.name IS :: STRING",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.born IS :: DATE",
        &[],
    )
    .unwrap();
    let before = schema_dump(&db);
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.name IS :: INTEGER",
    );
    assert!(
        e.contains("nothing is changed") && e.contains("ALTER TABLE person ADD"),
        "{e}"
    );
    assert_eq!(schema_dump(&db), before);
    // a constraint on a table of the user's: a unique index, a type check
    db.execute(
        "CREATE TABLE plain(id INTEGER PRIMARY KEY, code TEXT, n INTEGER)",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:plain) REQUIRE p.code IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:plain) REQUIRE p.n IS :: INTEGER",
        &[],
    )
    .unwrap();
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:plain) REQUIRE p.n IS :: STRING",
    );
    assert!(e.contains("nothing is changed"), "{e}");
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:plain) REQUIRE p.code IS NOT NULL",
    );
    assert!(e.contains("INSERT ... SELECT"), "{e}");
}

#[test]
fn a_constraint_on_an_undeclared_relationship_type_names_the_rel_table() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    let before = schema_dump(&db);
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR ()-[r:likes]-() REQUIRE r.weight IS :: FLOAT",
    );
    for want in [
        "Refused: `CREATE CONSTRAINT FOR ()-[r:likes]-() REQUIRE r.weight IS :: FLOAT`",
        "The relationship type likes has no declaration",
        "CREATE REL TABLE likes(FROM <source label> TO <target label>, weight DOUBLE);",
        "I cannot tell from this statement alone: the two node labels",
        "Node labels now: city, person",
    ] {
        assert!(e.contains(want), "{want}: {e}");
    }
    assert_eq!(schema_dump(&db), before);
    // for a statement that gives no type, the type is a placeholder
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR ()-[r:likes]-() REQUIRE r.weight IS NOT NULL",
    );
    assert!(e.contains("weight <type>"), "{e}");
    // a declared type: the type is checked, other constraints are refused
    db.cypher(
        "CREATE CONSTRAINT FOR ()-[r:lives_in]-() REQUIRE r.since IS :: INTEGER",
        &[],
    )
    .unwrap();
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR ()-[r:lives_in]-() REQUIRE r.since IS :: STRING",
    );
    assert!(e.contains("nothing is changed"), "{e}");
}

#[test]
fn a_write_with_an_undeclared_relationship_type_names_the_rel_table() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(
        "CREATE (:person {id: 1, name: 'A'}), (:city {id: 1, name: 'D'})",
        &[],
    )
    .unwrap();
    let e = cypher_error(
        &db,
        "MATCH (p:person {id: 1}), (c:city {id: 1}) CREATE (p)-[:visited]->(c)",
    );
    assert!(
        e.contains("Run: CREATE REL TABLE visited(FROM person TO city);"),
        "{e}"
    );
    // following it makes the write work
    db.execute_batch("CREATE REL TABLE visited(FROM person TO city)")
        .unwrap();
    db.cypher(
        "MATCH (p:person {id: 1}), (c:city {id: 1}) CREATE (p)-[:visited]->(c)",
        &[],
    )
    .unwrap();
}

#[test]
fn a_declared_graph_survives_close_and_open() {
    let dir = std::env::temp_dir().join(format!("humemdb-hdb511-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.cypher(
            "CREATE CONSTRAINT FOR (t:Tag) REQUIRE t.name IS UNIQUE",
            &[],
        )
        .unwrap();
        db.cypher(
            "CREATE (:person {id: 1, name: 'Ada'}), (:city {id: 1, name: 'Delft'})",
            &[],
        )
        .unwrap();
        db.cypher(
            "MATCH (p:person), (c:city) CREATE (p)-[:lives_in {since: 1}]->(c)",
            &[],
        )
        .unwrap();
    }
    let db = Database::open(&path).unwrap();
    let r = db
        .cypher(
            "MATCH (p:person)-[l:lives_in]->(c:city) RETURN p.name AS p, l.since AS s",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(r, [vec![Value::Text("Ada".into()), Value::Integer(1)]]);
    let graph = declarations(&db);
    for want in [
        "person KEY",
        "city KEY",
        "lives_in KEY",
        "knows KEY",
        "Tag KEY",
        "CAST(born AS DATE) AS born",
    ] {
        assert!(graph.contains(want), "{want}: {graph}");
    }
    let p = plan(&db, "SELECT * FROM lives_in WHERE dst = 1");
    assert!(p.contains("humemdb_traversal_"), "{p}");
    // a declaration after the reopen builds on the stored one
    db.cypher("CREATE REL TABLE tagged(FROM person TO Tag)", &[])
        .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE'"
        ),
        6
    );
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn explain_and_a_table_of_the_user_coexist_with_declared_tables() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    // a table of the user's does not lose the declared tables or their indexes
    db.execute(
        "CREATE TABLE plain(id INTEGER PRIMARY KEY, label TEXT)",
        &[],
    )
    .unwrap();
    let r = db
        .cypher(
            "MATCH (:person)-[:lives_in]->(c:city), (x:plain) RETURN c.id",
            &[],
        )
        .unwrap();
    assert!(r.notices.is_empty(), "{:?}", r.notices);
    let p = plan(&db, "SELECT * FROM lives_in WHERE dst = 1");
    assert!(p.contains("humemdb_traversal_"), "{p}");
    db.execute("DROP TABLE plain", &[]).unwrap();
    let p = plan(&db, "SELECT * FROM knows WHERE dst = 1");
    assert!(p.contains("humemdb_traversal_"), "{p}");
    assert!(declarations(&db).contains("knows KEY"));
    let explained = db
        .explain("CREATE NODE TABLE z(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    assert!(!explained.steps.is_empty());
    assert_eq!(
        count(&db, "SELECT count(*) FROM sqlite_schema WHERE name = 'z'"),
        0
    );
}

#[test]
fn an_index_or_a_uniqueness_constraint_of_the_old_form_still_needs_if_not_exists_for_an_index() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    // an index without IF NOT EXISTS is refused as before; a constraint takes none (#511)
    let e = cypher_error(&db, "CREATE INDEX i FOR (p:person) ON (p.name)");
    assert!(e.contains("add IF NOT EXISTS"), "{e}");
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.name IS UNIQUE",
        &[],
    )
    .unwrap();
}

// ---- CodeRabbit round 1 on #519 ---------------------------------------------------------------

#[test]
fn a_main_qualified_drop_table_forgets_the_declaration() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.execute("DROP TABLE main.knows", &[]).unwrap();
    db.execute("DROP TABLE IF EXISTS \"main\".\"lives_in\"", &[])
        .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE' AND entity = 'REL'"
        ),
        0
    );
    db.cypher("MATCH (p:person) RETURN p.id", &[]).unwrap();
}

#[test]
fn a_declared_table_that_is_gone_can_be_dropped_to_forget_it() {
    let dir = std::env::temp_dir().join(format!("humemdb-hdb511-gone-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch("CREATE NODE TABLE a(id INT64, PRIMARY KEY (id))")
            .unwrap();
    }
    // the table goes behind the declaration's back
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE a")
        .unwrap();
    let db = Database::open(&path).unwrap();
    let e = db
        .cypher("MATCH (n) RETURN n", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("DROP TABLE"), "{e}");
    // a text that only mentions the vector function needs no mapping: it runs as written (PR #568)
    for text in ["SELECT 'vector_distance'", "SELECT 'ordinary'"] {
        let r = db.query(text, &[]).unwrap().to_values();
        assert_eq!(r.len(), 1, "{text}");
    }
    // the repair plan is explained too, though the mapping cannot be read
    let plan = db.explain("DROP TABLE main.a", &[]).unwrap();
    assert!(!plan.steps.is_empty(), "{plan:?}");
    db.execute("DROP TABLE main.a", &[]).unwrap();
    db.cypher("CREATE NODE TABLE a(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_remake_keeps_nothing_it_cannot_and_says_so() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.execute("CREATE INDEX person_name ON person (name)", &[])
        .unwrap();
    let e = db
        .execute("ALTER TABLE person ADD age INT64 NOT NULL", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("index or trigger of yours"), "{e}");
    assert!(sql_of(&db, "person").contains("name"), "table kept");
    db.execute("DROP INDEX person_name", &[]).unwrap();
    db.execute("ALTER TABLE person ADD age INT64 NOT NULL", &[])
        .unwrap();
}

#[test]
fn a_column_under_a_search_index_is_not_renamed_or_dropped() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX person_text IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    for sql in [
        "ALTER TABLE person RENAME name TO headline",
        "ALTER TABLE person DROP name",
    ] {
        let e = db.execute(sql, &[]).unwrap_err().to_string();
        assert!(e.contains("DROP INDEX person_text"), "{sql}: {e}");
    }
}

#[test]
fn completing_a_declaration_applies_the_default() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (t:Item) REQUIRE t.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE NODE TABLE Item(id INT64, email STRING DEFAULT 'pending', PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO Item (id) VALUES (1)", &[]).unwrap();
    assert_eq!(
        texts(&db, "SELECT email FROM Item WHERE id = 1"),
        ["pending"]
    );
}

#[test]
fn a_relationship_ends_at_declared_node_tables_only() {
    // a mapping declared in code keys `Tag` by `code`, which its keys do not say
    let options = Options::with_mapping(Mapping {
        nodes: vec![NodeSource {
            labels: vec!["Tag".into()],
            table: "tags".into(),
            key: vec!["code".into()],
            properties: Vec::new(),
        }],
        ..Mapping::default()
    });
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute("CREATE TABLE tags(id INTEGER PRIMARY KEY, code TEXT)", &[])
        .unwrap();
    db.cypher("CREATE NODE TABLE person(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    let e = db
        .cypher("CREATE REL TABLE tagged(FROM person TO Tag)", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("CREATE NODE TABLE did not declare"), "{e}");
    db.cypher("MATCH (p:person) RETURN p.id", &[]).unwrap();
}

#[test]
fn a_node_key_holds_no_null() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.name IS NODE KEY",
        &[],
    )
    .unwrap();
    assert!(
        db.execute("INSERT INTO person (id) VALUES (1)", &[])
            .is_err(),
        "a key column accepts NULL"
    );
    // a table of the user's: refused, with the fix
    db.execute("CREATE TABLE city2(id INTEGER PRIMARY KEY, code TEXT)", &[])
        .unwrap();
    let e = db
        .cypher(
            "CREATE CONSTRAINT FOR (c:city2) REQUIRE c.code IS NODE KEY",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("may hold NULL"), "{e}");
}

#[test]
fn a_constraint_name_that_is_taken_is_refused() {
    let db = db();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(
        "CREATE CONSTRAINT c FOR (p:person) REQUIRE p.name IS UNIQUE",
        &[],
    )
    .unwrap();
    // the same constraint again is the same
    db.cypher(
        "CREATE CONSTRAINT c FOR (p:person) REQUIRE p.name IS UNIQUE",
        &[],
    )
    .unwrap();
    let e = db
        .cypher(
            "CREATE CONSTRAINT c FOR (p:person) REQUIRE p.born IS UNIQUE",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("use another name"), "{e}");
}

#[test]
fn graph_statements_run_in_a_transaction_and_in_a_script_with_its_own_begin() {
    let db = db();
    db.transaction(|t| {
        t.execute("CREATE NODE TABLE a(id INT64, PRIMARY KEY (id))", &[])?;
        t.execute("ALTER TABLE a ADD n STRING", &[])?;
        t.query("DROP TABLE IF EXISTS nothing_at_all", &[])?;
        Ok(())
    })
    .unwrap();
    assert!(sql_of(&db, "a").contains("\"n\""));
    db.execute_batch("BEGIN; ALTER TABLE a ADD age INT64; COMMIT;")
        .unwrap();
    assert!(sql_of(&db, "a").contains("\"age\""));
    db.execute_batch("BEGIN; ALTER TABLE a ADD gone INT64; ROLLBACK;")
        .unwrap();
    assert!(!sql_of(&db, "a").contains("\"gone\""));
}

#[test]
fn a_temp_table_of_the_same_name_is_never_reached_by_a_declared_table_statement() {
    let db = db();
    db.execute_batch("CREATE NODE TABLE a(id INT64, name STRING, PRIMARY KEY (id))")
        .unwrap();
    db.execute_batch(
        "CREATE TEMP TABLE a(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO temp.a VALUES (1, 'temp');",
    )
    .unwrap();
    let temp_rows = |db: &Database| count(db, "SELECT count(*) FROM temp.a");
    // ALTER: the column goes to main.a only
    db.execute("ALTER TABLE main.a ADD age INT64", &[]).unwrap();
    db.execute("ALTER TABLE main.a ADD born INT64 NOT NULL", &[])
        .unwrap();
    db.execute("ALTER TABLE main.a RENAME age TO years", &[])
        .unwrap();
    db.execute("ALTER TABLE main.a DROP years", &[]).unwrap();
    db.cypher("CREATE CONSTRAINT FOR (n:a) REQUIRE n.name IS UNIQUE", &[])
        .unwrap();
    let main_cols = texts(
        &db,
        "SELECT name FROM pragma_table_info('a', 'main') ORDER BY cid",
    );
    assert!(main_cols.contains(&"born".to_owned()), "{main_cols:?}");
    let temp_cols = texts(
        &db,
        "SELECT name FROM pragma_table_info('a', 'temp') ORDER BY cid",
    );
    assert_eq!(temp_cols, ["id", "name"]);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM pragma_index_list('a', 'temp') WHERE origin = 'c'"
        ),
        0
    );
    // DROP: main.a and its declaration go, temp.a and its rows stay
    db.execute("DROP TABLE main.a", &[]).unwrap();
    assert_eq!(temp_rows(&db), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND name = 'a'"
        ),
        0
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE'"
        ),
        0
    );
}

// ---- #521: a property is the column its mapping says ----------------------------------------

/// `person` under the label `Person`, its properties `(name, column, type)` given at open.
fn mapped(columns: &str, properties: &[(&str, &str, ValueType)]) -> Database {
    let options = Options::with_mapping(Mapping {
        nodes: vec![NodeSource {
            labels: vec!["Person".into()],
            table: "person".into(),
            key: vec!["id".into()],
            properties: properties
                .iter()
                .map(|&(name, column, value_type)| Property {
                    name: name.into(),
                    column: column.into(),
                    value_type,
                })
                .collect(),
        }],
        ..Mapping::default()
    });
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(&format!("CREATE TABLE person({columns})"))
        .unwrap();
    db
}

fn renamed() -> Database {
    mapped(
        "id INTEGER PRIMARY KEY, email TEXT, handle TEXT NOT NULL",
        &[
            ("handle", "email", ValueType::String),
            ("other", "handle", ValueType::String),
        ],
    )
}

fn unique_columns(db: &Database) -> Vec<String> {
    texts(
        db,
        "SELECT i.name FROM pragma_index_list('person') l, \
         pragma_index_info(l.name) i WHERE l.\"unique\" = 1 AND l.origin = 'c'",
    )
}

#[test]
fn a_uniqueness_constraint_on_a_renamed_property_indexes_the_mapped_column() {
    let db = renamed();
    db.cypher(
        "CREATE CONSTRAINT c FOR (p:Person) REQUIRE p.handle IS UNIQUE",
        &[],
    )
    .unwrap();
    assert_eq!(unique_columns(&db), ["email"]);
    db.execute("INSERT INTO person VALUES (1, 'same', 'a')", &[])
        .unwrap();
    db.execute("INSERT INTO person VALUES (2, 'same', 'b')", &[])
        .unwrap_err();
}

#[test]
fn a_node_key_and_not_null_on_a_renamed_property_use_the_mapped_column() {
    let db = renamed();
    // `other` is the column `handle`, which holds no NULL
    db.cypher(
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.other IS NODE KEY",
        &[],
    )
    .unwrap();
    assert_eq!(unique_columns(&db), ["handle"]);
    // `handle` is the column `email`, which may hold NULL, and SQLite cannot change that in place
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.handle IS NOT NULL",
    );
    assert!(e.contains("Person.handle may hold NULL"), "{e}");
}

#[test]
fn a_property_the_mapping_lacks_is_refused_with_the_fix() {
    let db = renamed();
    // `email` is a column, but in the mapping it is called `handle`
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.email IS UNIQUE",
    );
    assert!(e.contains("no property email"), "{e}");
    assert!(unique_columns(&db).is_empty());
}

#[test]
fn an_index_on_a_renamed_property_is_on_the_mapped_column() {
    let db = renamed();
    db.cypher(
        "CREATE INDEX i IF NOT EXISTS FOR (p:Person) ON (p.handle)",
        &[],
    )
    .unwrap();
    let cols = texts(&db, "SELECT i.name FROM pragma_index_info('i') i");
    assert_eq!(cols, ["email"]);
}

#[test]
fn a_type_constraint_on_a_mapped_property_checks_the_mapped_type() {
    let db = mapped(
        "id INTEGER PRIMARY KEY, stamp TEXT",
        &[("born", "stamp", ValueType::Date)],
    );
    // the column is TEXT, the property is a DATE
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.born IS :: STRING",
    );
    assert!(
        e.contains("Date") && e.contains("the constraint says STRING"),
        "{e}"
    );
    db.cypher(
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.born IS :: DATE",
        &[],
    )
    .unwrap();
}

#[test]
fn a_column_that_exists_but_is_not_mapped_is_not_told_to_be_added() {
    let path = std::env::temp_dir().join(format!("humemdb-hdb521-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    Database::open(&path)
        .unwrap()
        .execute_batch("CREATE NODE TABLE Person(id INT64 PRIMARY KEY)")
        .unwrap();
    // a column added behind HumemDB's back is not a property of the declared table
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("ALTER TABLE Person ADD COLUMN email TEXT")
        .unwrap();
    let db = Database::open(&path).unwrap();
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.email IS UNIQUE",
    );
    assert!(e.contains("column email exists"), "{e}");
    assert!(!e.contains("add it first"), "{e}");
    // a column that is truly missing is still told to be added
    let e = cypher_error(
        &db,
        "CREATE CONSTRAINT FOR (p:Person) REQUIRE p.age IS UNIQUE",
    );
    assert!(e.contains("ALTER TABLE Person ADD age"), "{e}");
    drop(db);
    std::fs::remove_file(path).unwrap();
}

fn cypher_rows(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[]).unwrap().to_values()
}

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

#[test]
fn a_list_property_is_declared_and_written() {
    let db = db();
    for q in [
        "CREATE NODE TABLE memory(id INT64 PRIMARY KEY, tags STRING[], hits INT64[] NOT NULL)",
        "CREATE REL TABLE next(FROM memory TO memory, scores DOUBLE[])",
        "ALTER TABLE memory ADD flags BOOL []",
        "CREATE (:memory {id: 1, tags: ['work', 'urgent'], hits: [], flags: [true, false]})",
        "CREATE (:memory {id: 2, tags: [], hits: [1, 2]})",
        "MATCH (a:memory {id: 1}), (b:memory {id: 2}) CREATE (a)-[:next {scores: [1.0, 0.5]}]->(b)",
    ] {
        db.cypher(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    db.execute("ALTER TABLE next ADD words TEXT[]", &[])
        .unwrap();
    db.cypher("MATCH ()-[r:next]->() SET r.words = ['a']", &[])
        .unwrap();
    assert!(sql_of(&db, "memory").contains("\"tags\" JSON"));
    assert_eq!(
        cypher_rows(
            &db,
            "MATCH (a:memory)-[r:next]->() WHERE 'work' IN a.tags \
             RETURN size(a.tags), a.tags[1], r.scores[1], r.words[0], a.flags[0]"
        ),
        vec![vec![
            Value::Integer(2),
            text("urgent"),
            Value::Real(0.5),
            text("a"),
            Value::Boolean(true),
        ]]
    );
    assert_eq!(
        cypher_rows(
            &db,
            "MATCH (m:memory) UNWIND m.tags AS t RETURN t ORDER BY t"
        ),
        vec![vec![text("urgent")], vec![text("work")]]
    );
}

#[test]
fn a_list_property_takes_only_its_item_type() {
    let db = db();
    db.cypher(
        "CREATE NODE TABLE m(id INT64 PRIMARY KEY, s STRING[], i INT64[], d DOUBLE[], b BOOL[])",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:m {id: 1, s: ['a'], i: [1], d: [1.5], b: [true]})",
        &[],
    )
    .unwrap();
    for (property, wrong, items) in [
        ("s", "[1]", "strings"),
        ("s", "['a', null]", "strings"),
        ("s", "[['a']]", "strings"),
        ("i", "[1.5]", "integers"),
        ("i", "[true]", "integers"),
        ("d", "[1]", "floats"),
        ("b", "[0]", "booleans"),
    ] {
        for q in [
            format!("MATCH (n:m) SET n.{property} = {wrong}"),
            format!("MATCH (n:m) SET n += {{{property}: {wrong}}}"),
            format!("CREATE (:m {{id: 2, {property}: {wrong}}})"),
            format!("MERGE (n:m {{id: 1}}) ON MATCH SET n.{property} = {wrong}"),
            format!("UNWIND [{{v: {wrong}}}] AS row CREATE (:m {{id: 2, {property}: row.v}})"),
        ] {
            let e = db.cypher(&q, &[]).expect_err(&q).to_string();
            assert!(e.contains(items) || e.contains("list"), "{q}: {e}");
        }
        let q = format!("CREATE (:m {{id: 2, {property}: $v}})");
        let v: &[(&str, Value)] = &[("v", text(wrong))];
        db.cypher(&q, v).expect_err(&q);
    }
    for q in ["MATCH (n:m) SET n.s = 'a'", "MATCH (n:m) SET n.s = {a: 1}"] {
        db.cypher(q, &[]).expect_err(q);
    }
    assert_eq!(count(&db, "SELECT count(*) FROM m"), 1);
    assert_eq!(
        texts(&db, "SELECT s || i || d || b FROM m"),
        vec![r#"["a"][1][1.5][true]"#]
    );
}

#[test]
fn a_list_type_that_is_not_built_is_refused() {
    let db = db();
    for (ty, says) in [
        ("DATE[]", "a list of another type"),
        ("BLOB[]", "a list of another type"),
        ("SERIAL[]", "a list of another type"),
        ("STRING[][]", "nested"),
        ("DOUBLE[3]", "fixed-size"),
        ("STRING(3)", "a type with parameters"),
        ("STRING[] DEFAULT 'x'", "no DEFAULT"),
        ("STRING[] PRIMARY KEY", "not a key"),
    ] {
        let q = format!("CREATE NODE TABLE t(id INT64 PRIMARY KEY, v {ty})");
        let q = if ty.ends_with("PRIMARY KEY") {
            format!("CREATE NODE TABLE t(v {ty})")
        } else {
            q
        };
        let e = cypher_error(&db, &q);
        assert!(e.contains(says), "{q}: {e}");
    }
}

#[test]
fn a_list_is_not_a_key() {
    let db = db();
    for q in [
        "CREATE CONSTRAINT FOR (n:x) REQUIRE n.name IS UNIQUE",
        "ALTER TABLE x ADD f DOUBLE[]",
    ] {
        db.cypher(q, &[]).unwrap();
    }
    for kind in ["IS NODE KEY", "IS UNIQUE"] {
        let e = cypher_error(
            &db,
            &format!("CREATE CONSTRAINT FOR (n:x) REQUIRE n.f {kind}"),
        );
        assert!(e.contains("is not a key"), "{e}");
    }
    let e = cypher_error(&db, "MERGE (n:x {f: [1.0]})");
    assert!(e.contains("ON CREATE SET"), "{e}");
    // SQL can put an integer beyond 64 bits in the column, which is no INT64
    db.cypher("ALTER TABLE x ADD i INT64[]", &[]).unwrap();
    db.execute(
        "INSERT INTO x(name, i) VALUES ('a', '[9223372036854775808]')",
        &[],
    )
    .unwrap();
    let e = cypher_error(&db, "MATCH (n:x) SET n.i = n.i");
    assert!(e.contains("integers"), "{e}");
}
