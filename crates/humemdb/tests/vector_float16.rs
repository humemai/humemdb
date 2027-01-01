//! Half-size vectors (#658): a column whose vector index says `float16` holds two bytes a number and a last byte 5, whatever
//! writes it, and is searched and read with the statements of a float32 one.

use std::collections::BTreeMap;
use std::path::PathBuf;

use humemdb::{
    ColumnType, Database, Format, ImportKind, ImportOptions, OnConflict, Options, Result,
    RowSource, Value,
};
use humemdb_cypher::mapping::{
    End, Mapping, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

const TABLE: &str = "CREATE TABLE doc(id INTEGER PRIMARY KEY, owner TEXT, embedding BLOB)";
const INDEX: &str = "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', dimensions = 3, type = 'float16')";

fn floats(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect())
}

fn list(v: &[f64]) -> Value {
    Value::List(v.iter().map(|f| Value::Real(*f)).collect())
}

/// A mapping at open in which the foreign key `owner` of each of `edges`, `(table, type)`, is a
/// relationship to `p` whose property is the `embedding` of its row: inference gives a
/// relationship of a foreign key no properties.
fn foreign_key_graph(edges: &[(&str, &str)], embedding: ValueType) -> Database {
    let property = |name: &str, value_type: ValueType| Property {
        name: name.into(),
        column: name.into(),
        value_type,
    };
    let node = |table: &str, properties: Vec<Property>| NodeSource {
        labels: vec![table.into()],
        table: table.into(),
        key: vec!["id".into()],
        properties,
    };
    let end = |table: &str, column: &str| End {
        table: table.into(),
        columns: vec![column.into()],
        referenced: vec!["id".into()],
    };
    let integer = |name: &str| property(name, ValueType::Integer);
    let mut mapping = Mapping {
        nodes: vec![node("p", vec![integer("id")])],
        ..Mapping::default()
    };
    for (table, rel_type) in edges {
        mapping.nodes.push(node(
            table,
            vec![
                integer("id"),
                integer("owner"),
                property("embedding", embedding),
            ],
        ));
        mapping.relationships.push(RelationshipSource {
            rel_type: (*rel_type).into(),
            origin: RelationshipOrigin::ForeignKey {
                table: (*table).into(),
            },
            from: end(table, "id"),
            to: end("p", "owner"),
            properties: vec![property("embedding", embedding)],
            enforced: true,
        });
    }
    Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap()
}

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(TABLE).unwrap();
    db.execute(INDEX, &[]).unwrap();
    db
}

fn q(db: &Database, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    db.query(sql, params).unwrap().to_values()
}

fn cypher(db: &Database, text: &str, params: &[(&str, Value)]) -> Vec<Vec<Value>> {
    db.cypher(text, params).unwrap().to_values()
}

fn refused(r: Result<humemdb::Rows>) -> String {
    r.unwrap_err().to_string()
}

/// The bytes of the vector of a row, and that they are those `vector16` makes of `json`.
fn stored(db: &Database, id: i64, json: &str) {
    let found = q(
        db,
        "SELECT embedding, vector16(?2) FROM doc WHERE id = ?1",
        &[id.into(), json.into()],
    );
    assert_eq!(found[0][0], found[0][1], "{id}");
    assert!(
        matches!(&found[0][0], Value::Blob(b) if b.len() == 7),
        "{id}"
    );
}

const NEAREST: &str =
    "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1";
const NODES: &str = "CALL db.index.vector.queryNodes('doc_v', 1, $v) YIELD node, score \
     RETURN node.id AS id, score";

#[test]
fn every_cypher_write_stores_float16_and_a_read_gives_the_list() {
    let db = db();
    let v = |x: f64| list(&[x, 0.5, -0.25]);
    let row = |id: i64, e: Value| {
        Value::Map(BTreeMap::from([
            ("id".to_owned(), id.into()),
            ("e".to_owned(), e),
        ]))
    };
    type Write<'a> = (i64, &'a str, Vec<(&'a str, Value)>);
    let writes: Vec<Write> = vec![
        (
            1,
            "CREATE (:doc {id: 1, embedding: $v})",
            vec![("v", v(0.1))],
        ),
        (
            2,
            "CREATE (:doc {id: 2, embedding: [0.1, 0.5, -0.25]})",
            vec![],
        ),
        (
            3,
            "CREATE (:doc {id: 3, embedding: $v})",
            vec![("v", floats(&[0.1, 0.5, -0.25]))],
        ),
        (
            4,
            "CREATE (:doc {id: 4, embedding: vector($v, 3, FLOAT32)})",
            vec![("v", v(0.1))],
        ),
        (
            5,
            "MERGE (d:doc {id: 5}) ON CREATE SET d.embedding = $v",
            vec![("v", v(0.1))],
        ),
        (
            5,
            "MERGE (d:doc {id: 5}) ON MATCH SET d.embedding = $v",
            vec![("v", v(0.1))],
        ),
        (
            6,
            "MERGE (d:doc {id: 6}) SET d += {embedding: $v}",
            vec![("v", v(0.1))],
        ),
        (
            1,
            "MATCH (d:doc {id: 1}) SET d.embedding = $v",
            vec![("v", v(0.1))],
        ),
        (
            1,
            "MATCH (d:doc {id: 1}) SET d += $m",
            vec![(
                "m",
                Value::Map(BTreeMap::from([("embedding".to_owned(), v(0.1))])),
            )],
        ),
        (
            1,
            "MATCH (d:doc {id: 1}), (o:doc {id: 2}) SET d.embedding = o.embedding",
            vec![],
        ),
        (
            7,
            "UNWIND $rows AS r CREATE (:doc {id: r.id, embedding: r.e})",
            vec![(
                "rows",
                Value::List(vec![row(7, v(0.1)), row(8, floats(&[0.1, 0.5, -0.25]))]),
            )],
        ),
        (
            9,
            "UNWIND $rows AS r MERGE (d:doc {id: r.id}) SET d.embedding = r.e",
            vec![("rows", Value::List(vec![row(9, v(0.1)), row(7, v(0.1))]))],
        ),
        (
            9,
            "UNWIND $rows AS r MATCH (d:doc {id: r.id}) SET d.embedding = vector(r.e, 3, FLOAT32)",
            vec![("rows", Value::List(vec![row(9, v(0.1))]))],
        ),
    ];
    for (id, text, params) in writes {
        db.cypher(text, &params)
            .unwrap_or_else(|e| panic!("{text}: {e}"));
        stored(&db, id, "[0.1, 0.5, -0.25]");
    }
    stored(&db, 8, "[0.1, 0.5, -0.25]");
    // the number that float16 has for 0.1
    let read = cypher(
        &db,
        "MATCH (d:doc {id: 7}) RETURN d.embedding AS e, size(d.embedding) AS n",
        &[],
    );
    let Value::List(items) = &read[0][0] else {
        panic!("{read:?}")
    };
    assert!(matches!(items[0], Value::Real(x) if (x - 0.099_975_586).abs() < 1e-8));
    assert_eq!(items[1..], [Value::Real(0.5), Value::Real(-0.25)]);
    assert_eq!(read[0][1], Value::from(3));
    // what was written equals what is there, also after a WITH
    for text in [
        "MATCH (d:doc) WHERE d.embedding = $v RETURN count(*) AS n",
        "MATCH (d:doc) WITH d.embedding AS e WHERE e = $v RETURN count(*) AS n",
    ] {
        assert_eq!(
            cypher(&db, text, &[("v", v(0.1))])[0][0],
            Value::from(9),
            "{text}"
        );
        assert_eq!(
            cypher(&db, text, &[("v", v(0.2))])[0][0],
            Value::from(0),
            "{text}"
        );
        assert_eq!(
            cypher(&db, text, &[("v", v(1e9))])[0][0],
            Value::from(0),
            "{text}"
        );
    }
    let score = cypher(
        &db,
        "MATCH (d:doc {id: 7}) RETURN vector.similarity.cosine(d.embedding, $v) > 0.999 AS s",
        &[("v", v(0.1))],
    );
    assert_eq!(score[0][0], Value::Boolean(true));
    for (value, says) in [
        (v(65520.0), "65520 is too large for a float16 vector"),
        (list(&[1.0, 2.0]), "declares 3"),
        (floats(&[1.0, 2.0]), "takes"),
    ] {
        let e = refused(db.cypher(
            "MATCH (d:doc {id: 1}) SET d.embedding = $v",
            &[("v", value)],
        ));
        assert!(e.contains(says), "{e}");
    }
    db.cypher("MATCH (d:doc {id: 1}) SET d.embedding = null", &[])
        .unwrap();
    assert_eq!(
        q(&db, "SELECT embedding FROM doc WHERE id = 1", &[])[0][0],
        Value::Null
    );
}

#[test]
fn sql_and_cypher_write_and_search_one_column() {
    let db = db();
    db.execute(
        "INSERT INTO doc VALUES (1, 'ada', vector16(?1))",
        &[floats(&[1.0, 0.0, 0.1])],
    )
    .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (2, 'bob', vector16(?1))",
        &["[0, 1, 0.1]".into()],
    )
    .unwrap();
    db.cypher(
        "CREATE (:doc {id: 3, owner: 'ada', embedding: $v})",
        &[("v", list(&[0.0, 0.1, 1.0]))],
    )
    .unwrap();
    for (v, id) in [
        ([1.0, 0.0, 0.1], 1),
        ([0.0, 1.0, 0.1], 2),
        ([0.0, 0.1, 1.0], 3),
    ] {
        let narrow = v.map(|x| x as f32);
        let half = q(&db, "SELECT vector16(?1)", &[floats(&narrow)])[0][0].clone();
        let json = format!("{v:?}");
        for query in [floats(&narrow), half.clone(), json.as_str().into()] {
            assert_eq!(
                q(&db, NEAREST, std::slice::from_ref(&query))[0][0],
                Value::from(id)
            );
            let op = "SELECT id FROM doc ORDER BY embedding <=> ?1 LIMIT 1";
            assert_eq!(q(&db, op, &[query])[0][0], Value::from(id));
        }
        for query in [floats(&narrow), half, list(&v)] {
            let found = cypher(&db, NODES, &[("v", query)]);
            assert_eq!(found[0][0], Value::from(id));
            assert!(
                matches!(found[0][1], Value::Real(s) if s > 0.999),
                "{found:?}"
            );
        }
    }
    // the index is what answers
    let plan = format!(
        "{:?}",
        q(
            &db,
            &format!("EXPLAIN QUERY PLAN {NEAREST}"),
            &[floats(&[1.0; 3])]
        )
    );
    assert!(plan.contains("humemdb_vector_search"), "{plan}");
    // a filter, and a join
    db.execute_batch("CREATE TABLE person(name TEXT PRIMARY KEY, age INTEGER); INSERT INTO person VALUES ('ada', 36), ('bob', 50)")
        .unwrap();
    let near2 = floats(&[0.0, 1.0, 0.1]);
    for sql in [
        "SELECT id FROM doc WHERE owner = 'ada' ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1",
        "SELECT d.id FROM doc d JOIN person p ON p.name = d.owner WHERE p.age < 40 ORDER BY vector_distance(d.embedding, ?1, 'cosine') LIMIT 1",
    ] {
        assert_eq!(
            q(&db, sql, std::slice::from_ref(&near2))[0][0],
            Value::from(3),
            "{sql}"
        );
    }
    let filtered = "MATCH (d:doc) SEARCH d IN (VECTOR INDEX doc_v FOR $v WHERE d.owner = 'ada' LIMIT 1) RETURN d.id AS id";
    assert_eq!(cypher(&db, filtered, &[("v", near2)])[0][0], Value::from(3));
}

/// The `UPDATE` that a refused index names for a value that is no vector leaves the vectors that can be converted.
#[test]
fn the_repair_of_a_mixed_column_keeps_the_vectors_of_the_other_type() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB); INSERT INTO doc VALUES (1, x'0102'), (2, vector_from_json('[1, 0, 0]'))")
        .unwrap();
    let make = "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', dimensions = 3, type = 'float16')";
    let e = db.execute(make, &[]).unwrap_err().to_string();
    let from = e.find("UPDATE").unwrap();
    let to = e[from..].find(", or write it again").unwrap();
    db.execute(&e[from..from + to], &[]).unwrap();
    assert_eq!(
        q(&db, "SELECT id FROM doc WHERE embedding IS NOT NULL", &[]),
        [[Value::from(2)]]
    );
    // and then the index names the conversion
    let e = db.execute(make, &[]).unwrap_err().to_string();
    assert!(e.contains("holds float32 vectors"), "{e}");
}

#[test]
fn the_wrong_type_is_refused_with_the_fix() {
    let v = floats(&[1.0, 0.0, 0.0]);
    let db = db();
    let e = refused(db.query(
        "INSERT INTO doc VALUES (1, 'a', ?1) RETURNING id",
        std::slice::from_ref(&v),
    ));
    assert!(e.contains("write it with vector16(?)"), "{e}");
    let e = refused(db.query(
        "INSERT INTO doc VALUES (1, 'a', '[1, 0, 0]') RETURNING id",
        &[],
    ));
    assert!(e.contains("vector16(?)"), "{e}");
    assert_eq!(
        q(&db, "SELECT count(*) FROM doc", &[])[0][0],
        Value::from(0)
    );

    // a version that knows no float16 refuses this format, and so writes no float32 vector here
    let format = "SELECT v FROM humemdb_vector_doc_v_meta WHERE k = 'format'";
    assert_eq!(q(&db, format, &[])[0][0], Value::from(6));

    // an index of the other type over the same column, also while it is empty
    for with in ["", " WITH (metric = 'l2', dimensions = 3)"] {
        let e = db
            .execute(
                &format!("CREATE VECTOR INDEX other ON doc(embedding){with}"),
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(if with.is_empty() {
                "dimensions"
            } else {
                "of float16 vectors already"
            }),
            "{e}"
        );
    }

    // columns that hold vectors already: of the other type, of both, and as text
    let other = Database::open_in_memory().unwrap();
    other.execute_batch(TABLE).unwrap();
    other
        .execute(
            "INSERT INTO doc VALUES (1, 'a', ?1), (2, 'b', vector16(?1)), (3, 'c', NULL)",
            &[v],
        )
        .unwrap();
    let e = other.execute(INDEX, &[]).unwrap_err().to_string();
    let fix = "UPDATE \"doc\" SET \"embedding\" = vector16(\"embedding\")";
    assert!(
        e.contains("holds float32 vectors") && e.contains(fix),
        "{e}"
    );
    let float32 = "CREATE VECTOR INDEX doc_v ON doc(embedding)";
    let e = other.execute(float32, &[]).unwrap_err().to_string();
    let back = "UPDATE \"doc\" SET \"embedding\" = vector_from_json(vector_to_json(\"embedding\"))";
    assert!(
        e.contains("holds float16 vectors") && e.contains(back),
        "{e}"
    );
    other.execute(fix, &[]).unwrap();
    // the dimensions are those of the first vector
    other
        .execute(
            "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (type = 'float16')",
            &[],
        )
        .unwrap();
    stored(&other, 1, "[1, 0, 0]");
    // and back again
    other.cypher("DROP INDEX doc_v", &[]).unwrap();
    other.execute(back, &[]).unwrap();
    other.execute(float32, &[]).unwrap();
    let e = other
        .execute(
            "UPDATE doc SET embedding = vector16(embedding) WHERE id = 1",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("this is a float16 one"), "{e}");
    // Cypher writes the type of the index here too
    let half = q(&other, "SELECT vector16('[0, 1, 0]')", &[])[0][0].clone();
    other
        .cypher("MATCH (d:doc {id: 3}) SET d.embedding = $v", &[("v", half)])
        .unwrap();
    assert_eq!(
        q(
            &other,
            "SELECT length(embedding) FROM doc WHERE id = 3",
            &[]
        )[0][0],
        Value::from(12)
    );

    other.cypher("DROP INDEX doc_v", &[]).unwrap();
    other
        .execute("UPDATE doc SET embedding = '[1, 0, 0]'", &[])
        .unwrap();
    let e = other.execute(INDEX, &[]).unwrap_err().to_string();
    assert!(e.contains("= vector16(\"embedding\") WHERE typeof"), "{e}");
    for (sql, says) in [
        (
            "CREATE VECTOR INDEX i ON doc(embedding) WITH (type = 'int8')",
            "'float32' or 'float16'",
        ),
        (
            "CREATE VECTOR INDEX i ON doc(embedding) WITH (type = float16)",
            "type = '...'",
        ),
        (
            "CREATE VECTOR INDEX i IF NOT EXISTS FOR (d:doc) ON d.embedding OPTIONS {indexConfig: {`vector.type`: 'float64'}}",
            "'float32', the default, or 'float16'",
        ),
    ] {
        let run = if sql.contains(" FOR ") {
            other.cypher(sql, &[]).map(drop)
        } else {
            other.execute(sql, &[]).map(drop)
        };
        let e = run.unwrap_err().to_string();
        assert!(e.contains(says), "{sql}: {e}");
    }
}

#[test]
fn pgvectors_halfvec_operator_classes_make_float16_indexes() {
    for (class, op) in [("halfvec_cosine_ops", "<=>"), ("HALFVEC_L2_OPS", "<->")] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(TABLE).unwrap();
        db.execute_batch(
            "INSERT INTO doc VALUES (1, 'a', vector16('[1, 0]')), (2, 'b', vector16('[0, 1]'))",
        )
        .unwrap();
        db.execute(
            &format!("CREATE INDEX doc_v ON doc USING hnsw (embedding {class})"),
            &[],
        )
        .unwrap();
        let near = format!("SELECT id FROM doc ORDER BY embedding {op} ?1 LIMIT 1");
        assert_eq!(q(&db, &near, &["[0, 1]".into()])[0][0], Value::from(2));
        let e = db
            .execute(
                "INSERT INTO doc VALUES (3, 'c', ?1)",
                &[floats(&[1.0, 0.0])],
            )
            .unwrap_err();
        assert!(e.to_string().contains("vector16(?)"), "{e}");
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!("humemdb-half-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Rows(Vec<(String, ColumnType)>, std::vec::IntoIter<Vec<Value>>);

impl RowSource for Rows {
    fn columns(&self) -> &[(String, ColumnType)] {
        &self.0
    }
    fn next_row(&mut self) -> Result<Option<Vec<Value>>> {
        Ok(self.1.next())
    }
}

#[test]
fn a_second_handle_can_replace_a_plain_column_with_halfvec() {
    let dir = Dir::new("declaration");
    let file = dir.0.join("db");
    let a = Database::open(&file).unwrap();
    a.execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    let insert = "INSERT INTO t VALUES (?1)";
    let params = [Value::from("[1,2]")];
    a.execute(insert, &params).unwrap();
    let b = Database::open(&file).unwrap();
    b.execute_batch("DROP TABLE t; CREATE TABLE t(v halfvec(2))")
        .unwrap();
    assert!(a.execute(insert, &params).is_err());
    a.execute("INSERT INTO t VALUES (vector16(?1))", &params)
        .unwrap();
    assert_eq!(q(&a, "SELECT length(v) FROM t", &[])[0][0], Value::from(5));
}

#[test]
fn a_json_import_uses_declared_half_precision_before_indexing() {
    let dir = Dir::new("import-unindexed");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding halfvec(3))")
        .unwrap();
    let lines = dir.0.join("vectors.jsonl");
    std::fs::write(&lines, r#"{"id": 1, "embedding": [0.1, 0.9, 0.0]}"#).unwrap();
    db.import_file(
        &lines,
        &ImportOptions {
            kind: ImportKind::Table {
                name: "doc".into(),
                key: None,
            },
            format: Some(Format::JsonLines),
            on_conflict: OnConflict::Fail,
        },
    )
    .unwrap();
    assert_eq!(
        q(&db, "SELECT length(embedding) FROM doc", &[])[0][0],
        Value::from(7)
    );
}

#[test]
fn an_import_stores_the_type_of_the_index() {
    let dir = Dir::new("import");
    let db = db();
    let options = |format, on_conflict| ImportOptions {
        kind: ImportKind::Table {
            name: "doc".into(),
            key: None,
        },
        format,
        on_conflict,
    };
    let csv = dir.0.join("a.csv");
    std::fs::write(&csv, "id,embedding\n1,\"[1, 0, 0.1]\"\n2,\n").unwrap();
    db.import_file(&csv, &options(None, OnConflict::Fail))
        .unwrap();
    let lines = dir.0.join("b.jsonl");
    std::fs::write(
        &lines,
        "{\"id\": 3, \"embedding\": [0, 1, 0.1]}\n{\"id\": 1, \"embedding\": [0, 0, 1]}\n",
    )
    .unwrap();
    db.import_file(
        &lines,
        &options(Some(Format::JsonLines), OnConflict::Replace),
    )
    .unwrap();
    let columns = vec![
        ("id".to_owned(), ColumnType::Integer),
        ("embedding".to_owned(), ColumnType::Vector),
    ];
    let rows = vec![
        vec![4.into(), floats(&[0.5, 0.5, 0.1])],
        vec![5.into(), Value::Null],
    ];
    let tx = db.begin().unwrap();
    tx.import_rows(
        &mut Rows(columns.clone(), rows.into_iter()),
        &options(None, OnConflict::Fail),
    )
    .unwrap();
    tx.commit().unwrap();
    for (id, json) in [(1, "[0, 0, 1]"), (3, "[0, 1, 0.1]"), (4, "[0.5, 0.5, 0.1]")] {
        stored(&db, id, json);
    }
    assert_eq!(
        q(&db, "SELECT count(*) FROM doc WHERE embedding IS NULL", &[])[0][0],
        Value::from(2)
    );
    assert_eq!(
        q(&db, NEAREST, &[floats(&[0.0, 1.0, 0.1])])[0][0],
        Value::from(3)
    );
    let tx = db.begin().unwrap();
    let too_large = vec![vec![6.into(), floats(&[1e6, 0.0, 0.0])]];
    let e = tx
        .import_rows(
            &mut Rows(columns, too_large.into_iter()),
            &options(None, OnConflict::Fail),
        )
        .unwrap_err();
    assert!(
        e.to_string().contains("too large for a float16 vector"),
        "{e}"
    );
}

/// The type is the index's own: another process, and a key that is no integer, see it too, and a vector takes half the file.
#[test]
fn a_file_of_float16_vectors_is_half_as_large_and_opens_again() {
    let dir = Dir::new("file");
    let vector = |i: i64| -> Vec<f32> {
        (0..768)
            .map(|d| ((i * 7919 + d * 104_729) % 2_003) as f32 / 1_000.0 - 1.0)
            .collect()
    };
    let mut sizes = Vec::new();
    for t in ["float32", "float16"] {
        let file = dir.0.join(format!("{t}.db"));
        let db = Database::open(&file).unwrap();
        db.execute_batch("CREATE TABLE doc(id TEXT PRIMARY KEY, embedding BLOB)")
            .unwrap();
        db.execute(
            &format!(
                "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (dimensions = 768, type = '{t}')"
            ),
            &[],
        )
        .unwrap();
        db.transaction(|tx| {
            for i in 0..400 {
                tx.cypher(
                    "CREATE (:doc {id: $id, embedding: $v})",
                    &[("id", format!("k{i}").into()), ("v", floats(&vector(i)))],
                )?;
            }
            Ok(())
        })
        .unwrap();
        drop(db);
        let db = Database::open(&file).unwrap();
        db.cypher(
            "CREATE (:doc {id: 'new', embedding: $v})",
            &[("v", floats(&vector(1_000)))],
        )
        .unwrap();
        for (i, id) in [(1_000, "new"), (7, "k7")] {
            assert_eq!(
                q(&db, NEAREST, &[floats(&vector(i))])[0][0],
                Value::from(id)
            );
        }
        let bytes = q(
            &db,
            "SELECT max(length(embedding)), min(length(embedding)) FROM doc",
            &[],
        );
        let pages = q(
            &db,
            "SELECT sum(pgsize) / 401 FROM dbstat WHERE name = 'doc'",
            &[],
        );
        println!(
            "{t}: {:?} bytes a vector, {:?} bytes a row of the table",
            bytes[0], pages[0]
        );
        assert_eq!(bytes[0][0], bytes[0][1]);
        sizes.push(bytes[0][0].clone());
    }
    assert_eq!(sizes, [Value::from(3072), Value::from(1537)]);
}

/// The analytical copy holds the same bytes, and a read of the vectors has SQLite's answer.
#[cfg(feature = "analytics")]
#[test]
fn a_read_beside_the_copy_has_the_same_vectors() {
    let dir = Dir::new("copy");
    let db = Database::open(dir.0.join("a.db")).unwrap();
    db.execute_batch(TABLE).unwrap();
    db.execute(INDEX, &[]).unwrap();
    for i in 0..20 {
        db.cypher(
            "CREATE (:doc {id: $i, owner: 'a', embedding: $v})",
            &[("i", i.into()), ("v", list(&[0.1, 0.5, i as f64]))],
        )
        .unwrap();
    }
    let sql = "SELECT id, embedding FROM doc ORDER BY id";
    assert_eq!(
        db.analytical_internal(sql, &[]).unwrap().to_values(),
        q(&db, sql, &[])
    );
    use humemdb::Engine;
    for sql in [
        "SELECT id, embedding FROM doc ORDER BY id",
        "SELECT vector_to_json(embedding) FROM doc ORDER BY id",
    ] {
        let on = |e| db.query_on(sql, &[], e).unwrap().rows.to_values();
        assert_eq!(on(Engine::DuckDb), on(Engine::Sqlite), "{sql}");
    }
    for text in [
        "MATCH (d:doc) RETURN d.id AS id, d.embedding AS e ORDER BY id",
        "MATCH (d:doc) RETURN d.embedding AS e, count(*) AS n",
        "MATCH (d:doc) WHERE d.embedding IS NOT NULL RETURN d.owner AS o, count(d.embedding) AS n",
        "MATCH (d:doc) RETURN max(size(d.embedding)) AS n",
        "MATCH (d:doc) WHERE d.embedding = [0.1, 0.5, 3] RETURN count(*) AS n",
    ] {
        let on = |e| {
            let found = db.cypher_on(text, &[], e).unwrap();
            println!("{text}: {:?} {}", found.engine, found.reason);
            found.rows.to_values()
        };
        assert_eq!(on(Engine::DuckDb), on(Engine::Sqlite), "{text}");
    }
}

fn mixed_vectors() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB);
         CREATE TABLE note(id INTEGER PRIMARY KEY, embedding BLOB);
         CREATE TABLE p(id INTEGER PRIMARY KEY);
         CREATE TABLE pd(src INTEGER REFERENCES p(id), dst INTEGER REFERENCES doc(id), PRIMARY KEY(src, dst));
         CREATE TABLE pn(src INTEGER REFERENCES p(id), dst INTEGER REFERENCES note(id), PRIMARY KEY(src, dst));",
    )
    .unwrap();
    for sql in [
        "CREATE VECTOR INDEX dv ON doc(embedding) WITH (dimensions = 1)",
        "CREATE VECTOR INDEX nv ON note(embedding) WITH (dimensions = 1, type = 'float16')",
    ] {
        db.execute(sql, &[]).unwrap();
    }
    db.execute_batch(
        "INSERT INTO doc VALUES (1, vector_from_json('[0.1]'));
         INSERT INTO note VALUES (2, vector16('[0.1]'));
         INSERT INTO p VALUES (9);
         INSERT INTO pd VALUES (9, 1);
         INSERT INTO pn VALUES (9, 2);",
    )
    .unwrap();
    db
}

#[test]
fn unwinding_collected_nodes_preserves_the_precision_of_each_group() {
    let db = mixed_vectors();
    db.execute_batch(
        "UPDATE doc SET embedding=vector_from_json('[1]');
         UPDATE note SET embedding=vector16('[1]');",
    )
    .unwrap();
    for distinct in ["", "DISTINCT "] {
        for chain in ["", "MATCH (b:p)-[]->(x)"] {
            for key in ["", "n.id AS k, "] {
                let q = format!(
                    "MATCH (a:p)-[]->(n)
                     WITH n.embedding AS e, {key}collect({distinct}n) AS l
                     UNWIND l AS x {chain}
                     RETURN x.id AS id, e = [1.0001] AS b ORDER BY id"
                );
                assert_eq!(
                    cypher(&db, &q, &[]),
                    vec![
                        vec![Value::from(1), Value::from(false)],
                        vec![Value::from(2), Value::from(!key.is_empty())],
                    ],
                    "{q}"
                );
            }
        }
    }
}

/// Inside a CALL the rows of one precision are a group of one outer row, not of all of them.
#[test]
fn a_call_keeps_the_precision_of_each_outer_row() {
    let db = mixed_vectors();
    db.execute_batch(
        "UPDATE doc SET embedding=vector_from_json('[1]');
         UPDATE note SET embedding=vector16('[1]');
         INSERT INTO p VALUES (8);
         UPDATE pd SET src = 8;",
    )
    .unwrap();
    for distinct in ["", "DISTINCT "] {
        let q = format!(
            "MATCH (a:p)
             CALL (a) {{
                 MATCH (a)-[]->(n) WITH n.embedding AS e, collect({distinct}n) AS l
                 UNWIND l AS x MATCH (b:p)-[]->(x)
                 RETURN x.id AS id, e = [1.0001] AS same
             }}
             RETURN a.id AS a, id, same ORDER BY a"
        );
        assert_eq!(
            cypher(&db, &q, &[]),
            vec![
                vec![Value::from(8), Value::from(1), Value::from(false)],
                vec![Value::from(9), Value::from(2), Value::from(true)],
            ],
            "{q}"
        );
    }
}

#[test]
fn mixed_vectors_do_not_block_the_ordered_union_merge() {
    let db = mixed_vectors();
    let q = "MATCH (a:p)-[]->(n) RETURN n.id AS id, n.embedding AS e ORDER BY id LIMIT 10";
    let plan = db.explain(q, &[]).unwrap();
    let sql = plan.steps[0].sql.as_ref().unwrap();
    let steps = db
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values();
    assert!(
        steps
            .iter()
            .any(|row| row[3] == Value::from("MERGE (UNION ALL)")),
        "{sql}: {steps:?}"
    );
}

/// A variable may read vectors of either type. Each comparison uses the type of the row (#1135).
#[test]
fn mixed_vector_types_round_per_row() {
    let db = mixed_vectors();
    for test in [
        "n.embedding = [0.1]",
        "n.embedding IN [[0.1]]",
        "CASE n.embedding WHEN [0.1] THEN true ELSE false END",
        "[0.1] IN [n.embedding]",
        "CASE [0.1] WHEN n.embedding THEN true ELSE false END",
        "n.embedding IN $vs",
        "NOT n.embedding <> [0.1]",
    ] {
        let query = format!("MATCH (a:p)-[]->(n) WHERE {test} RETURN n.id AS id ORDER BY id");
        let vs = [("vs", Value::List(vec![list(&[0.1])]))];
        let params = if test.contains("$vs") { &vs[..] } else { &[] };
        assert_eq!(
            cypher(&db, &query, params),
            vec![vec![Value::from(1)], vec![Value::from(2)]],
            "{test}"
        );
    }
    // Aggregates in ORDER BY read the input expressions of the aliases.
    for key in ["max(id)", "count(CASE WHEN e = [0.100001] THEN 1 END)"] {
        let query = format!(
            "MATCH (a:p)-[]->(n) RETURN n.embedding AS e, n.id AS id, count(*) AS c ORDER BY {key}"
        );
        let rows = cypher(&db, &query, &[]);
        assert_eq!(rows[0][1], Value::from(1), "{key}");
        assert_eq!(rows[1][1], Value::from(2), "{key}");
    }
    // Close enough for float16 only, even after the vector passes through WITH.
    let rows = cypher(
        &db,
        "MATCH (a:p)-[]->(n) WITH n.id AS id, n.embedding AS e
         RETURN id, e = [0.100001] AS found ORDER BY id",
        &[],
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::from(1), Value::from(false)],
            vec![Value::from(2), Value::from(true)],
        ]
    );
    for query in [
        "MATCH (a:p)-[]->(n) RETURN n.embedding AS e ORDER BY e = [0.100001] DESC",
        "MATCH (a:p)-[]->(n) RETURN DISTINCT n.embedding AS e ORDER BY e = [0.100001] DESC",
        "MATCH (a:p)-[]->(n) RETURN n.embedding AS e, count(*) AS c ORDER BY e = [0.100001] DESC",
    ] {
        let rows = cypher(&db, query, &[]);
        assert_eq!(rows.len(), 2, "{query}");
        assert_eq!(rows[0][0], list(&[0.099975586]), "{query}");
        assert_eq!(rows[1][0], list(&[0.1]), "{query}");
    }
    db.execute_batch(
        "UPDATE doc SET embedding = vector_from_json('[1]');
         UPDATE note SET embedding = vector16('[1]');",
    )
    .unwrap();
    for query in [
        "MATCH (a:p)-[]->(n) RETURN n.embedding AS e, n.embedding = [1.0001] AS b, count(*) AS c ORDER BY b",
        "MATCH (a:p)-[]->(n) WITH n.embedding AS e RETURN e, e = [1.0001] AS b, count(*) AS c ORDER BY b",
        "MATCH (a:p)-[]->(n) WITH DISTINCT n.embedding AS e, n.embedding = [1.0001] AS b
         RETURN e, b, count(*) AS c ORDER BY b",
    ] {
        assert_eq!(
            cypher(&db, query, &[]),
            vec![
                vec![list(&[1.0]), Value::from(false), Value::from(1)],
                vec![list(&[1.0]), Value::from(true), Value::from(1)],
            ],
            "{query}"
        );
    }
    let rows = cypher(
        &db,
        "MATCH (a:p)-[]->(n) WITH DISTINCT n.embedding AS e RETURN e = [1.0001]",
        &[],
    );
    assert_eq!(rows, vec![vec![Value::from(false)]]);
    for order in ["ASC", "DESC"] {
        let query = format!(
            "MATCH (a:p)-[]->(n) WITH n ORDER BY n.id {order} LIMIT 2
             RETURN n.embedding AS e, CASE WHEN n.embedding = [1.0001] THEN count(*) ELSE 0 END AS c"
        );
        assert_eq!(
            cypher(&db, &query, &[]),
            vec![vec![list(&[1.0]), Value::from(0)]]
        );
    }
    for (query, expected) in [
        (
            "MATCH (a:p)-[]->(n) RETURN n.embedding AS e ORDER BY e = [0.1]",
            vec![vec![list(&[1.0])]; 2],
        ),
        (
            "MATCH (a:p)-[]->(n) RETURN DISTINCT n.embedding AS e ORDER BY e = [0.1]",
            vec![vec![list(&[1.0])]],
        ),
        (
            "MATCH (a:p)-[]->(n) RETURN n.embedding AS e, count(*) AS c ORDER BY e = [0.1]",
            vec![vec![list(&[1.0]), Value::from(2)]],
        ),
    ] {
        assert_eq!(cypher(&db, query, &[]), expected, "{query}");
    }
}

#[test]
fn mixed_vectors_on_foreign_key_relationships() {
    for ty in ["BLOB", "TEXT"] {
        let value_type = if ty == "BLOB" {
            ValueType::Bytes
        } else {
            ValueType::String
        };
        let db = foreign_key_graph(&[("doc", "BY_D"), ("note", "BY_N")], value_type);
        db.execute_batch(&format!(
            "CREATE TABLE p(id INTEGER PRIMARY KEY);
         CREATE TABLE doc(id INTEGER PRIMARY KEY, owner INTEGER REFERENCES p(id), embedding {ty});
         CREATE TABLE note(id INTEGER PRIMARY KEY, owner INTEGER REFERENCES p(id), embedding {ty});
         INSERT INTO p VALUES (9);
         INSERT INTO doc VALUES (1, 9, vector_from_json('[0.1]'));
         INSERT INTO note VALUES (2, 9, vector16('[0.1]'));"
        ))
        .unwrap();
        for sql in [
            "CREATE VECTOR INDEX dv ON doc(embedding) WITH (dimensions = 1)",
            "CREATE VECTOR INDEX nv ON note(embedding) WITH (dimensions = 1, type = 'float16')",
        ] {
            db.execute(sql, &[]).unwrap();
        }
        let rows = cypher(
            &db,
            "MATCH (x)-[r]->(o:p) WHERE r.embedding = [0.1] RETURN x.id AS id ORDER BY id",
            &[],
        );
        assert_eq!(rows, vec![vec![Value::from(1)], vec![Value::from(2)]]);
        let rows = cypher(
            &db,
            "MATCH (x)-[r]->(o:p) RETURN r.embedding AS e ORDER BY x.id",
            &[],
        );
        assert_eq!(rows, vec![vec![list(&[0.1])], vec![list(&[0.099975586])]]);
    }
}

#[test]
fn grouped_exists_and_count_read_the_inner_rows() {
    let db = mixed_vectors();
    for test in [
        "EXISTS { MATCH (a)-[]->(n) WHERE n.embedding = [0.1] }",
        "COUNT { MATCH (a)-[]->(n) WHERE n.embedding = [0.1] } = 2",
    ] {
        let query = format!("MATCH (a:p) RETURN a, CASE WHEN {test} THEN count(*) ELSE 0 END AS c");
        assert_eq!(cypher(&db, &query, &[])[0][1], Value::from(1), "{query}");
    }
}

#[test]
fn grouped_vector_membership() {
    let db = mixed_vectors();
    let query = "MATCH (a:p)-[]->(n) RETURN n.embedding AS e, CASE WHEN n.embedding IN $vs THEN count(*) ELSE 0 END AS c";
    let vs = [("vs", Value::List(vec![list(&[0.1])]))];
    let rows = cypher(&db, query, &vs);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row[1] == Value::from(1)));
    db.execute_batch(
        "UPDATE doc SET embedding = vector_from_json('[1]');
         UPDATE note SET embedding = vector16('[1]');",
    )
    .unwrap();
    let vs = [("vs", Value::List(vec![list(&[1.0001])]))];
    assert_eq!(
        cypher(&db, query, &vs),
        vec![vec![list(&[1.0]), Value::from(0)]]
    );
    // Inside count() each row still uses its own precision.
    let query = "MATCH (a:p)-[]->(n) RETURN n.embedding AS e,
         count(CASE WHEN n.embedding IN $vs THEN 1 END) AS c";
    assert_eq!(
        cypher(&db, query, &vs),
        vec![vec![list(&[1.0]), Value::from(1)]]
    );
}

#[test]
fn grouped_vector_quantifiers_and_comprehensions() {
    let db = mixed_vectors();
    for test in [
        "any(x IN [[0.1]] WHERE x = n.embedding)",
        "size([x IN [[0.1]] WHERE x = n.embedding | x]) = 1",
    ] {
        let query =
            format!("MATCH (a:p)-[]->(n) RETURN n.embedding AS e, count(*) > 0 AND {test} AS b");
        let rows = cypher(&db, &query, &[]);
        assert_eq!(rows.len(), 2, "{query}");
        assert!(
            rows.iter().all(|row| row[1] == Value::from(true)),
            "{query}"
        );
    }
}

#[test]
fn grouped_vector_order_by_property() {
    let db = mixed_vectors();
    db.execute_batch(
        "INSERT INTO doc VALUES (4, vector_from_json('[1]'));
         UPDATE pd SET dst = 4;
         UPDATE note SET embedding = vector16('[1]');
         INSERT INTO note VALUES (3, vector16('[1.0009765625]'));
         INSERT INTO pn VALUES (9, 3);",
    )
    .unwrap();
    let rows = cypher(
        &db,
        "MATCH (a:p)-[]->(n) RETURN n.embedding AS e, count(*) AS c
         ORDER BY count(CASE WHEN e = [1.0001] THEN 1 END) DESC, c ASC",
        &[],
    );
    assert_eq!(rows[0][1], Value::from(2));
    for order in ["ASC", "DESC"] {
        let query = |key| {
            format!(
                "MATCH (a:p)-[]->(n) WITH n ORDER BY n.id {order} LIMIT 3
             RETURN n.embedding AS e, min(n.id) AS m ORDER BY {key} = [1.0001] DESC, m DESC"
            )
        };
        let expected = vec![
            vec![list(&[1.0009766]), Value::from(3)],
            vec![list(&[1.0]), Value::from(2)],
        ];
        assert_eq!(cypher(&db, &query("e"), &[]), expected);
        assert_eq!(cypher(&db, &query("n.embedding"), &[]), expected, "{order}");
    }
}

/// A nested subject is compared separately with each WHEN, even when one is a vector (#1135).
#[test]
fn nested_case_rounds_only_beside_a_vector() {
    let db = mixed_vectors();
    let query = "MATCH (d:note)
        RETURN CASE CASE WHEN true THEN [1.0001] ELSE [2.0] END
          WHEN [1.0002] THEN 1
          WHEN d.embedding THEN 2
          ELSE 3 END AS c";
    assert_eq!(cypher(&db, query, &[]), vec![vec![Value::from(3)]]);
    db.execute("UPDATE note SET embedding = vector16('[1]')", &[])
        .unwrap();
    let query = "MATCH (d:note)
        RETURN CASE CASE WHEN true THEN [1.0001] ELSE [2.0] END
          WHEN [1.0002] THEN 1
          WHEN d.embedding THEN 2
          ELSE 3 END AS c";
    assert_eq!(cypher(&db, query, &[]), vec![vec![Value::from(2)]]);
    for (subject, when, expected) in [
        (
            "CASE WHEN d.id > 0 THEN d.embedding ELSE [5] END",
            "[1]",
            "list",
        ),
        (
            "CASE WHEN true THEN [1] ELSE [5] END",
            "coalesce(d.embedding, [5])",
            "list",
        ),
        (
            "CASE WHEN true THEN 'text' ELSE d.embedding END",
            "[1]",
            "none",
        ),
    ] {
        let query = format!(
            "MATCH (d:note) RETURN CASE {subject}
               WHEN {when} THEN 'list' WHEN d.embedding THEN 'vector' ELSE 'none' END AS r"
        );
        assert_eq!(
            cypher(&db, &query, &[]),
            vec![vec![Value::from(expected)]],
            "{query}"
        );
    }
}

#[test]
fn nested_case_uses_list_precision_for_a_case_result() {
    let db = mixed_vectors();
    let query = "MATCH (d:note) RETURN CASE CASE WHEN d.id > 0 THEN d.embedding ELSE [5] END
          WHEN [0.1] THEN 'list' WHEN d.embedding THEN 'vector' ELSE 'none' END AS r";
    assert_eq!(cypher(&db, query, &[]), vec![vec![Value::from("vector")]]);
}

#[test]
fn nested_case_preserves_the_sql_type_of_stored_text() {
    let db = mixed_vectors();
    db.execute("ALTER TABLE note ADD COLUMN name TEXT", &[])
        .unwrap();
    for (name, when, expected) in [
        ("'123'", "'123'", 1),
        ("'123'", "123", 0),
        ("'ada'", "null", 0),
        ("'true'", "'true'", 1),
        ("x'01'", "'x'", 0),
    ] {
        db.execute(&format!("UPDATE note SET name = {name}"), &[])
            .unwrap();
        let query = format!(
            "MATCH (d:note) RETURN CASE coalesce(d.name, d.embedding)
                    WHEN {when} THEN 1 ELSE 0 END AS r"
        );
        assert_eq!(
            cypher(&db, &query, &[]),
            vec![vec![Value::from(expected)]],
            "{name}: {query}"
        );
    }
}

#[test]
fn nested_case_keeps_the_kind_of_a_mixed_subject_against_columns() {
    let db = mixed_vectors();
    db.execute_batch(
        "ALTER TABLE note ADD COLUMN name TEXT;
         ALTER TABLE note ADD COLUMN num INTEGER;
         ALTER TABLE note ADD COLUMN meta JSON;
         UPDATE note SET embedding=vector16('[1]'), name='[1.0]', num=1, meta='[1.0 ]';",
    )
    .unwrap();
    let query = "MATCH (d:note) RETURN
        CASE coalesce(CASE WHEN d.id < 0 THEN d.embedding END, true)
             WHEN d.num THEN 1 ELSE 0 END AS a,
        CASE coalesce(CASE WHEN d.id > 0 THEN d.embedding END, 'x')
             WHEN d.name THEN 1 ELSE 0 END AS b,
        CASE [1] WHEN d.meta THEN 1 WHEN coalesce(d.embedding, 'x') THEN 2
             WHEN d.embedding THEN 3 ELSE 0 END AS c,
        CASE coalesce(CASE WHEN d.id > 0 THEN d.embedding END, 'x')
             WHEN d.meta THEN 1 ELSE 0 END AS e";
    assert_eq!(
        cypher(&db, query, &[]),
        vec![vec![0.into(), 0.into(), 1.into(), 1.into()]]
    );
}

#[test]
fn nested_case_checks_a_mixed_when_against_the_subject_kind() {
    let db = mixed_vectors();
    db.execute_batch(
        "ALTER TABLE note ADD COLUMN name TEXT;
         ALTER TABLE note ADD COLUMN num INTEGER;
         ALTER TABLE note ADD COLUMN meta JSON;
         UPDATE note SET embedding=vector16('[1]'), name='[1.0]', num=1, meta='[1.0 ]';",
    )
    .unwrap();
    let query = "MATCH (d:note) RETURN
        CASE d.num WHEN coalesce(CASE WHEN d.id < 0 THEN d.embedding END, true)
             THEN 1 ELSE 0 END AS a,
        CASE d.name WHEN coalesce(CASE WHEN d.id > 0 THEN d.embedding END, 'x')
             THEN 1 ELSE 0 END AS b,
        CASE d.meta WHEN coalesce(CASE WHEN d.id > 0 THEN d.embedding END, 'x')
             THEN 1 ELSE 0 END AS c,
        CASE CASE WHEN d.id > 0 THEN d.embedding ELSE d.name END
             WHEN [1] THEN 1 WHEN d.embedding THEN 2 ELSE 0 END AS e,
        CASE d.embedding WHEN coalesce(CASE WHEN d.id < 0 THEN d.embedding END, '[1.0]')
             THEN 1 ELSE 0 END AS f";
    assert_eq!(
        cypher(&db, query, &[]),
        vec![vec![0.into(), 0.into(), 1.into(), 1.into(), 0.into()]]
    );
}

#[test]
fn nested_case_preserves_jsonb_for_membership() {
    let db = mixed_vectors();
    db.execute_batch(
        "ALTER TABLE note ADD COLUMN meta JSON;
         UPDATE note SET embedding=vector16('[1]'), meta=jsonb('[1]');",
    )
    .unwrap();
    let q = "MATCH (d:note) RETURN CASE CASE WHEN true THEN [1] ELSE [2] END
                WHEN [9] THEN d.meta WHEN d.embedding THEN d.meta END IN [[1]] AS r";
    assert_eq!(cypher(&db, q, &[]), vec![vec![Value::from(true)]]);
}

#[test]
fn grouped_vector_case_checks_only_the_selected_aggregate() {
    let db = mixed_vectors();
    db.execute_batch(
        "ALTER TABLE doc ADD COLUMN w REAL;
         ALTER TABLE note ADD COLUMN w REAL;
         UPDATE note SET embedding=vector16('[1]'), w=1e308;
         INSERT INTO note SELECT 3, embedding, w FROM note;
         INSERT INTO pn VALUES (9,3);",
    )
    .unwrap();
    let q = "MATCH (a:p)-[]->(n) RETURN n.embedding AS e,
             CASE WHEN n.embedding = [5] THEN avg(n.w) ELSE 0.0 END AS v";
    let rows = cypher(&db, q, &[]);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row[1] == Value::from(0.0)));
}

#[test]
fn nested_case_leaves_an_unrelated_blob_alone() {
    let db = mixed_vectors();
    db.execute_batch("ALTER TABLE note ADD COLUMN meta JSON;")
        .unwrap();
    for stored in ["x'01'", "jsonb('[1]')", "CAST(x'ff' AS TEXT)"] {
        db.execute(&format!("UPDATE note SET meta={stored}"), &[])
            .unwrap();
        let query = "MATCH (d:note) RETURN
            CASE [1] WHEN d.meta THEN 1 WHEN coalesce(d.embedding, 'x') THEN 2 ELSE 0 END AS a,
            CASE CASE WHEN true THEN [1] ELSE [2] END
                WHEN d.meta THEN 1 WHEN d.embedding THEN 2 ELSE 0 END AS b,
            CASE CASE WHEN true THEN [1] ELSE [2] END
                WHEN d.meta THEN 1 WHEN coalesce(d.embedding, 'x') THEN 2 ELSE 0 END AS c,
            CASE CASE WHEN d.id > 0 THEN d.meta END
                WHEN [1] THEN 1 WHEN d.embedding THEN 2 ELSE 0 END AS e";
        assert_eq!(cypher(&db, query, &[]), vec![vec![Value::from(0); 4]]);
    }
}

#[test]
fn nested_case_does_not_infer_the_storage_class_from_column_affinity() {
    let db = mixed_vectors();
    db.execute_batch(
        "ALTER TABLE note ADD COLUMN name TEXT;
        ALTER TABLE note ADD COLUMN num INTEGER;
        ALTER TABLE note ADD COLUMN flag BOOLEAN;
        ALTER TABLE note ADD COLUMN meta JSON;
        UPDATE note SET embedding=NULL, name='abc', num='abc', flag='true', meta=x'01';",
    )
    .unwrap();
    let check = |subject: &str, when: &str, expected| {
        let query =
            format!("MATCH (d:note) RETURN CASE {subject} WHEN {when} THEN 1 ELSE 0 END AS r");
        assert_eq!(
            cypher(&db, &query, &[]),
            vec![vec![Value::from(expected)]],
            "{query}"
        );
    };
    check("coalesce(d.embedding, d.num)", "d.name", 1);
    check("coalesce(d.embedding, d.flag)", "false", 0);
    check("coalesce(d.embedding, 'x')", "d.meta", 0);
    db.execute("UPDATE note SET meta=jsonb('[1]')", &[])
        .unwrap();
    check("coalesce(d.embedding, 'x')", "d.meta", 0);
    db.execute("UPDATE note SET num=x'01', name=x'01'", &[])
        .unwrap();
    check("coalesce(d.embedding, d.num)", "1", 0);
    check("substring(d.name, 0)", "coalesce(d.embedding, 'x')", 0);
}

#[test]
fn nested_case_boolean_size() {
    let db = mixed_vectors();
    let mut e = "true".to_owned();
    for _ in 0..8 {
        e = format!("CASE {e} WHEN coalesce(d.embedding, true) THEN true ELSE false END");
    }
    let query = format!("MATCH (d:note) RETURN {e} AS r");
    let plan = db.explain(&query, &[]).unwrap();
    let len = plan.steps[0].sql.as_ref().unwrap().len();
    assert!(
        len < 32 * query.len(),
        "SQL grew to {len} for {} bytes",
        query.len()
    );
}

#[test]
fn nested_case_keeps_aggregate_scope_with_a_mixed_subject() {
    let db = mixed_vectors();
    db.execute("INSERT INTO note SELECT 3, embedding FROM note", &[])
        .unwrap();
    let query = "MATCH (d:note) RETURN d.embedding AS e,
        CASE coalesce(d.embedding, [5]) WHEN [9.0] THEN 0 ELSE count(*) END AS c";
    let rows = cypher(&db, query, &[]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], Value::from(2));
}

#[test]
fn nested_case_matches_a_mixed_when() {
    let db = mixed_vectors();
    let query = "MATCH (d:note) RETURN CASE CASE WHEN d.id > 0 THEN 'abc' ELSE 'x' END
        WHEN d.embedding THEN 1
        WHEN CASE WHEN d.id < 0 THEN d.embedding ELSE 'abc' END THEN 2
        ELSE 3 END AS r";
    assert_eq!(cypher(&db, query, &[]), vec![vec![Value::from(2)]]);
}

#[test]
fn nested_case_matches_a_mixed_alias() {
    let db = mixed_vectors();
    db.execute("UPDATE note SET embedding = NULL", &[]).unwrap();
    let query = "MATCH (d:note) WITH d, coalesce(d.embedding, 'abc') AS k
        RETURN CASE coalesce(d.embedding, 'abc') WHEN k THEN 1 ELSE 0 END AS r";
    assert_eq!(cypher(&db, query, &[]), vec![vec![Value::from(1)]]);
}

#[test]
fn nested_case_compares_the_vector_branch_of_a_mixed_result() {
    let db = mixed_vectors();
    db.execute("UPDATE note SET embedding = vector16('[1]')", &[])
        .unwrap();
    for (subject, expected) in [
        ("CASE WHEN d.id > 0 THEN d.embedding ELSE 0 END", "list"),
        ("CASE WHEN d.id > 0 THEN d.embedding ELSE true END", "list"),
        (
            "CASE WHEN d.id > 0 THEN d.embedding ELSE 'none' END",
            "list",
        ),
        ("CASE WHEN d.id < 0 THEN d.embedding ELSE '[1]' END", "text"),
        (
            "CASE WHEN d.id < 0 THEN d.embedding ELSE '[1.0]' END",
            "none",
        ),
        (
            "coalesce(CASE WHEN d.id < 0 THEN d.embedding END, '[1]')",
            "text",
        ),
        (
            "coalesce(CASE WHEN d.id > 0 THEN d.embedding END, '[1]')",
            "list",
        ),
    ] {
        let query = format!(
            "MATCH (d:note) RETURN CASE {subject}
          WHEN [1] THEN 'list' WHEN d.embedding THEN 'vector'
          WHEN '[1]' THEN 'text' ELSE 'none' END AS r"
        );
        assert_eq!(
            cypher(&db, &query, &[]),
            vec![vec![Value::from(expected)]],
            "{query}"
        );
    }
}

#[test]
fn mixed_vectors_foreign_key_order() {
    let db = foreign_key_graph(&[("doc", "BY_D")], ValueType::Bytes);
    db.execute_batch(
        "CREATE TABLE p(id INTEGER PRIMARY KEY);
         CREATE TABLE doc(id INTEGER PRIMARY KEY, owner INTEGER REFERENCES p(id), embedding BLOB);
         INSERT INTO p VALUES (9);
         INSERT INTO doc VALUES (1, 9, vector_from_json('[0.1]'));",
    )
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX dv ON doc(embedding) WITH (dimensions = 1)",
        &[],
    )
    .unwrap();
    let query = "MATCH (x)-[r:BY_D]->(o:p) RETURN x.id AS id ORDER BY r.embedding";
    let error = refused(db.cypher(query, &[]));
    assert!(error.contains("sort by numbers"), "{error}");
}

/// Aggregates of a nested CASE belong to the outer group, even when WHENs use different precisions.
#[test]
fn nested_case_keeps_aggregation_in_the_outer_query() {
    let db = db();
    db.execute(
        "INSERT INTO doc VALUES (1, 'ada', vector16('[1, 1, 2]')), (2, 'bob', vector16('[1, 1, 2]'))",
        &[],
    )
    .unwrap();
    for query in [
        "MATCH (d:doc) RETURN d.embedding AS e,
         CASE CASE WHEN true THEN [1,1,2] ELSE [2.0] END
          WHEN [9.0] THEN 0 WHEN d.embedding THEN count(*) ELSE -1 END AS c",
        "MATCH (d:doc) RETURN d.embedding AS e,
         CASE CASE WHEN count(*) = 2 THEN [1,1,2] ELSE [2.0] END
          WHEN [9.0] THEN 0 WHEN d.embedding THEN 2 ELSE -1 END AS c",
        "MATCH (d:doc) RETURN d.embedding AS e,
         CASE CASE WHEN true THEN [1.0,1.0,2.0] ELSE [2.0] END
          WHEN [9.0] THEN 0 WHEN d.embedding THEN count(*) ELSE -1 END AS c",
        "MATCH (d:doc) RETURN d.embedding AS e,
         CASE CASE WHEN count(*) = 2 THEN [1.0,1.0,2.0] ELSE [2.0] END
          WHEN [9.0] THEN 0 WHEN d.embedding THEN 2 ELSE -1 END AS c",
    ] {
        assert_eq!(
            cypher(&db, query, &[]),
            vec![vec![list(&[1.0, 1.0, 2.0]), Value::from(2)]],
            "{query}"
        );
    }
    let mut e = String::from("CASE WHEN count(*) = 2 THEN [1.0,1.0,2.0] ELSE [2.0] END");
    for _ in 0..25 {
        e = format!(
            "CASE {e} WHEN d.embedding THEN [1.0,1.0,2.0] WHEN [2.0] THEN [3.0] ELSE [4.0] END"
        );
    }
    let query = format!("MATCH (d:doc) RETURN d.embedding AS e, {e} AS c");
    let v = list(&[1.0, 1.0, 2.0]);
    assert_eq!(cypher(&db, &query, &[]), vec![vec![v.clone(), v]]);
    db.execute(
        "INSERT INTO doc VALUES (3, 'eve', vector16('[9, 0, 1]'))",
        &[],
    )
    .unwrap();
    for (subject, vector) in [
        ("[1,1,2]", "d.embedding"),
        ("[1.0,1.0,2.0]", "d.embedding"),
        ("[1.0,1.0,2.0]", "e"),
    ] {
        let query = format!(
            "MATCH (d:doc) RETURN d.embedding AS e, count(*) AS c
            ORDER BY CASE CASE WHEN count(*) = 2 THEN {subject} ELSE [2.0] END
              WHEN [9.0] THEN 0 WHEN {vector} THEN 1 ELSE 2 END, c ASC"
        );
        assert_eq!(
            cypher(&db, &query, &[]),
            vec![
                vec![list(&[1.0, 1.0, 2.0]), Value::from(2)],
                vec![list(&[9.0, 0.0, 1.0]), Value::from(1)],
            ],
            "{subject}"
        );
    }
}

/// `IN` and a simple `CASE` find what `=` finds, for vectors of both types (#1129).
#[test]
fn in_and_case_compare_a_vector_as_equals_does() {
    for t in ["float32", "float16"] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB, other BLOB)")
            .unwrap();
        for (column, t) in [("embedding", t), ("other", "float16")] {
            db.execute(
                &format!("CREATE VECTOR INDEX doc_{column} ON doc({column}) WITH (metric = 'cosine', dimensions = 2, type = '{t}')"),
                &[],
            )
            .unwrap();
        }
        let v = Value::List(vec![Value::Real(0.123456789012), Value::from(1)]);
        let other = Value::List(vec![Value::Real(0.5), Value::from(1)]);
        // a list that only a float16 vector rounds to the numbers of `v`
        let near = Value::List(vec![Value::Real(0.12346), Value::from(1)]);
        db.cypher(
            "CREATE (:doc {id: 1, embedding: $v, other: $w})",
            &[("v", v.clone()), ("w", other.clone())],
        )
        .unwrap();
        for test in [
            "d.embedding = $v",
            "$v = d.embedding",
            "d.embedding IN [$w, $v]",
            "d.embedding IN $vs",
            "d.embedding IN [x IN $vs | x]",
            "$v IN [d.embedding]",
            "CASE d.embedding WHEN $w THEN false WHEN $v THEN true ELSE false END",
            "CASE $v WHEN d.embedding THEN true ELSE false END",
            "NOT d.embedding IN [$w]",
            "NOT d.embedding IN $ws",
            "CASE d.embedding WHEN d.embedding THEN true END",
            "CASE CASE d.embedding WHEN $v THEN $v END WHEN d.embedding THEN true ELSE false END",
            // each pair is compared for itself: two lists that round to one vector are not equal
            "NOT $v IN [$near, d.other]",
            "$v IN [$near, d.other, d.embedding]",
            "CASE $v WHEN $near THEN false WHEN d.other THEN false WHEN d.embedding THEN true END",
            "NOT d.embedding IN [d.other]",
            // the JSON type of a mixed CASE is that of the branch it takes
            "(CASE d.embedding WHEN $v THEN 1 ELSE 'no' END) = 1",
            "(CASE $v WHEN d.embedding THEN 1 ELSE 'no' END) = 1",
            // a string is no vector
            "NOT d.embedding = '[0.123456789012,1]'",
            "NOT d.embedding IN ['[0.123456789012,1]']",
            "NOT d.embedding IN ['[0.123456789012,1]', $w]",
            "NOT d.embedding IN [trim('[0.123456789012,1]')]",
            "CASE d.embedding WHEN trim('[0.123456789012,1]') THEN false ELSE true END",
            "CASE d.embedding WHEN '[0.123456789012,1]' THEN false ELSE true END",
        ] {
            let params: Vec<(&str, Value)> = [
                ("v", v.clone()),
                ("w", other.clone()),
                ("near", near.clone()),
                ("vs", Value::List(vec![other.clone(), v.clone()])),
                ("ws", Value::List(vec![other.clone()])),
            ]
            .into_iter()
            .filter(|(n, _)| {
                test.split(|c: char| !c.is_ascii_alphanumeric() && c != '$')
                    .any(|w| w.strip_prefix('$') == Some(n))
            })
            .collect();
            let q = format!("MATCH (d:doc) RETURN {test} AS found");
            assert_eq!(
                cypher(&db, &q, &params)[0][0],
                Value::from(true),
                "{t}: {test}"
            );
        }
    }
}

/// A long list beside a vector stays one flat `IN`, and a JSON column with blanks around its list equals the vector (#1129).
#[test]
fn a_long_list_and_a_list_with_blanks_are_compared_with_a_vector() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB, meta JSON);
         CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', dimensions = 2);
         INSERT INTO doc VALUES (1, vector_from_json('[1,2]'), ' [1, 2] ');",
    )
    .unwrap();
    let mut items: Vec<String> = (0..1500).map(|i| format!("[{i}, 7]")).collect();
    let found = |test: &str| {
        cypher(&db, &format!("MATCH (d:doc) RETURN {test} AS found"), &[])[0][0].clone()
    };
    assert_eq!(found("d.embedding = d.meta"), Value::from(true));
    assert_eq!(
        found(&format!("d.embedding IN [{}]", items.join(", "))),
        Value::from(false)
    );
    items.push("[1, 2]".into());
    assert_eq!(
        found(&format!("d.embedding IN [{}]", items.join(", "))),
        Value::from(true)
    );
}

/// Text that the query gives stays text through a `WITH`, a stored text that holds a list is a list, and `CASE`s inside each
/// other do not double the statement with each level.
#[test]
fn text_keeps_its_kind_and_nested_cases_stay_small_beside_a_vector() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB, tags TEXT);
         CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', dimensions = 2);
         INSERT INTO doc VALUES (1, vector_from_json('[1,2]'), '[1, 2]');",
    )
    .unwrap();
    for (test, want) in [
        ("WITH d, '[1,2]' AS s RETURN d.embedding IN [s] AS r", false),
        ("WITH d, d.tags AS s RETURN d.embedding IN [s] AS r", true),
        ("RETURN d.embedding IN [d.tags] AS r", true),
        (
            "RETURN CASE coalesce(d.tags, d.embedding) WHEN d.embedding THEN true ELSE false END AS r",
            true,
        ),
        (
            "RETURN CASE d.tags WHEN d.embedding THEN true WHEN coalesce(d.embedding, 'x') THEN false ELSE false END AS r",
            true,
        ),
    ] {
        let r = cypher(&db, &format!("MATCH (d:doc) {test}"), &[]);
        assert_eq!(r[0][0], Value::from(want), "{test}");
    }
    let mut e = String::from("[1, 2]");
    for _ in 0..25 {
        e = format!("CASE {e} WHEN d.embedding THEN [1, 2] WHEN [2] THEN [3] ELSE [4] END");
    }
    let r = cypher(&db, &format!("MATCH (d:doc) RETURN {e} = [1, 2] AS r"), &[]);
    assert_eq!(r[0][0], Value::from(true));
    db.execute("UPDATE doc SET tags=x'01'", &[]).unwrap();
    let r = cypher(
        &db,
        "MATCH (d:doc) RETURN CASE d.tags WHEN coalesce(d.embedding, 'x') THEN 1 ELSE 0 END AS r",
        &[],
    );
    assert_eq!(r[0][0], Value::from(0));
}

/// An `IN` in an `IN`, many times, stays as large as its text: what the outer ones test is a
/// boolean, which no stored vector equals.
#[test]
fn nested_in_tests_with_a_vector_stay_small() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB);
         INSERT INTO doc VALUES (1, vector16('[1, 2]'));",
    )
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX dv ON doc(embedding) WITH (dimensions = 2, type = 'float16')",
        &[],
    )
    .unwrap();
    for (subject, list) in [
        ("true", "[true, d.embedding]"),
        ("'a'", "['a', true, 1, d.embedding]"),
        ("coalesce($x, d.embedding)", "[true, d.embedding]"),
    ] {
        let mut test = format!("({subject} IN {list})");
        for _ in 0..40 {
            test = format!("({test} IN {list})");
        }
        let start = std::time::Instant::now();
        let query = format!("MATCH (d:doc) RETURN {test} AS found");
        let rows = db.cypher(&query, &[("x", Value::Null)]).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(
            start.elapsed().as_secs() < 5,
            "{subject} {:?}",
            start.elapsed()
        );
    }
}
