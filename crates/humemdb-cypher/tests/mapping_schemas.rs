//! Mapping inference on the SQLite schemas of the mapping note (`docs/research/cypher-mapping.md`,
//! figures in `docs/research/experiments/cypher/results/infer.json`): Chinook and TPC-H, written
//! here from their published SQLite DDL, keys and foreign keys only plus a few columns.

use humemdb_cypher::graph_ddl::{self, Statement};
use humemdb_cypher::mapping::*;

fn cols(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

/// `fks`: (columns, referenced table, referenced columns).
fn table(
    name: &str,
    columns: &[(&str, &str)],
    pk: &[&str],
    fks: &[(&[&str], &str, &[&str])],
) -> Table {
    Table {
        name: name.into(),
        columns: columns
            .iter()
            .map(|(n, t)| Column {
                name: n.to_string(),
                declared_type: t.to_string(),
            })
            .collect(),
        primary_key: cols(pk),
        unique: vec![],
        foreign_keys: fks
            .iter()
            .map(|(c, t, r)| ForeignKey {
                columns: cols(c),
                table: t.to_string(),
                referenced: cols(r),
                enforced: false,
            })
            .collect(),
    }
}

const I: &str = "INTEGER";
const S: &str = "NVARCHAR(200)";

fn chinook() -> Catalog {
    Catalog {
        tables: vec![
            table(
                "Album",
                &[("AlbumId", I), ("Title", S), ("ArtistId", I)],
                &["AlbumId"],
                &[(&["ArtistId"], "Artist", &["ArtistId"])],
            ),
            table(
                "Artist",
                &[("ArtistId", I), ("Name", S)],
                &["ArtistId"],
                &[],
            ),
            table(
                "Customer",
                &[("CustomerId", I), ("FirstName", S), ("SupportRepId", I)],
                &["CustomerId"],
                &[(&["SupportRepId"], "Employee", &["EmployeeId"])],
            ),
            table(
                "Employee",
                &[
                    ("EmployeeId", I),
                    ("LastName", S),
                    ("ReportsTo", I),
                    ("BirthDate", "DATETIME"),
                ],
                &["EmployeeId"],
                &[(&["ReportsTo"], "Employee", &["EmployeeId"])],
            ),
            table("Genre", &[("GenreId", I), ("Name", S)], &["GenreId"], &[]),
            table(
                "Invoice",
                &[
                    ("InvoiceId", I),
                    ("CustomerId", I),
                    ("Total", "NUMERIC(10,2)"),
                ],
                &["InvoiceId"],
                &[(&["CustomerId"], "Customer", &["CustomerId"])],
            ),
            table(
                "InvoiceLine",
                &[
                    ("InvoiceLineId", I),
                    ("InvoiceId", I),
                    ("TrackId", I),
                    ("UnitPrice", "NUMERIC(10,2)"),
                    ("Quantity", I),
                ],
                &["InvoiceLineId"],
                &[
                    (&["InvoiceId"], "Invoice", &["InvoiceId"]),
                    (&["TrackId"], "Track", &["TrackId"]),
                ],
            ),
            table(
                "MediaType",
                &[("MediaTypeId", I), ("Name", S)],
                &["MediaTypeId"],
                &[],
            ),
            table(
                "Playlist",
                &[("PlaylistId", I), ("Name", S)],
                &["PlaylistId"],
                &[],
            ),
            table(
                "PlaylistTrack",
                &[("PlaylistId", I), ("TrackId", I)],
                &["PlaylistId", "TrackId"],
                &[
                    (&["PlaylistId"], "Playlist", &["PlaylistId"]),
                    (&["TrackId"], "Track", &["TrackId"]),
                ],
            ),
            table(
                "Track",
                &[
                    ("TrackId", I),
                    ("Name", S),
                    ("AlbumId", I),
                    ("MediaTypeId", I),
                    ("GenreId", I),
                    ("Bytes", I),
                ],
                &["TrackId"],
                &[
                    (&["AlbumId"], "Album", &["AlbumId"]),
                    (&["MediaTypeId"], "MediaType", &["MediaTypeId"]),
                    (&["GenreId"], "Genre", &["GenreId"]),
                ],
            ),
        ],
    }
}

fn tpch() -> Catalog {
    Catalog {
        tables: vec![
            table(
                "REGION",
                &[("R_REGIONKEY", I), ("R_NAME", "CHAR(25)")],
                &["R_REGIONKEY"],
                &[],
            ),
            table(
                "NATION",
                &[("N_NATIONKEY", I), ("N_REGIONKEY", I)],
                &["N_NATIONKEY"],
                &[(&["N_REGIONKEY"], "REGION", &["R_REGIONKEY"])],
            ),
            table(
                "PART",
                &[("P_PARTKEY", I), ("P_NAME", "VARCHAR(55)")],
                &["P_PARTKEY"],
                &[],
            ),
            table(
                "SUPPLIER",
                &[("S_SUPPKEY", I), ("S_NATIONKEY", I)],
                &["S_SUPPKEY"],
                &[(&["S_NATIONKEY"], "NATION", &["N_NATIONKEY"])],
            ),
            table(
                "PARTSUPP",
                &[
                    ("PS_PARTKEY", I),
                    ("PS_SUPPKEY", I),
                    ("PS_AVAILQTY", I),
                    ("PS_SUPPLYCOST", "DECIMAL(15,2)"),
                ],
                &["PS_PARTKEY", "PS_SUPPKEY"],
                &[
                    (&["PS_PARTKEY"], "PART", &["P_PARTKEY"]),
                    (&["PS_SUPPKEY"], "SUPPLIER", &["S_SUPPKEY"]),
                ],
            ),
            table(
                "CUSTOMER",
                &[("C_CUSTKEY", I), ("C_NATIONKEY", I)],
                &["C_CUSTKEY"],
                &[(&["C_NATIONKEY"], "NATION", &["N_NATIONKEY"])],
            ),
            table(
                "ORDERS",
                &[("O_ORDERKEY", I), ("O_CUSTKEY", I)],
                &["O_ORDERKEY"],
                &[(&["O_CUSTKEY"], "CUSTOMER", &["C_CUSTKEY"])],
            ),
            table(
                "LINEITEM",
                &[
                    ("L_ORDERKEY", I),
                    ("L_PARTKEY", I),
                    ("L_SUPPKEY", I),
                    ("L_LINENUMBER", I),
                    ("L_QUANTITY", "DECIMAL(15,2)"),
                ],
                &["L_ORDERKEY", "L_LINENUMBER"],
                &[
                    (&["L_ORDERKEY"], "ORDERS", &["O_ORDERKEY"]),
                    (
                        &["L_PARTKEY", "L_SUPPKEY"],
                        "PARTSUPP",
                        &["PS_PARTKEY", "PS_SUPPKEY"],
                    ),
                ],
            ),
        ],
    }
}

/// What `CREATE PROPERTY GRAPH` makes of the inferred mapping of `catalog`.
fn declared(catalog: &Catalog, ddl: &str) -> Result<Mapping, humemdb_cypher::Message> {
    let Statement::Create { graph, .. } = graph_ddl::parse(ddl)? else {
        panic!("not a CREATE PROPERTY GRAPH: {ddl}");
    };
    let inferred = Mapping::infer(catalog).unwrap().mapping;
    graph_ddl::resolve(&graph, catalog, &inferred)
}

fn types(m: &Mapping) -> Vec<String> {
    let labels = |table: &str| m.nodes[m.node_of(table).unwrap()].labels.join(":");
    let mut t: Vec<_> = m
        .relationships
        .iter()
        .map(|r| {
            format!(
                "{}:{}->{}",
                r.rel_type,
                labels(&r.from.table),
                labels(&r.to.table)
            )
        })
        .collect();
    t.sort();
    t
}

#[test]
fn chinook_matches_the_research_counts() {
    let inf = Mapping::infer(&chinook()).unwrap();
    let m = &inf.mapping;
    // infer.json, chinook/sqlite: 10 vertex tables, 1 edge table, 9 foreign key edges, 1 ambiguous
    assert_eq!(m.nodes.len(), 10);
    let tables = m
        .relationships
        .iter()
        .filter(|r| matches!(r.origin, RelationshipOrigin::Table { .. }))
        .count();
    assert_eq!((tables, m.relationships.len() - tables), (1, 9));
    assert!(inf.notes.contains(&Note::Ambiguous {
        table: "InvoiceLine".into()
    }));
    assert!(inf.notes.contains(&Note::GuessedDirection {
        rel_type: "PlaylistTrack".into(),
        table: "PlaylistTrack".into()
    }));
    let t = types(m);
    assert!(
        t.contains(&"ReportsTo:Employee->Employee".to_string()),
        "{t:?}"
    );
    assert!(
        t.contains(&"PlaylistTrack:Playlist->Track".to_string()),
        "{t:?}"
    );
    let track = m.nodes.iter().find(|n| n.labels == ["Track"]).unwrap();
    assert_eq!(
        track
            .properties
            .iter()
            .find(|p| p.name == "Bytes")
            .unwrap()
            .value_type,
        ValueType::Integer
    );
    let invoice = m.nodes.iter().find(|n| n.labels == ["Invoice"]).unwrap();
    assert_eq!(
        invoice
            .properties
            .iter()
            .find(|p| p.name == "Total")
            .unwrap()
            .value_type,
        ValueType::Float
    );
}

#[test]
fn tpch_keeps_partsupp_a_node_because_lineitem_references_it() {
    let inf = Mapping::infer(&tpch()).unwrap();
    let m = &inf.mapping;
    // Rule 2 as changed on 2026-11-30 (docs/research/cypher-mapping.md): PARTSUPP has the shape
    // of a junction table, but LINEITEM references it, so it stays a node and no relationship is
    // lost. infer.json (the older rule) has 7 vertex tables, 1 edge table, 6 foreign key edges.
    assert_eq!(m.nodes.len(), 8);
    assert!(
        m.relationships
            .iter()
            .all(|r| matches!(r.origin, RelationshipOrigin::ForeignKey { .. }))
    );
    assert_eq!(m.relationships.len(), 8);
    assert!(inf.notes.contains(&Note::ReferencedJunction {
        table: "PARTSUPP".into(),
        referenced_by: vec!["LINEITEM".into()],
    }));
    assert!(inf.notes.contains(&Note::Ambiguous {
        table: "LINEITEM".into()
    }));
    assert!(
        !inf.notes
            .iter()
            .any(|n| matches!(n, Note::TargetNotANode { .. }))
    );
    let t = types(m);
    for want in [
        "PARTSUPP:LINEITEM->PARTSUPP",
        "PS_PARTKEY:PARTSUPP->PART",
        "PS_SUPPKEY:PARTSUPP->SUPPLIER",
    ] {
        assert!(t.contains(&want.to_string()), "{want} not in {t:?}");
    }
}

#[test]
fn a_declaration_can_still_make_partsupp_a_relationship() {
    let m = declared(
        &tpch(),
        "CREATE PROPERTY GRAPH g VERTEX TABLES (PART, SUPPLIER)
         EDGE TABLES (PARTSUPP SOURCE KEY (PS_SUPPKEY) REFERENCES SUPPLIER (S_SUPPKEY)
                      DESTINATION KEY (PS_PARTKEY) REFERENCES PART (P_PARTKEY) LABEL SUPPLIES)",
    )
    .unwrap();
    assert_eq!(m.nodes.len(), 7);
    let t = types(&m);
    assert!(t.contains(&"SUPPLIES:SUPPLIER->PART".to_string()), "{t:?}");
    // the reference from LINEITEM has no node to end at any more, so it goes with the node
    assert!(!t.iter().any(|x| x.contains("PARTSUPP")), "{t:?}");
}

#[test]
fn a_table_without_a_key_is_reported_and_a_declared_key_maps_it() {
    // DuckDB's TPC-H generator declares no keys at all
    let mut c = tpch();
    for t in &mut c.tables {
        t.primary_key.clear();
        t.foreign_keys.clear();
    }
    let inf = Mapping::infer(&c).unwrap();
    assert!(inf.mapping.nodes.is_empty());
    assert_eq!(
        inf.notes
            .iter()
            .filter(|n| matches!(n, Note::NoKey { .. }))
            .count(),
        8
    );
    let m = declared(
        &c,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (REGION KEY (R_REGIONKEY))",
    )
    .unwrap();
    assert_eq!(
        m.nodes
            .iter()
            .map(|n| n.labels.join(":"))
            .collect::<Vec<_>>(),
        ["REGION"]
    );
    // without the KEY the table has none to map by, and the error says so
    let e = declared(&c, "CREATE PROPERTY GRAPH g VERTEX TABLES (REGION)").unwrap_err();
    assert!(e.contains("add KEY (column, ...)"), "{e}");
}

#[test]
fn a_declaration_renames_flips_and_turns_a_table_into_a_relationship() {
    let m = declared(
        &chinook(),
        "CREATE PROPERTY GRAPH g
         VERTEX TABLES (
           Employee LABEL Person,
           Track PROPERTIES (TrackId, Name, AlbumId, MediaTypeId, GenreId, Bytes AS size) LABEL Track
         )
         EDGE TABLES (
           Employee AS reports_to SOURCE KEY (EmployeeId) REFERENCES Employee (EmployeeId)
             DESTINATION KEY (ReportsTo) REFERENCES Employee (EmployeeId)
             NO PROPERTIES LABEL REPORTS_TO,
           InvoiceLine SOURCE KEY (InvoiceId) REFERENCES Invoice (InvoiceId)
             DESTINATION KEY (TrackId) REFERENCES Track (TrackId)
             PROPERTIES (InvoiceLineId, UnitPrice, Quantity) LABEL BOUGHT,
           PlaylistTrack SOURCE KEY (TrackId) REFERENCES Track (TrackId)
             DESTINATION KEY (PlaylistId) REFERENCES Playlist (PlaylistId)
         )",
    )
    .unwrap();
    let t = types(&m);
    for want in [
        "REPORTS_TO:Person->Person",
        "SupportRepId:Customer->Person",
        "BOUGHT:Invoice->Track",
        "PlaylistTrack:Track->Playlist",
    ] {
        assert!(t.contains(&want.to_string()), "{want} in {t:?}");
    }
    // Employee's inferred ReportsTo is replaced, not kept beside the declared one
    assert!(!t.iter().any(|x| x.starts_with("ReportsTo:")), "{t:?}");
    assert_eq!(m.nodes.len(), 9);
    assert!(!t.iter().any(|x| x.contains("InvoiceLine")), "{t:?}");
    let bought = m
        .relationships
        .iter()
        .find(|r| r.rel_type == "BOUGHT")
        .unwrap();
    assert_eq!(
        bought
            .properties
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        ["InvoiceLineId", "UnitPrice", "Quantity"]
    );
    assert!(
        m.nodes
            .iter()
            .any(|n| n.labels == ["Track"] && n.properties.iter().any(|p| p.name == "size"))
    );
}

#[test]
fn the_architecture_example_with_its_own_key_needs_a_declaration() {
    // person(id) and knows(id, a, b, since): knows has a key of its own, so it stays a node
    let c = Catalog {
        tables: vec![
            table("person", &[("id", I), ("name", "TEXT")], &["id"], &[]),
            table(
                "knows",
                &[("id", I), ("a", I), ("b", I), ("since", I)],
                &["id"],
                &[(&["a"], "person", &["id"]), (&["b"], "person", &["id"])],
            ),
        ],
    };
    let inf = Mapping::infer(&c).unwrap();
    assert!(inf.notes.contains(&Note::Ambiguous {
        table: "knows".into()
    }));
    let m = declared(
        &c,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (person)
         EDGE TABLES (knows SOURCE KEY (a) REFERENCES person (id)
                      DESTINATION KEY (b) REFERENCES person (id) PROPERTIES (id, since))",
    )
    .unwrap();
    assert_eq!(types(&m), ["knows:person->person"]);
    assert_eq!(
        m.relationships[0]
            .properties
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "since"]
    );
    // the standard's default is every column, the ends' columns too
    let all = declared(
        &c,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (person)
         EDGE TABLES (knows SOURCE KEY (a) REFERENCES person (id)
                      DESTINATION KEY (b) REFERENCES person (id))",
    )
    .unwrap();
    assert_eq!(all.relationships[0].properties.len(), 4);
}

#[test]
fn a_table_may_carry_several_labels_and_a_label_several_tables() {
    // Customer and Employee both become Person; Employee is also Staff (decided 2026-11-30, #102)
    let m = declared(
        &chinook(),
        "CREATE PROPERTY GRAPH g VERTEX TABLES (
           Customer LABEL Person LABEL Customer,
           Employee LABEL Person LABEL Staff)",
    )
    .unwrap();
    let tables = |label: &str| -> Vec<&str> {
        m.sources_of(label)
            .map(|i| m.nodes[i].table.as_str())
            .collect()
    };
    assert_eq!(tables("Person"), ["Customer", "Employee"]);
    assert_eq!(tables("Staff"), ["Employee"]);
    assert!(tables("Employee").is_empty());
    // relationship ends name the table, so a label change leaves them as they were
    let t = types(&m);
    assert!(
        t.contains(&"SupportRepId:Person:Customer->Person:Staff".to_string()),
        "{t:?}"
    );
    // a row has one set of properties, so labels with different lists are refused
    let e = declared(
        &chinook(),
        "CREATE PROPERTY GRAPH g VERTEX TABLES (
           Customer LABEL Person PROPERTIES (CustomerId) LABEL Customer PROPERTIES (FirstName))",
    )
    .unwrap_err();
    assert!(e.contains("different PROPERTIES"), "{e}");
}

#[test]
fn a_table_is_one_node_source_with_a_label() {
    let mut m = Mapping::infer(&chinook()).unwrap().mapping;
    let mut twice = m.nodes[0].clone();
    twice.labels = vec!["Other".into()];
    m.nodes.push(twice);
    assert_eq!(
        m.validate(&chinook()),
        Err(MappingError::DuplicateTable(m.nodes[0].table.clone()))
    );
    m.nodes.pop();
    m.nodes[0].labels.clear();
    assert_eq!(
        m.validate(&chinook()),
        Err(MappingError::NoLabel(m.nodes[0].table.clone()))
    );
}

#[test]
fn errors_name_what_is_missing() {
    let e = declared(&chinook(), "CREATE PROPERTY GRAPH g VERTEX TABLES (Nope)").unwrap_err();
    assert!(
        e.contains("the table Nope does not exist") && e.contains("Album"),
        "{e}"
    );
    let e = declared(
        &chinook(),
        "CREATE PROPERTY GRAPH g VERTEX TABLES (Album PROPERTIES (Nope))",
    )
    .unwrap_err();
    assert!(e.contains("has no column Nope"), "{e}");
    // an edge ends at a vertex table of the graph
    let e = declared(
        &chinook(),
        "CREATE PROPERTY GRAPH g VERTEX TABLES (Album)
         EDGE TABLES (Track SOURCE KEY (AlbumId) REFERENCES Album (AlbumId)
                      DESTINATION KEY (GenreId) REFERENCES Nope (GenreId))",
    )
    .unwrap_err();
    assert!(
        e.contains("not a vertex table") && e.contains("Nope"),
        "{e}"
    );
    // two foreign keys to one table: the columns must be named
    let c = Catalog {
        tables: vec![
            table("person", &[("id", I)], &["id"], &[]),
            table(
                "knows",
                &[("a", I), ("b", I)],
                &["a", "b"],
                &[(&["a"], "person", &["id"]), (&["b"], "person", &["id"])],
            ),
        ],
    };
    let e = declared(
        &c,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (person)
         EDGE TABLES (knows SOURCE person DESTINATION person)",
    )
    .unwrap_err();
    assert!(
        e.contains("SOURCE KEY (column) REFERENCES person (id)"),
        "{e}"
    );
    // the name of an entry is its alias or its table, once
    let e = declared(
        &chinook(),
        "CREATE PROPERTY GRAPH g VERTEX TABLES (Employee)
         EDGE TABLES (Employee SOURCE KEY (EmployeeId) REFERENCES Employee (EmployeeId)
                      DESTINATION KEY (ReportsTo) REFERENCES Employee (EmployeeId))",
    )
    .unwrap_err();
    assert!(e.contains("give one of them an alias"), "{e}");
}

#[test]
fn the_mapping_reads_back_as_the_ddl_that_makes_it() {
    for catalog in [chinook(), tpch()] {
        let inferred = Mapping::infer(&catalog).unwrap().mapping;
        let ddl = graph_ddl::render("g", &inferred, &catalog);
        let Statement::Create { graph, .. } =
            graph_ddl::parse(&ddl).unwrap_or_else(|e| panic!("{e}\n{ddl}"))
        else {
            panic!()
        };
        let back = graph_ddl::resolve(&graph, &catalog, &Mapping::default())
            .unwrap_or_else(|e| panic!("{e}\n{ddl}"));
        let sorted = |m: &Mapping| {
            let mut nodes = m.nodes.clone();
            nodes.sort_by(|a, b| a.table.cmp(&b.table));
            let mut rels = m.relationships.clone();
            rels.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            (nodes, rels)
        };
        assert_eq!(sorted(&back), sorted(&inferred), "{ddl}");
    }
}

#[test]
fn a_declared_type_reads_back_as_a_cast() {
    let c = Catalog {
        tables: vec![table(
            "event",
            &[("id", I), ("day", "TEXT"), ("tags", "TEXT")],
            &["id"],
            &[],
        )],
    };
    let m = declared(
        &c,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (event
           PROPERTIES (id, CAST(day AS DATE) AS day, CAST(tags AS JSON) AS tags) LABEL Event)",
    )
    .unwrap();
    let types: Vec<_> = m.nodes[0].properties.iter().map(|p| p.value_type).collect();
    assert_eq!(
        types,
        [ValueType::Integer, ValueType::Date, ValueType::Json]
    );
    let ddl = graph_ddl::render("g", &m, &c);
    assert!(ddl.contains("CAST(day AS DATE) AS day"), "{ddl}");
    assert!(ddl.contains("CAST(tags AS JSON) AS tags"), "{ddl}");
    assert!(!ddl.contains("CAST(id"), "{ddl}");
}

#[test]
fn a_label_column_and_a_json_column_compile_to_a_test_and_json_extract() {
    let c = Catalog {
        tables: vec![table(
            "thing",
            &[
                ("id", I),
                ("kind", "TEXT"),
                ("props", "TEXT"),
                ("title", "TEXT"),
            ],
            &["id"],
            &[],
        )],
    };
    let ddl = "CREATE PROPERTY GRAPH g VERTEX TABLES (thing LABEL Thing PROPERTIES (id, title)
        DYNAMIC LABEL (kind) DYNAMIC PROPERTIES (props))";
    let m = declared(&c, ddl).unwrap();
    assert_eq!(m.dynamic["thing"].label.as_deref(), Some("kind"));
    assert_eq!(m.dynamic["thing"].properties.as_deref(), Some("props"));
    let sql = |q: &str| {
        let p = humemdb_cypher::compile(
            q,
            &m,
            humemdb_cypher::Dialect::Sqlite,
            &humemdb_cypher::Options::default(),
        )
        .unwrap();
        match &p.steps[0] {
            humemdb_cypher::Step::Query { sql, .. } => sql.clone(),
            other => panic!("{other:?}"),
        }
    };
    let s = sql("MATCH (p:Person) WHERE p.age > 3 RETURN p.name");
    // the column is read in the scan and tested by the label, and a property that the mapping
    // does not list is read from the JSON column
    assert!(
        s.contains("\"n7\".\"kind\"") || s.contains(".\"kind\""),
        "{s}"
    );
    assert!(s.contains("= 'Person'"), "{s}");
    assert!(
        s.contains("json_extract(") && s.contains("'$.\"age\"'"),
        "{s}"
    );
    // the mapping's own label tests nothing
    assert!(!sql("MATCH (t:Thing) RETURN t.title").contains("kind"));
    // the DDL reads back as the same text
    let back = graph_ddl::render("g", &m, &c);
    assert!(
        back.contains("DYNAMIC LABEL (kind) DYNAMIC PROPERTIES (props)"),
        "{back}"
    );
    assert_eq!(declared(&c, &back).unwrap().dynamic, m.dynamic);
}
