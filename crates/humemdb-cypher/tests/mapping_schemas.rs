//! Mapping inference on the SQLite schemas of the mapping note (`docs/research/cypher-mapping.md`,
//! figures in `docs/research/experiments/cypher/results/infer.json`): Chinook and TPC-H, written
//! here from their published SQLite DDL, keys and foreign keys only plus a few columns.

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
fn an_override_can_still_make_partsupp_a_relationship() {
    let o = [Override::AsRelationship {
        table: "PARTSUPP".into(),
        rel_type: "SUPPLIES".into(),
        from_columns: vec!["PS_SUPPKEY".into()],
    }];
    let inf = Mapping::infer_with(&tpch(), &o).unwrap();
    let m = &inf.mapping;
    assert_eq!(m.nodes.len(), 7);
    let t = types(m);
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
    let o = [Override::Key {
        table: "REGION".into(),
        columns: vec!["R_REGIONKEY".into()],
    }];
    let inf = Mapping::infer_with(&c, &o).unwrap();
    assert_eq!(
        inf.mapping
            .nodes
            .iter()
            .map(|n| n.labels.join(":"))
            .collect::<Vec<_>>(),
        ["REGION"]
    );
}

#[test]
fn overrides_rename_flip_and_turn_a_table_into_a_relationship() {
    let o = [
        Override::Label {
            table: "Employee".into(),
            label: "Person".into(),
        },
        Override::RelationshipType {
            from: "ReportsTo".into(),
            to: "REPORTS_TO".into(),
        },
        Override::PropertyName {
            owner: "Track".into(),
            column: "Bytes".into(),
            name: "size".into(),
        },
        Override::AsRelationship {
            table: "InvoiceLine".into(),
            rel_type: "BOUGHT".into(),
            from_columns: vec!["InvoiceId".into()],
        },
        Override::Flip {
            rel_type: "PlaylistTrack".into(),
        },
    ];
    let m = Mapping::infer_with(&chinook(), &o).unwrap().mapping;
    let t = types(&m);
    for want in [
        "REPORTS_TO:Person->Person",
        "SupportRepId:Customer->Person",
        "BOUGHT:Invoice->Track",
        "PlaylistTrack:Track->Playlist",
    ] {
        assert!(t.contains(&want.to_string()), "{want} in {t:?}");
    }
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
    let o = [Override::AsRelationship {
        table: "knows".into(),
        rel_type: "knows".into(),
        from_columns: vec!["a".into()],
    }];
    let m = Mapping::infer_with(&c, &o).unwrap().mapping;
    assert_eq!(types(&m), ["knows:person->person"]);
    assert_eq!(
        m.relationships[0]
            .properties
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "since"]
    );
}

#[test]
fn a_table_may_carry_several_labels_and_a_label_several_tables() {
    // Customer and Employee both become Person; Employee is also Staff (decided 2026-11-30, #102)
    let o = [
        Override::Labels {
            table: "Customer".into(),
            labels: vec!["Person".into(), "Customer".into()],
        },
        Override::Labels {
            table: "Employee".into(),
            labels: vec!["Person".into(), "Staff".into()],
        },
    ];
    let m = Mapping::infer_with(&chinook(), &o).unwrap().mapping;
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
    let o = [Override::Key {
        table: "Nope".into(),
        columns: vec![],
    }];
    assert_eq!(
        Mapping::infer_with(&chinook(), &o),
        Err(MappingError::UnknownTable("Nope".into()))
    );
    let o = [Override::Flip {
        rel_type: "Nope".into(),
    }];
    assert_eq!(
        Mapping::infer_with(&chinook(), &o),
        Err(MappingError::UnknownRelationshipType("Nope".into()))
    );
    let o = [Override::AsRelationship {
        table: "Track".into(),
        rel_type: "x".into(),
        from_columns: vec!["AlbumId".into()],
    }];
    assert_eq!(
        Mapping::infer_with(&chinook(), &o),
        Err(MappingError::NotTwoForeignKeys("Track".into()))
    );
}
