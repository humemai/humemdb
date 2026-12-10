//! The traversal indexes (#510): the columns that join a node to a relationship, in both
//! directions, follow from the mapping alone. SQLite indexes neither a foreign-key column nor the
//! second column of a composite key, so a traversal that runs one way by an index runs the other
//! way by a scan. `CREATE PROPERTY GRAPH` makes the missing ones, and an inferred mapping gets one
//! notice that names them. This module does no I/O: the caller reads the indexes of its tables
//! and runs the statements it is handed.

use std::collections::BTreeSet;

use crate::mapping::{
    Mapping, NodeSource, RelationshipOrigin, RelationshipSource, ValueType, json_strings,
};
use crate::render::quote;

/// The kind that the record ([`crate::mapping::RECORD_TABLE`]) gives HumemDB's own traversal
/// indexes, so that dropping the graph finds them.
pub const RECORD_KIND: &str = "TRAVERSAL";

/// One index of a table, as SQLite lists it: its key columns in order. Partial indexes and
/// indexes on expressions are left out by the caller, and the primary key is given as a unique
/// index (a rowid alias has none in SQLite).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexInfo {
    pub table: String,
    pub columns: Vec<String>,
    pub unique: bool,
}

/// An index to make: `columns` of `table` hold the reference of a relationship.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Traversal {
    pub table: String,
    pub columns: Vec<String>,
    /// The types of the relationships that join on these columns.
    pub rel_types: Vec<String>,
}

impl Traversal {
    /// The name of the index in SQLite and in the record: the names that read well, and a hash of
    /// the table and the columns (FNV-1a over the parts and a separator), so that `a_b(c)` and
    /// `a(b_c)` never share a name.
    pub fn name(&self) -> String {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for part in std::iter::once(&self.table).chain(&self.columns) {
            for byte in part.to_ascii_lowercase().bytes().chain([0u8]) {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(0x0100_0000_01b3);
            }
        }
        format!(
            "humemdb_traversal_{}_{}_{:08x}",
            self.table,
            self.columns.join("_"),
            hash & 0xffff_ffff
        )
    }

    /// The statement that makes the index.
    pub fn create_sql(&self) -> String {
        let columns: Vec<String> = self.columns.iter().map(|c| quote(c)).collect();
        format!(
            "CREATE INDEX IF NOT EXISTS main.{} ON {} ({})",
            quote(&self.name()),
            quote(&self.table),
            columns.join(", ")
        )
    }

    /// The statement that records the index as HumemDB's own, run before [`Self::create_sql`]:
    /// an index of the same name that the user made first is never recorded, so dropping the
    /// graph never drops it.
    pub fn record_sql(&self) -> String {
        let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
        let name = self.name();
        format!(
            "INSERT OR IGNORE INTO {} (name, kind, entity, tbl, columns, similarity, dimensions, \
             tokenizer, type, object, sql) SELECT {}, {}, {}, {}, {}, NULL, NULL, NULL, 'index', \
             {}, {} WHERE NOT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = {} COLLATE NOCASE)",
            crate::mapping::RECORD_TABLE,
            lit(&name),
            lit(RECORD_KIND),
            lit(self.rel_types.first().map_or("", String::as_str)),
            lit(&self.table),
            lit(&json_strings(&self.columns)),
            lit(&name),
            lit(&self.create_sql()),
            lit(&name),
        )
    }
}

/// A referenced key of a node table that no unique index or primary key covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnkeyedKey {
    pub table: String,
    pub label: String,
    /// The properties of the key columns, as Cypher names them.
    pub properties: Vec<String>,
}

impl UnkeyedKey {
    /// The Cypher statement that makes the key unique, with every name written as the parser
    /// reads it (a name that is not a plain identifier goes in backticks).
    pub fn constraint(&self) -> String {
        let ident = |s: &str| {
            let plain = s
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            if plain {
                s.to_owned()
            } else {
                format!("`{}`", s.replace('`', "``"))
            }
        };
        let on: Vec<String> = self
            .properties
            .iter()
            .map(|p| format!("n.{}", ident(p)))
            .collect();
        let on = match on.as_slice() {
            [one] => one.clone(),
            more => format!("({})", more.join(", ")),
        };
        format!(
            "CREATE CONSTRAINT {} IF NOT EXISTS FOR (n:{}) REQUIRE {on} IS UNIQUE",
            ident(&format!("{}_{}", self.label, self.properties.join("_"))),
            ident(&self.label)
        )
    }
}

/// What a mapping lacks over a set of indexes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Gap {
    pub missing: Vec<Traversal>,
    pub unkeyed: Vec<UnkeyedKey>,
}

fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn same_columns(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y))
}

/// The columns that hold the references of a relationship, in the table that holds them: the
/// edge table, or for a foreign key the table of the node that carries it (whose start is its own
/// key, which is indexed already).
fn reference_columns(r: &RelationshipSource) -> [(&str, &[String]); 2] {
    let table = match &r.origin {
        RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
            table.as_str()
        }
    };
    [
        (table, r.from.columns.as_slice()),
        (table, r.to.columns.as_slice()),
    ]
}

/// What `mapping` lacks over `indexes`: the traversal indexes to make, and the referenced keys
/// that are not unique. `tables` are the real tables of the database, since a view takes no
/// index.
pub fn gap(mapping: &Mapping, tables: &[String], indexes: &[IndexInfo]) -> Gap {
    let mut out = Gap::default();
    let covered = |table: &str, columns: &[String]| {
        indexes.iter().any(|i| {
            same(&i.table, table) && i.columns.len() >= columns.len() && {
                same_columns(&i.columns[..columns.len()], columns)
            }
        })
    };
    for r in &mapping.relationships {
        for (table, columns) in reference_columns(r) {
            if columns.is_empty()
                || !tables.iter().any(|t| same(t, table))
                || covered(table, columns)
            {
                continue;
            }
            match out
                .missing
                .iter_mut()
                .find(|m| same(&m.table, table) && same_columns(&m.columns, columns))
            {
                Some(m) => {
                    if !m.rel_types.contains(&r.rel_type) {
                        m.rel_types.push(r.rel_type.clone());
                    }
                }
                None => out.missing.push(Traversal {
                    table: table.to_owned(),
                    columns: columns.to_vec(),
                    rel_types: vec![r.rel_type.clone()],
                }),
            }
        }
        for end in [&r.from, &r.to] {
            let unique = |table: &str, columns: &[String]| {
                indexes.iter().any(|i| {
                    i.unique
                        && same(&i.table, table)
                        && i.columns.len() == columns.len()
                        && columns.iter().all(|c| i.columns.iter().any(|x| same(x, c)))
                })
            };
            if end.referenced.is_empty()
                || !tables.iter().any(|t| same(t, &end.table))
                || unique(&end.table, &end.referenced)
            {
                continue;
            }
            let Some(node) = mapping.nodes.iter().find(|n| same(&n.table, &end.table)) else {
                continue;
            };
            let properties: Vec<String> = end
                .referenced
                .iter()
                .map(|c| {
                    node.properties
                        .iter()
                        .find(|p| same(&p.column, c))
                        .map_or(c.clone(), |p| p.name.clone())
                })
                .collect();
            let key = UnkeyedKey {
                table: end.table.clone(),
                label: node.labels.first().cloned().unwrap_or_default(),
                properties,
            };
            if !out.unkeyed.contains(&key) {
                out.unkeyed.push(key);
            }
        }
    }
    out
}

/// The SQL that makes a table of relationships of `rel_type` from the rows of `start` to the
/// rows of `end`, with the index of its second end: the key of the table leads with the first, so
/// a traversal runs by an index both ways. A refusal hands it out (#510).
pub fn relationship_table(rel_type: &str, start: &NodeSource, end: &NodeSource) -> String {
    let end_of = |node: &NodeSource, prefix: &str| -> (Vec<String>, Vec<String>) {
        let mut own = Vec::new();
        for column in &node.key {
            let sql_type = match node
                .properties
                .iter()
                .find(|p| same(&p.column, column))
                .map(|p| p.value_type)
            {
                Some(ValueType::Integer) => " INTEGER",
                Some(ValueType::String) => " TEXT",
                _ => "",
            };
            let name = if node.key.len() == 1 {
                prefix.to_owned()
            } else {
                format!("{prefix}_{column}")
            };
            own.push(format!("{}{sql_type}", quote(&name)));
        }
        let names = (0..node.key.len())
            .map(|i| {
                if node.key.len() == 1 {
                    prefix.to_owned()
                } else {
                    format!("{prefix}_{}", node.key[i])
                }
            })
            .collect();
        (own, names)
    };
    let (src_defs, src_names) = end_of(start, "src");
    let (dst_defs, dst_names) = end_of(end, "dst");
    let list = |names: &[String]| {
        names
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let reference = |node: &NodeSource| format!("{} ({})", quote(&node.table), list(&node.key));
    let table = Traversal {
        table: rel_type.to_owned(),
        columns: dst_names.clone(),
        rel_types: Vec::new(),
    };
    format!(
        "CREATE TABLE {t} ({}, {}, FOREIGN KEY ({}) REFERENCES {}, FOREIGN KEY ({}) REFERENCES {}, \
         PRIMARY KEY ({}, {})); CREATE INDEX {} ON {t} ({})",
        src_defs.join(", "),
        dst_defs.join(", "),
        list(&src_names),
        reference(start),
        list(&dst_names),
        reference(end),
        list(&src_names),
        list(&dst_names),
        quote(&format!("{rel_type}_{}", dst_names.join("_"))),
        list(&table.columns),
        t = quote(rel_type),
    )
}

/// The one notice of an inferred mapping, or `None` when nothing is lacking: which traversal
/// columns have no index, and the one step that makes them all.
pub fn notice(gap: &Gap) -> Option<String> {
    if gap.missing.is_empty() && gap.unkeyed.is_empty() {
        return None;
    }
    let mut text = String::new();
    if !gap.missing.is_empty() {
        let list: BTreeSet<String> = gap
            .missing
            .iter()
            .map(|m| format!("{}({})", m.table, m.columns.join(", ")))
            .collect();
        text.push_str(&format!(
            "the columns that join a node to a relationship have no index, so a traversal over \
             them scans the table: {}; run the statement that conn.property_graph() returns \
             (Database::property_graph in Rust): CREATE PROPERTY GRAPH pins this mapping and \
             makes these indexes",
            list.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    if !gap.unkeyed.is_empty() {
        if !text.is_empty() {
            text.push_str("; ");
        }
        let fixes: Vec<String> = gap.unkeyed.iter().map(UnkeyedKey::constraint).collect();
        text.push_str(&format!(
            "a key that a relationship references has no unique index: run {}",
            fixes.join(" and ")
        ));
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::{Catalog, Column, ForeignKey, Table};

    fn table(name: &str, columns: &[&str], key: &[&str]) -> Table {
        Table {
            name: name.into(),
            columns: columns
                .iter()
                .map(|c| Column {
                    name: (*c).into(),
                    declared_type: "INTEGER".into(),
                })
                .collect(),
            primary_key: key.iter().map(|c| (*c).into()).collect(),
            ..Table::default()
        }
    }

    fn catalog() -> Catalog {
        let mut person = table("person", &["id", "city_id"], &["id"]);
        person.foreign_keys.push(ForeignKey {
            columns: vec!["city_id".into()],
            table: "city".into(),
            referenced: vec!["id".into()],
            enforced: true,
        });
        let mut knows = table("knows", &["src", "dst"], &["src", "dst"]);
        for c in ["src", "dst"] {
            knows.foreign_keys.push(ForeignKey {
                columns: vec![c.into()],
                table: "person".into(),
                referenced: vec!["id".into()],
                enforced: true,
            });
        }
        Catalog {
            tables: vec![table("city", &["id"], &["id"]), person, knows],
        }
    }

    fn pk(table: &str, columns: &[&str]) -> IndexInfo {
        IndexInfo {
            table: table.into(),
            columns: columns.iter().map(|c| (*c).into()).collect(),
            unique: true,
        }
    }

    #[test]
    fn the_foreign_key_and_the_second_key_column_lack_an_index() {
        let c = catalog();
        let m = Mapping::infer(&c).unwrap().mapping;
        let names: Vec<String> = c.tables.iter().map(|t| t.name.clone()).collect();
        let indexes = [
            pk("city", &["id"]),
            pk("person", &["id"]),
            pk("knows", &["src", "dst"]),
        ];
        let g = gap(&m, &names, &indexes);
        let made: Vec<(&str, Vec<&str>)> = g
            .missing
            .iter()
            .map(|t| {
                (
                    t.table.as_str(),
                    t.columns.iter().map(String::as_str).collect(),
                )
            })
            .collect();
        assert_eq!(made, [("knows", vec!["dst"]), ("person", vec!["city_id"])]);
        assert!(g.unkeyed.is_empty());
        // an index on the leading column that the user made is used, not repeated
        let mut have = indexes.to_vec();
        have.push(IndexInfo {
            table: "person".into(),
            columns: vec!["city_id".into(), "id".into()],
            unique: false,
        });
        have.push(pk("knows", &["dst"]));
        assert_eq!(gap(&m, &names, &have), Gap::default());
        assert!(notice(&Gap::default()).is_none());
    }

    #[test]
    fn a_referenced_key_that_is_not_unique_gets_the_constraint() {
        let c = catalog();
        let m = Mapping::infer(&c).unwrap().mapping;
        let names: Vec<String> = c.tables.iter().map(|t| t.name.clone()).collect();
        let g = gap(&m, &names, &[]);
        let text = notice(&g).unwrap();
        assert!(
            text.contains("person(city_id)")
                && text.contains("knows(src)")
                && text.contains("knows(dst)"),
            "{text}"
        );
        assert!(
            text.contains(
                "CREATE CONSTRAINT city_id IF NOT EXISTS FOR (n:city) REQUIRE n.id IS UNIQUE"
            ),
            "{text}"
        );
        assert!(text.contains("conn.property_graph()"));
    }

    #[test]
    fn the_suggested_constraint_quotes_names_that_are_not_identifiers() {
        let key = UnkeyedKey {
            table: "city data".into(),
            label: "city data".into(),
            properties: vec!["postal code".into()],
        };
        assert_eq!(
            key.constraint(),
            "CREATE CONSTRAINT `city data_postal code` IF NOT EXISTS FOR (n:`city data`) REQUIRE n.`postal code` IS UNIQUE"
        );
    }
}
