//! The traversal indexes (#510): the columns that join a node to a relationship, in both
//! directions, follow from the mapping alone. SQLite indexes neither a foreign-key column nor the
//! second column of a composite key, so a traversal that runs one way by an index runs the other
//! way by a scan. An index of an edge table holds both ends, one end first: a hop then reads the
//! far end from the index, and a pattern that closes a cycle finds its edge by one search.
//! `CREATE PROPERTY GRAPH` makes the missing ones, and an inferred mapping gets one notice that
//! names the columns with no index at all. This module does no I/O: the caller reads the indexes
//! of its tables and runs the statements it is handed.

use std::collections::BTreeSet;

use crate::mapping::{Mapping, RelationshipOrigin, RelationshipSource, json_strings};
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

/// An index to make on `table`: `columns` start with the reference of a relationship, and on an
/// edge table go on with the reference of its other end.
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

/// A name as the Cypher parser reads it: a plain identifier as it is, any other in backticks with
/// embedded backticks doubled.
pub fn ident(s: &str) -> String {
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
}

/// A referenced key of a node table that no unique index or primary key covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnkeyedKey {
    pub table: String,
    pub label: String,
    /// The key columns, as SQL names them.
    pub columns: Vec<String>,
    /// The properties of the key columns, as Cypher names them.
    pub properties: Vec<String>,
}

impl UnkeyedKey {
    /// The Cypher statement that makes the key unique, with every name written as the parser
    /// reads it (a name that is not a plain identifier goes in backticks).
    pub fn constraint(&self) -> String {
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
    /// The references, as `table(columns)`, that no index leads with, so a traversal over them
    /// scans the table.
    pub unindexed: BTreeSet<String>,
    pub unkeyed: Vec<UnkeyedKey>,
}

fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn same_columns(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y))
}

/// The columns of the index of one end of an edge table: that end, then the columns of the other
/// end that are not among them (two composite keys can share a column).
pub(crate) fn both_ends(near: &[String], far: &[String]) -> Vec<String> {
    let mut columns = near.to_vec();
    for c in far {
        if !columns.iter().any(|x| same(x, c)) {
            columns.push(c.clone());
        }
    }
    columns
}

/// The columns of a reference, and the columns that its index must lead with.
type Reference<'a> = (&'a [String], Vec<String>);

/// The table that holds the references of a relationship (the edge table, or for a foreign key
/// the table of the node that carries it), and for each end the columns of its reference and the
/// columns its index must lead with. On an edge table those are both ends. A foreign key needs no
/// more than the reference, and neither does an edge table with an end that is a key of its own:
/// that end reaches one row.
fn reference_columns<'a>(
    r: &'a RelationshipSource,
    indexes: &[IndexInfo],
) -> (&'a str, [Reference<'a>; 2]) {
    let (from, to) = (r.from.columns.as_slice(), r.to.columns.as_slice());
    let alone = (from, from.to_vec());
    let other = (to, to.to_vec());
    match &r.origin {
        RelationshipOrigin::Table { table, .. } => {
            let key = |end: &[String]| {
                indexes.iter().any(|i| {
                    i.unique
                        && same(&i.table, table)
                        && i.columns.iter().all(|c| end.iter().any(|x| same(x, c)))
                })
            };
            if key(from) || key(to) {
                (table, [alone, other])
            } else {
                (
                    table,
                    [(from, both_ends(from, to)), (to, both_ends(to, from))],
                )
            }
        }
        RelationshipOrigin::ForeignKey { table } => (table, [alone, other]),
    }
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
        let (table, ends) = reference_columns(r, indexes);
        for (reference, columns) in ends {
            if reference.is_empty() || !tables.iter().any(|t| same(t, table)) {
                continue;
            }
            if !covered(table, reference) {
                out.unindexed
                    .insert(format!("{table}({})", reference.join(", ")));
            }
            if covered(table, &columns) {
                continue;
            }
            match out
                .missing
                .iter_mut()
                .find(|m| same(&m.table, table) && same_columns(&m.columns, &columns))
            {
                Some(m) => {
                    if !m.rel_types.contains(&r.rel_type) {
                        m.rel_types.push(r.rel_type.clone());
                    }
                }
                None => out.missing.push(Traversal {
                    table: table.to_owned(),
                    columns,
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
                columns: end.referenced.clone(),
                properties,
            };
            if !out.unkeyed.contains(&key) {
                out.unkeyed.push(key);
            }
        }
    }
    out
}

/// The most indexes one notice names, so that a large schema does not give a huge one.
const SHOWN: usize = 10;

/// The one notice of an inferred mapping, or `None` when nothing is lacking: which traversal
/// columns have no index, and the `CREATE INDEX` statements that make them. An index on one end
/// alone, as an older HumemDB or the user made it, gets no notice: no traversal scans by it.
/// `taken` are the names the schema has, which an index must not repeat, and `quote` writes a
/// name as SQL reads it.
pub fn notice(gap: &Gap, taken: &[String], quote: impl Fn(&str) -> String) -> Option<String> {
    if gap.unindexed.is_empty() && gap.unkeyed.is_empty() {
        return None;
    }
    let mut text = String::new();
    if !gap.unindexed.is_empty() {
        // the missing indexes that lead with a column nothing serves
        let lacking: Vec<&Traversal> = gap
            .missing
            .iter()
            // a unique constraint the notice asks for makes this index itself, and is refused
            // when the index is there first
            .filter(|m| {
                !gap.unkeyed.iter().any(|k| {
                    same(&k.table, &m.table)
                        && k.columns.len() == m.columns.len()
                        && k.columns.iter().zip(&m.columns).all(|(a, b)| same(a, b))
                })
            })
            .filter(|m| {
                (1..=m.columns.len()).any(|n| {
                    let reference = format!("{}({})", m.table, m.columns[..n].join(", "));
                    gap.unindexed.contains(&reference)
                })
            })
            .collect();
        let mut list: Vec<&str> = gap
            .unindexed
            .iter()
            .take(SHOWN)
            .map(String::as_str)
            .collect();
        let more = gap.unindexed.len() - list.len();
        let others = format!("and {more} more");
        if more > 0 {
            list.push(&others);
        }
        let mut names: Vec<String> = Vec::new();
        let statements: Vec<String> = lacking
            .iter()
            .take(SHOWN)
            .map(|m| {
                let mut plain = format!("{}_{}", m.table, m.columns.join("_"));
                // SQLite reserves these names, which a table named sqlite would give
                if plain.get(..7).is_some_and(|p| same(p, "sqlite_")) {
                    plain = format!("index_{plain}");
                }
                let mut name = plain.clone();
                let mut n = 1;
                while taken.iter().chain(&names).any(|t| same(t, &name)) {
                    n += 1;
                    name = format!("{plain}_{n}");
                }
                names.push(name.clone());
                let columns: Vec<String> = m.columns.iter().map(|c| quote(c)).collect();
                format!(
                    "CREATE INDEX IF NOT EXISTS main.{} ON {} ({})",
                    quote(&name),
                    quote(&m.table),
                    columns.join(", ")
                )
            })
            .collect();
        text.push_str(&format!(
            "the columns that join a node to a relationship have no index, so a traversal over \
             them scans the table: {}",
            list.join(", ")
        ));
        if !statements.is_empty() {
            text.push_str(&format!("; run as SQL: {}", statements.join("; ")));
        }
        let more = lacking.len() - statements.len();
        if more > 0 {
            text.push_str(&format!(
                " ({more} more, which this notice names once these are made)"
            ));
        }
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
        assert_eq!(
            made,
            [("knows", vec!["dst", "src"]), ("person", vec!["city_id"])]
        );
        assert!(g.unkeyed.is_empty());
        // an index on the leading column that the user made is used, not repeated
        let mut have = indexes.to_vec();
        have.push(IndexInfo {
            table: "person".into(),
            columns: vec!["city_id".into(), "id".into()],
            unique: false,
        });
        have.push(IndexInfo {
            unique: false,
            ..pk("knows", &["dst"])
        });
        // one end alone serves a traversal, so nothing is told, but the index of both ends is made
        let one = gap(&m, &names, &have);
        assert_eq!(one.missing.len(), 1);
        assert!(notice(&one, &[], str::to_owned).is_none());
        have.push(pk("knows", &["dst", "src"]));
        assert_eq!(gap(&m, &names, &have), Gap::default());
        assert!(notice(&Gap::default(), &[], str::to_owned).is_none());
    }

    #[test]
    fn a_referenced_key_that_is_not_unique_gets_the_constraint() {
        let c = catalog();
        let m = Mapping::infer(&c).unwrap().mapping;
        let names: Vec<String> = c.tables.iter().map(|t| t.name.clone()).collect();
        let g = gap(&m, &names, &[]);
        let text = notice(&g, &["PERSON_city_id".into()], str::to_owned).unwrap();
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
        // a name that the schema has is not repeated
        assert!(
            text.contains("CREATE INDEX IF NOT EXISTS main.person_city_id_2 ON person (city_id)"),
            "{text}"
        );
    }

    #[test]
    fn the_suggested_constraint_quotes_names_that_are_not_identifiers() {
        let key = UnkeyedKey {
            table: "city data".into(),
            label: "city data".into(),
            columns: Vec::new(),
            properties: vec!["postal code".into()],
        };
        assert_eq!(
            key.constraint(),
            "CREATE CONSTRAINT `city data_postal code` IF NOT EXISTS FOR (n:`city data`) REQUIRE n.`postal code` IS UNIQUE"
        );
    }
}
