//! The open graph (#752): two tables that HumemDB owns hold the nodes and relationships whose
//! labels, types, and properties nobody declared. A label sits in a column and the properties in
//! a JSON column, which is what `DYNAMIC LABEL` and `DYNAMIC PROPERTIES` of the mapping DDL
//! already read and write, so the planner has no path of its own for them.
//!
//! The option is a permission of the connection that writes ([`OpenGraph::writable`]); the tables
//! are the stored fact. Without the permission the tables are read as they are, and a write that
//! would put a name into them is refused with the way to switch it on.

use crate::mapping::{Catalog, DynamicColumns, Mapping, NodeSource};

/// The prefix of the tables of the open graph. Names that start with `humemdb_` are HumemDB's,
/// and no mapping infers anything from these.
pub const PREFIX: &str = "humemdb_open_";
/// The table of the nodes: `nid` is the identity of a row (not a property: a user's `id` is an
/// ordinary property in `props`), `kind` its one label, `props` a JSON object.
pub const NODE_TABLE: &str = "humemdb_open_node";
/// The key column of [`NODE_TABLE`].
pub const NODE_KEY: &str = "nid";
/// The label column.
pub const KIND: &str = "kind";
/// The JSON column of the properties.
pub const PROPS: &str = "props";

/// What a statement run by [`crate::compile`] may know of the open graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenGraph {
    /// Whether this connection may write names that are not declared.
    pub writable: bool,
    /// The names of the indexes of [`NODE_TABLE`] that the database has now (see [`index_name`]).
    pub indexed: std::collections::BTreeSet<String>,
}

/// The SQL that creates the tables of the open graph, each statement `IF NOT EXISTS`, to run in
/// one transaction.
pub const DDL: &str = "\
CREATE TABLE IF NOT EXISTS humemdb_open_node (nid INTEGER PRIMARY KEY, kind TEXT, props TEXT);\
CREATE INDEX IF NOT EXISTS humemdb_open_node_kind ON humemdb_open_node (kind);";

/// What a refusal says to switch the open graph on.
pub const SWITCH_ON: &str = "turn the open graph on when the database is opened, as in humemdb.connect(path, open_graph=True)";

impl Mapping {
    /// Map the tables of the open graph that `catalog` holds, as ordinary sources: a node source
    /// whose label comes from a column and whose properties come from a JSON column. `writable`
    /// is the permission of the connection (see the module).
    pub fn add_open_graph(&mut self, catalog: &Catalog, writable: bool) {
        if !catalog.tables.iter().any(|t| t.name == NODE_TABLE) {
            return;
        }
        self.nodes.retain(|n| n.table != NODE_TABLE);
        self.nodes.push(NodeSource {
            labels: Vec::new(),
            table: NODE_TABLE.to_owned(),
            key: vec![NODE_KEY.to_owned()],
            properties: Vec::new(),
        });
        self.dynamic.insert(
            NODE_TABLE.to_owned(),
            DynamicColumns {
                label: Some(KIND.to_owned()),
                properties: Some(PROPS.to_owned()),
            },
        );
        self.open = Some(OpenGraph {
            writable,
            indexed: Default::default(),
        });
    }

    /// Whether `table` belongs to the open graph.
    pub fn is_open_table(&self, table: &str) -> bool {
        self.open.is_some() && table.starts_with(PREFIX)
    }
}

/// The query of a [`crate::Step::Notice`] that tells a label nobody has written, so that a match
/// on a misspelled name does not pass for an empty graph.
pub fn never_written(label: &str) -> String {
    format!(
        "SELECT {} WHERE NOT EXISTS (SELECT 1 FROM {NODE_TABLE} WHERE {KIND} = {})",
        literal(&format!(
            "no node has the label {label} yet (the open graph holds no row with it): check the spelling"
        )),
        literal(label)
    )
}

/// How a key of properties is written in SQL, the same text that a read of the property renders,
/// so that SQLite finds the index for it.
fn key_expression(key: &str) -> String {
    let path = format!("$.\"{}\"", key.replace('"', "\\\""));
    format!("json_extract({PROPS}, '{}')", path.replace('\'', "''"))
}

/// A key as it stands in the name of an index: itself when it is made of ASCII letters, digits,
/// and underscores, else its UTF-8 bytes in hex between braces.
fn key_in_name(key: &str) -> String {
    if !key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        key.to_owned()
    } else {
        let hex: String = key.bytes().map(|b| format!("{b:02x}")).collect();
        format!("x{{{hex}}}")
    }
}

/// The name of the index on these keys of the properties: the nodes' label, then each key. One
/// index serves every label, since the label is its first column.
pub fn index_name(keys: &[&str]) -> String {
    let keys: Vec<String> = keys.iter().map(|k| key_in_name(k)).collect();
    format!("{PREFIX}k_{}", keys.join("-"))
}

/// The statement that makes the index on these keys; safe to run again.
pub fn index_ddl(keys: &[&str]) -> String {
    let exprs: Vec<String> = keys.iter().map(|k| key_expression(k)).collect();
    format!(
        "CREATE INDEX IF NOT EXISTS main.\"{}\" ON {NODE_TABLE} ({KIND}, {})",
        index_name(keys).replace('"', "\"\""),
        exprs.join(", ")
    )
}

/// The keys that `tree` looks nodes up by in a `MATCH` or a `MERGE`, as in `(n:Person {id: $id})`,
/// for the labels that only the open graph holds: the lookups an index serves.
pub fn lookup_keys(tree: &crate::syntax::ast::Query, mapping: &Mapping) -> Vec<String> {
    use crate::syntax::ast::{Clause, NodePattern, PathPattern, Properties};
    fn nodes(p: &PathPattern) -> impl Iterator<Item = &NodePattern> {
        std::iter::once(&p.start).chain(p.steps.iter().map(|(_, n)| n))
    }
    let mut out: Vec<String> = Vec::new();
    let mut take = |n: &NodePattern| {
        let Some(Properties::Map(entries)) = &n.properties else {
            return;
        };
        let open = !n.labels.is_empty()
            && n.labels.iter().all(|l| {
                let mut s = mapping.sources_reading(&l.text).peekable();
                s.peek().is_some() && s.all(|i| mapping.is_open_table(&mapping.nodes[i].table))
            });
        if open {
            for (k, _) in entries {
                if !out.contains(&k.text) {
                    out.push(k.text.clone());
                }
            }
        }
    };
    for c in &tree.clauses {
        match c {
            Clause::Match(m) => m.patterns.iter().flat_map(nodes).for_each(&mut take),
            Clause::Merge(m) => nodes(&m.pattern).for_each(&mut take),
            _ => {}
        }
    }
    out
}

/// A SQL string literal.
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
