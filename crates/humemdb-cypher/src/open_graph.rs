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
}

/// The SQL that creates the tables of the open graph, each statement `IF NOT EXISTS`, to run in
/// one transaction.
pub const DDL: &str = "\
CREATE TABLE IF NOT EXISTS humemdb_open_node (nid INTEGER PRIMARY KEY, kind TEXT, props TEXT);\
CREATE INDEX IF NOT EXISTS humemdb_open_node_kind ON humemdb_open_node (kind);";

/// What a refusal says to switch the open graph on.
pub const SWITCH_ON: &str =
    "turn the open graph on when the database is opened, as in humemdb.connect(path, open_graph=True)";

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
        self.open = Some(OpenGraph { writable });
    }

    /// Whether `table` belongs to the open graph.
    pub fn is_open_table(&self, table: &str) -> bool {
        self.open.is_some() && table.starts_with(PREFIX)
    }
}

/// The query of a [`crate::Step::Notice`] that tells a label nobody has written, so that a match
/// on a misspelled name does not pass for an empty graph.
pub fn never_written(label: &str) -> String {
    let text = label.replace('\'', "''");
    format!(
        "SELECT 'no node has the label {text} yet (the open graph holds no row with it): check the spelling' \
         WHERE NOT EXISTS (SELECT 1 FROM {NODE_TABLE} WHERE {KIND} = '{text}')"
    )
}
