//! The open graph (#752): two tables that HumemDB owns hold the nodes and relationships whose
//! labels, types, and properties nobody declared. A label sits in a column and the properties in
//! a JSON column, which is what `DYNAMIC LABEL` and `DYNAMIC PROPERTIES` of the mapping DDL
//! already read and write, so the planner has no path of its own for them.
//!
//! The option is a permission of the connection that writes ([`OpenGraph::writable`]); the tables
//! are the stored fact. Without the permission the tables are read as they are, and a write that
//! would put a name into them is refused with the way to switch it on.

use crate::mapping::{
    Catalog, DynamicColumns, End, Mapping, NodeSource, RelationshipOrigin, RelationshipSource,
};
use std::borrow::Cow;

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
#[derive(Debug, Clone, PartialEq)]
pub struct OpenGraph {
    /// Whether this connection may write names that are not declared.
    pub writable: bool,
    /// The names of the indexes of [`NODE_TABLE`] that the database has now (see [`index_name`]).
    pub indexed: std::collections::BTreeSet<String>,
    /// The labels and types that a declared table carries and that the open graph holds rows
    /// of too, because the table was declared after the rows were written: a read reads both,
    /// and a MERGE refuses while the open rows are there.
    pub held: std::collections::BTreeSet<String>,
    /// The tables of the user's that an open relationship joins, which have the registry rows
    /// and the triggers of [`proxy_ddl`] (made by the first relationship that joins one).
    pub proxied: std::collections::BTreeSet<String>,
    /// Whether the registry table ([`PROXY_TABLE`]) is there. A table dropped takes its triggers
    /// and not its registry rows, so `proxied` may be empty while rows with no label remain:
    /// the reads leave those out whenever the registry is there.
    pub registry: bool,
    /// The source of the relationships, with no type: a statement names the types it uses, and
    /// [`expand`] makes one source for each (a type is a value of the `kind` column, which the
    /// compiler cannot list).
    pub edge: Option<RelationshipSource>,
}

/// The table of the relationships: `eid` is the identity of a row, `src` and `dst` the `nid` of
/// its two ends, `kind` its type, `props` a JSON object.
pub const EDGE_TABLE: &str = "humemdb_open_edge";
/// The key column of [`EDGE_TABLE`].
pub const EDGE_KEY: &str = "eid";

/// The SQL that creates the tables of the open graph, each statement `IF NOT EXISTS`, to run in
/// one transaction.
pub const DDL: &str = "\
CREATE TABLE IF NOT EXISTS humemdb_open_node (nid INTEGER PRIMARY KEY, kind TEXT, props TEXT);\
CREATE INDEX IF NOT EXISTS humemdb_open_node_kind ON humemdb_open_node (kind);\
CREATE TABLE IF NOT EXISTS humemdb_open_edge (eid INTEGER PRIMARY KEY, \
src INTEGER NOT NULL REFERENCES humemdb_open_node (nid), \
dst INTEGER NOT NULL REFERENCES humemdb_open_node (nid), kind TEXT NOT NULL, props TEXT);\
CREATE INDEX IF NOT EXISTS humemdb_open_edge_out ON humemdb_open_edge (src, kind, dst);\
CREATE INDEX IF NOT EXISTS humemdb_open_edge_in ON humemdb_open_edge (dst, kind, src);\
CREATE INDEX IF NOT EXISTS humemdb_open_edge_kind ON humemdb_open_edge (kind);";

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
        let mut edge = None;
        if let Some(t) = catalog.tables.iter().find(|t| t.name == EDGE_TABLE) {
            let enforced = |column: &str| {
                t.foreign_keys.iter().any(|f| {
                    f.enforced && f.table == NODE_TABLE && f.columns == [column.to_owned()]
                })
            };
            let end = |column: &str| End {
                table: NODE_TABLE.to_owned(),
                columns: vec![column.to_owned()],
                referenced: vec![NODE_KEY.to_owned()],
            };
            edge = Some(RelationshipSource {
                rel_type: String::new(),
                origin: RelationshipOrigin::Table {
                    table: EDGE_TABLE.to_owned(),
                    key: vec![EDGE_KEY.to_owned()],
                },
                from: end("src"),
                to: end("dst"),
                properties: Vec::new(),
                enforced: enforced("src") && enforced("dst"),
            });
            self.dynamic.insert(
                EDGE_TABLE.to_owned(),
                DynamicColumns {
                    label: Some(KIND.to_owned()),
                    properties: Some(PROPS.to_owned()),
                },
            );
        }
        self.open = Some(OpenGraph {
            writable,
            indexed: Default::default(),
            held: Default::default(),
            proxied: Default::default(),
            registry: catalog.tables.iter().any(|t| t.name == PROXY_TABLE),
            edge,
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
        "SELECT {} WHERE NOT EXISTS (SELECT 1 FROM main.{NODE_TABLE} WHERE {KIND} = {})",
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
    for c in tree.read_clauses() {
        match c {
            Clause::Match(m) => m.patterns.iter().flat_map(nodes).for_each(&mut take),
            Clause::Merge(m) => nodes(&m.pattern).for_each(&mut take),
            _ => {}
        }
    }
    out
}

/// The registry of the rows of the user's tables that an open relationship joins: one row of
/// [`NODE_TABLE`] with no label for each, so that the edge's `src` and `dst` stay references to
/// it, and this table, which says which row of which table it stands for.
pub const PROXY_TABLE: &str = "humemdb_open_proxy";

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The statements that make the registry (once for the file) and then, for one table of the
/// user's, its two triggers: a key that changes follows in the registry, and a row that is
/// deleted takes its relationships and its registry row with it. A table that no open
/// relationship joins has none of this, and a registry row is made when the relationship that
/// needs it is, so an insert into the table costs nothing.
pub fn proxy_ddl(table: &str, key: &str) -> Vec<String> {
    let (t, k) = (ident(table), ident(key));
    let (del, upd) = (
        ident(&format!("humemdb_open_del_{table}")),
        ident(&format!("humemdb_open_key_{table}")),
    );
    let tl = literal(table);
    let dl = literal(&format!("humemdb_open_del_{table}"));
    let reg = format!("SELECT nid FROM {PROXY_TABLE} WHERE tbl = {tl} AND key = +OLD.{k}");
    vec![
        registry_ddl(),
        // the table may have been dropped and made again, which removes its triggers and not
        // the registry rows or the relationships that named its old rows: with no trigger, what
        // the registry holds for the table is stale
        format!(
            "DELETE FROM {EDGE_TABLE} WHERE (src IN (SELECT nid FROM {PROXY_TABLE} WHERE tbl = {tl}) OR dst IN (SELECT nid FROM {PROXY_TABLE} WHERE tbl = {tl})) AND NOT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'trigger' AND name = {dl})"
        ),
        format!(
            "DELETE FROM {NODE_TABLE} WHERE nid IN (SELECT nid FROM {PROXY_TABLE} WHERE tbl = {tl}) AND NOT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'trigger' AND name = {dl})"
        ),
        format!(
            "CREATE TRIGGER IF NOT EXISTS main.{del} AFTER DELETE ON {t} BEGIN \
             DELETE FROM {EDGE_TABLE} WHERE src IN ({reg}) OR dst IN ({reg}); \
             DELETE FROM {NODE_TABLE} WHERE nid IN ({reg}); END"
        ),
        format!(
            "CREATE TRIGGER IF NOT EXISTS main.{upd} AFTER UPDATE OF {k} ON {t} BEGIN \
             UPDATE {PROXY_TABLE} SET key = NEW.{k} WHERE tbl = {tl} AND key = +OLD.{k}; END"
        ),
    ]
}

/// The registry table ([`PROXY_TABLE`]).
pub fn registry_ddl() -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {PROXY_TABLE} (nid INTEGER PRIMARY KEY REFERENCES {NODE_TABLE} (nid) ON DELETE CASCADE, tbl TEXT NOT NULL, key, UNIQUE (tbl, key))"
    )
}

/// The registry row of the row of `table` whose key is the expression `key` (null when there is
/// none). The `+` takes the affinity off a key column: the registry's `key` has none, and SQLite
/// could not search its index by a comparison that applies one.
pub fn proxy_of(table: &str, key: &str) -> String {
    format!(
        "(SELECT nid FROM {PROXY_TABLE} WHERE tbl = {} AND key = +{key})",
        literal(table)
    )
}

/// The labels of the nodes that `tree` MERGEs.
pub fn merged_labels(tree: &crate::syntax::ast::Query) -> Vec<String> {
    use crate::syntax::ast::Clause;
    let mut out: Vec<String> = Vec::new();
    for c in &tree.clauses {
        if let Clause::Merge(m) = c {
            for n in std::iter::once(&m.pattern.start).chain(m.pattern.steps.iter().map(|(_, n)| n))
            {
                for l in &n.labels {
                    if !out.contains(&l.text) {
                        out.push(l.text.clone());
                    }
                }
            }
        }
    }
    out
}

/// A check that refuses a MERGE of `label` while the open graph holds nodes of it, beside a
/// table of the user's that carries it: the MERGE reads the table only.
pub fn merge_guard(label: &str) -> String {
    format!(
        "SELECT {}, {} FROM {NODE_TABLE} WHERE {KIND} = {} LIMIT 1",
        literal(&format!("{}write.merge.node", crate::REFUSAL_PREFIX)),
        literal(&format!(
            "the open graph still holds nodes with the label {label}, and a MERGE reads the declared table only, so it could make a second node: move them into the table first, as in INSERT INTO \"{label}\" (id) SELECT json_extract(props, '$.id') FROM humemdb_open_node WHERE kind = '{label}', then DELETE FROM humemdb_open_node WHERE kind = '{label}' (list your columns in place of id), or delete them with MATCH (n:{label}) DETACH DELETE n"
        )),
        literal(label)
    )
}

/// A SQL string literal.
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Each path pattern of `tree`: those of its clauses, and those in any of its expressions (a
/// predicate, or the braces of `EXISTS` and `COUNT`). Both matches name every variant, so that a
/// new place for an expression does not compile until it is walked.
fn each_pattern(
    tree: &crate::syntax::ast::Query,
    take: &mut dyn FnMut(&crate::syntax::ast::PathPattern),
) {
    use crate::syntax::ast::{
        Clause, Expr, ExprKind, MapProjectionItem, PathPattern, Projection, Properties, SetItem,
    };
    type Take<'a> = dyn FnMut(&PathPattern) + 'a;
    fn path(p: &PathPattern, take: &mut Take) {
        take(p);
        let nodes = std::iter::once(&p.start).chain(p.steps.iter().map(|(_, n)| n));
        let maps = nodes
            .map(|n| &n.properties)
            .chain(p.steps.iter().map(|(r, _)| &r.properties));
        for map in maps.flatten() {
            match map {
                Properties::Map(es) => es.iter().for_each(|(_, x)| expr(x, take)),
                Properties::Parameter(_) => {}
            }
        }
    }
    fn expr(e: &Expr, take: &mut Take) {
        match &e.kind {
            ExprKind::Null
            | ExprKind::Bool(_)
            | ExprKind::Integer(_)
            | ExprKind::Float(_)
            | ExprKind::String(_)
            | ExprKind::Parameter(_)
            | ExprKind::Variable(_)
            | ExprKind::CountStar => {}
            ExprKind::Pattern(p) => path(p, take),
            ExprKind::Subquery {
                patterns,
                where_clause,
                ..
            } => {
                patterns.iter().for_each(|p| path(p, take));
                where_clause.iter().for_each(|x| expr(x, take));
            }
            ExprKind::List(xs) | ExprKind::Function { arguments: xs, .. } => {
                xs.iter().for_each(|x| expr(x, take))
            }
            ExprKind::Map(es) => es.iter().for_each(|(_, x)| expr(x, take)),
            ExprKind::Property(b, _) | ExprKind::Unary(_, b) => expr(b, take),
            ExprKind::IsNull { operand, .. } => expr(operand, take),
            ExprKind::Index(a, b) | ExprKind::Binary(_, a, b) => {
                expr(a, take);
                expr(b, take);
            }
            ExprKind::Case {
                subject,
                branches,
                otherwise,
            } => {
                subject.iter().for_each(|x| expr(x, take));
                for (w, t) in branches {
                    expr(w, take);
                    expr(t, take);
                }
                otherwise.iter().for_each(|x| expr(x, take));
            }
            ExprKind::Quantifier {
                list, predicate, ..
            } => {
                expr(list, take);
                expr(predicate, take);
            }
            ExprKind::ListComprehension {
                list,
                predicate,
                projection,
                ..
            } => {
                expr(list, take);
                predicate.iter().for_each(|x| expr(x, take));
                projection.iter().for_each(|x| expr(x, take));
            }
            ExprKind::MapProjection { items, .. } => {
                for item in items {
                    match item {
                        MapProjectionItem::Entry(_, x) => expr(x, take),
                        MapProjectionItem::AllProperties
                        | MapProjectionItem::Property(_)
                        | MapProjectionItem::Variable(_) => {}
                    }
                }
            }
        }
    }
    fn projection(p: &Projection, take: &mut Take) {
        p.items.iter().for_each(|i| expr(&i.expression, take));
        p.order_by.iter().for_each(|i| expr(&i.expression, take));
        let rest = [&p.where_clause, &p.skip, &p.limit];
        rest.into_iter().flatten().for_each(|x| expr(x, take));
    }
    fn set(items: &[SetItem], take: &mut Take) {
        for item in items {
            match item {
                SetItem::Property { value, .. } => value.iter().for_each(|x| expr(x, take)),
                SetItem::Map { value, .. } => expr(value, take),
            }
        }
    }
    for c in tree.read_clauses() {
        match c {
            Clause::Match(m) => {
                m.patterns.iter().for_each(|p| path(p, take));
                m.where_clause.iter().for_each(|x| expr(x, take));
                if let Some(s) = &m.search {
                    expr(&s.query, take);
                    expr(&s.limit, take);
                    let rest = [&s.filter, &s.skip];
                    rest.into_iter().flatten().for_each(|x| expr(x, take));
                }
            }
            Clause::Unwind(u) => expr(&u.expression, take),
            Clause::With(p) | Clause::Return(p) => projection(p, take),
            Clause::Call(c) => {
                c.arguments.iter().for_each(|x| expr(x, take));
                c.where_clause.iter().for_each(|x| expr(x, take));
            }
            Clause::Create(c) => c.patterns.iter().for_each(|p| path(p, take)),
            Clause::Merge(m) => {
                if let Some(call) = &m.call {
                    let values = [&call.type_value, &call.create_map];
                    values.into_iter().flatten().for_each(|x| expr(x, take));
                }
                path(&m.pattern, take);
                set(&m.on_create, take);
                set(&m.on_match, take);
            }
            Clause::Set(s) => set(&s.items, take),
            Clause::Delete(d) => d.targets.iter().for_each(|x| expr(x, take)),
            Clause::Union { .. } | Clause::Subquery { .. } => {}
        }
    }
}

/// The relationship types that `tree` names in the patterns of its clauses, and in the string of
/// `apoc.algo.dijkstra`.
pub fn named_types(tree: &crate::syntax::ast::Query) -> Vec<String> {
    use crate::syntax::ast::{Clause, ExprKind};
    let mut out: Vec<String> = Vec::new();
    for c in &tree.clauses {
        let Clause::Call(c) = c else { continue };
        if c.procedure.text == "apoc.algo.dijkstra"
            && let Some(ExprKind::String(written)) = c.arguments.get(2).map(|a| &a.kind)
        {
            for (name, _, _) in crate::resolve::procedure_types(written).unwrap_or_default() {
                if !out.iter().any(|t| t == name) {
                    out.push(name.to_owned());
                }
            }
        }
    }
    each_pattern(tree, &mut |p| {
        for (rp, _) in &p.steps {
            for t in &rp.types {
                if !out.contains(&t.text) {
                    out.push(t.text.clone());
                }
            }
        }
    });
    out
}

/// The relationship types that the `CREATE` and `MERGE` clauses of `tree` name: the ones that
/// may need a registry row for a row of a declared table.
pub fn written_types(tree: &crate::syntax::ast::Query) -> Vec<String> {
    use crate::syntax::ast::Clause;
    let mut out: Vec<String> = Vec::new();
    let mut take = |p: &crate::syntax::ast::PathPattern| {
        for (rp, _) in &p.steps {
            for t in &rp.types {
                if !out.contains(&t.text) {
                    out.push(t.text.clone());
                }
            }
        }
    };
    let mut open = false;
    for c in &tree.clauses {
        match c {
            Clause::Create(c) => c.patterns.iter().for_each(&mut take),
            Clause::Merge(m) => {
                take(&m.pattern);
                // a type that is a value may be one that only the open graph holds
                open |= m.call.as_ref().is_some_and(|c| c.type_value.is_some());
            }
            _ => {}
        }
    }
    if open {
        out.push(String::new());
    }
    out
}

/// Whether `tree` has a relationship pattern with no type, which the source of the open graph
/// with no type answers.
pub fn names_no_type(tree: &crate::syntax::ast::Query) -> bool {
    let mut any = false;
    each_pattern(tree, &mut |p| {
        any |= p.steps.iter().any(|(rp, _)| rp.types.is_empty());
    });
    any
}

/// The mapping a statement is compiled against: with the open graph's relationships, a source for
/// each type that the statement names. A source of the open graph is a row of the edge table
/// whose `kind` is its type ([`Mapping::open_kind`]).
pub fn expand<'a>(
    mapping: &'a Mapping,
    types: &[String],
    any_type: bool,
    written: &[String],
) -> Cow<'a, Mapping> {
    expand_for_statement(mapping, types, any_type, written, false)
}

pub(crate) fn expand_for_statement<'a>(
    mapping: &'a Mapping,
    types: &[String],
    any_type: bool,
    written: &[String],
    check_new_keys: bool,
) -> Cow<'a, Mapping> {
    let Some(edge) = mapping.open.as_ref().and_then(|o| o.edge.as_ref()) else {
        return Cow::Borrowed(mapping);
    };
    if types.is_empty() && !any_type && !check_new_keys {
        return Cow::Borrowed(mapping);
    }
    let held = &mapping.open.as_ref().map(|o| &o.held);
    // a type that a declared table carries is read from the open graph only while it holds
    // rows of that type
    let declared = |t: &str| {
        mapping
            .relationships
            .iter()
            .any(|r| r.rel_type == t && !matches!(&r.origin, RelationshipOrigin::Table { table, .. } if table == EDGE_TABLE))
            && !held.is_some_and(|h| h.contains(t))
    };
    // the tables of the user's whose rows an open relationship may join: those that one does
    // already, and for a write any with a key of one column (the first such relationship
    // makes the registry for its table)
    let joined_for = |rel_type: &str| -> Vec<(String, String)> {
        let writes = written.iter().any(|t| t == rel_type);
        mapping
            .nodes
            .iter()
            .filter(|n| {
                !mapping.is_open_table(&n.table)
                    && !n.labels.is_empty()
                    && n.key.len() == 1
                    && (writes
                        || mapping
                            .open
                            .as_ref()
                            .is_some_and(|o| o.proxied.contains(&n.table)))
            })
            .map(|n| (n.table.clone(), n.key[0].clone()))
            .collect()
    };
    let mixed = |rel_type: &str, pairs: bool| -> Vec<RelationshipSource> {
        let open = |column: &str| End {
            table: NODE_TABLE.to_owned(),
            columns: vec![column.to_owned()],
            referenced: vec![NODE_KEY.to_owned()],
        };
        let declared_end = |column: &str, (table, key): &(String, String)| End {
            table: table.clone(),
            columns: vec![column.to_owned()],
            referenced: vec![key.clone()],
        };
        let joined = joined_for(rel_type);
        let mut out = Vec::new();
        let mut push = |from: End, to: End| {
            let mut source = edge.clone();
            source.rel_type = rel_type.to_owned();
            source.from = from;
            source.to = to;
            source.enforced = false;
            out.push(source);
        };
        for a in &joined {
            push(declared_end("src", a), open("dst"));
            push(open("src"), declared_end("dst", a));
            // A key check looks at each end independently. It needs no
            // combinations of all the tables in the registry.
            if !pairs {
                continue;
            }
            // between two tables of the user's, unless a declared table already carries the type
            // between them (a write would not know which to write)
            for b in &joined {
                let taken = !rel_type.is_empty()
                    && mapping.relationships.iter().any(|r| {
                        r.rel_type == rel_type
                            && r.from.table == a.0
                            && r.to.table == b.0
                            && !matches!(&r.origin, RelationshipOrigin::Table { table, .. } if table == EDGE_TABLE)
                    });
                if !taken {
                    push(declared_end("src", a), declared_end("dst", b));
                }
            }
        }
        out
    };
    let mut m = mapping.clone();
    if any_type {
        m.relationships.extend(mixed("", true));

        // a DETACH DELETE of a node removes its relationships whatever their types, and a
        // pattern with no type reads them all: the source with no type stands for them (its
        // type is the empty text, which no row holds, and each row says its own)
        m.relationships.push(edge.clone());
    }
    for t in types.iter().filter(|t| !declared(t)) {
        let mut source = edge.clone();
        source.rel_type = t.clone();
        m.relationships.push(source);
        m.relationships.extend(mixed(t, true));
    }
    // Every expanded type already covers both ends of the same edge table.
    if check_new_keys && m.relationships.len() == mapping.relationships.len() {
        m.relationships.extend(mixed("", false));
    }
    Cow::Owned(m)
}

impl Mapping {
    /// Whether an end of this relationship source of the open graph is a table of the user's,
    /// which the edge names through a registry row ([`proxy_ddl`]).
    pub fn is_proxy_end(&self, end: &End) -> bool {
        self.open.is_some() && end.table != NODE_TABLE
    }

    /// The column that holds the type of the rows of this relationship source, when the source
    /// is one of the open graph's (its type is a value of that column).
    pub fn open_kind(&self, source: usize) -> Option<&str> {
        let RelationshipOrigin::Table { table, .. } = &self.relationships.get(source)?.origin
        else {
            return None;
        };
        if table != EDGE_TABLE {
            return None;
        }
        self.dynamic.get(table)?.label.as_deref()
    }

    /// The source that stands for the rows of `source` where relationships are told apart. In
    /// the open graph a typed pattern and an untyped one read the one edge table through
    /// sources of their own, one for each type too, and a row of it is one relationship.
    pub(crate) fn rel_identity(&self, source: usize) -> usize {
        if self.open_kind(source).is_none() {
            return source;
        }
        (0..source)
            .find(|&i| self.open_kind(i).is_some())
            .unwrap_or(source)
    }
}

/// The query of a [`crate::Step::Notice`] that tells a relationship type nobody has written.
pub fn type_never_written(kind: &str) -> String {
    format!(
        "SELECT {} WHERE NOT EXISTS (SELECT 1 FROM main.{EDGE_TABLE} WHERE {KIND} = {})",
        literal(&format!(
            "no relationship has the type {kind} yet (the open graph holds no row with it): check the spelling"
        )),
        literal(kind)
    )
}

/// Whether `tree` has a `DELETE`.
pub fn deletes(tree: &crate::syntax::ast::Query) -> bool {
    tree.clauses
        .iter()
        .any(|c| matches!(c, crate::syntax::ast::Clause::Delete(_)))
}

#[cfg(test)]
mod walk_tests {
    /// A type named by a pattern in any place of an expression is found, bare or in braces.
    #[test]
    fn a_type_named_only_inside_an_expression_is_collected() {
        for place in [
            "MATCH (a:A {f: $P}) RETURN a",
            "MATCH (a:A)-[:R {f: $P}]->() RETURN a",
            "MATCH (a:A) WHERE $P RETURN a",
            "MATCH (a:A) WITH a WHERE $P RETURN a",
            "MATCH (a:A) RETURN $P",
            "MATCH (a:A) RETURN a ORDER BY $P",
            "UNWIND [1, $P] AS x RETURN x",
            "RETURN CASE WHEN $P THEN 1 ELSE 2 END",
            "MATCH (a:A) RETURN CASE a.x WHEN 1 THEN $P END",
            "RETURN any(x IN [1] WHERE $P)",
            "MATCH (a:A) RETURN a {.x, y: $P}",
            "MATCH (a:A) RETURN [1, 2][toInteger($P)]",
            "MATCH (a:A) RETURN EXISTS { (a) WHERE $P }",
            "MATCH (a:A) RETURN COUNT { ({f: $P}) }",
            "CREATE (:A {f: $P})",
            "MERGE (a:A {f: $P})",
            "MERGE (a:A {id: 1}) ON CREATE SET a.f = $P",
            "MERGE (a:A {id: 1}) ON MATCH SET a += {f: $P}",
            "MATCH (a:A) SET a.f = $P",
            "CALL db.index.fulltext.queryNodes('i', $P) YIELD node RETURN node",
        ] {
            for pattern in ["()-[:T]->()", "EXISTS { ()-[:T]->() }"] {
                let q = place.replace("$P", pattern);
                let tree = crate::syntax::parse(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
                assert!(super::named_types(&tree).contains(&"T".to_owned()), "{q}");
            }
        }
    }
}
