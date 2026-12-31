//! What a refused write has to declare (#1323): a write that names a label, a relationship type,
//! or a property that no table declares is refused with the statements that declare everything
//! the statement writes, in graph terms, with the properties of its patterns and the types of
//! their literal values. What the statement cannot tell is said.

use crate::mapping::{Mapping, NodeSource, RelationshipOrigin};
use crate::render::quote;
use crate::syntax::ast;

/// A label or a relationship type that the statement writes.
#[derive(PartialEq, Eq, Clone)]
enum Name {
    Label(String),
    Type(String),
}

/// What the statement says of a property's type.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// Not a literal.
    Unknown,
    /// `INT64` and the other types of `CREATE NODE TABLE`.
    Is(&'static str),
    /// A list or a map, which a graph table has no type for.
    Nested,
    /// Literals of two types.
    Mixed,
}

struct Written {
    name: Name,
    properties: Vec<(String, Kind)>,
    /// Patterns that make a row, and those of them that give `id`.
    made: usize,
    with_id: usize,
    /// The values of `id` that `CREATE` gives, and whether it gives one twice.
    ids: Vec<String>,
    repeated_id: bool,
    /// The property names of each `MERGE` of one node.
    merged: Vec<Vec<String>>,
    /// The labels at the start and the end of a relationship; `None` where the statement does
    /// not say.
    ends: Vec<(Option<String>, Option<String>)>,
}

/// What the site of a refusal knows and the statement may not say.
pub(crate) enum Known<'a> {
    Nothing,
    /// The ends of a relationship, as the labels of the bound variables.
    Ends(&'a str, Option<&'a str>, Option<&'a str>),
    /// A property that a table lacks.
    Column(&'a str, &'a str),
}

fn literal(e: &ast::Expr) -> Option<Kind> {
    use ast::ExprKind as E;
    Some(match &e.kind {
        // a null writes no property
        E::Null => return None,
        E::Integer(_) => Kind::Is("INT64"),
        E::Float(_) => Kind::Is("DOUBLE"),
        E::String(_) => Kind::Is("STRING"),
        E::Bool(_) => Kind::Is("BOOL"),
        E::Unary(ast::UnaryOp::Negate, x) => return literal(x),
        E::List(_) | E::Map(_) => Kind::Nested,
        E::Function { name, .. } => match name.text.to_ascii_lowercase().as_str() {
            "date" => Kind::Is("DATE"),
            "datetime" => Kind::Is("TIMESTAMPTZ"),
            "localdatetime" => Kind::Is("TIMESTAMP"),
            _ => Kind::Unknown,
        },
        _ => Kind::Unknown,
    })
}

fn add(list: &mut Vec<(String, Kind)>, key: &str, kind: Kind) {
    match list.iter_mut().find(|(k, _)| k == key) {
        None => list.push((key.to_owned(), kind)),
        Some((_, have)) => {
            *have = match (*have, kind) {
                (a, b) if a == b => a,
                (Kind::Unknown, b) => b,
                (a, Kind::Unknown) => a,
                _ => Kind::Mixed,
            }
        }
    }
}

fn entry(all: &mut Vec<Written>, name: Name) -> &mut Written {
    let i = all.iter().position(|w| w.name == name).unwrap_or_else(|| {
        all.push(Written {
            name,
            properties: Vec::new(),
            made: 0,
            with_id: 0,
            ids: Vec::new(),
            repeated_id: false,
            merged: Vec::new(),
            ends: Vec::new(),
        });
        all.len() - 1
    });
    &mut all[i]
}

fn map_of(p: &Option<ast::Properties>) -> &[(ast::Name, ast::Expr)] {
    match p {
        Some(ast::Properties::Map(entries)) => entries,
        _ => &[],
    }
}

/// What each variable in scope is, where a pattern has said it.
type Scope = Vec<(String, Name)>;

fn of(scope: &Scope, v: &str) -> Option<Name> {
    scope.iter().find(|(x, _)| x == v).map(|(_, n)| n.clone())
}

fn set(scope: &mut Scope, v: &str, name: Option<Name>) {
    scope.retain(|(x, _)| x != v);
    if let Some(name) = name {
        scope.push((v.to_owned(), name));
    }
}

/// What `clause` leaves in scope.
fn bind(scope: &mut Scope, clause: &ast::Clause) {
    let patterns: Vec<&ast::PathPattern> = match clause {
        ast::Clause::Match(m) => m.patterns.iter().collect(),
        ast::Clause::Create(c) => c.patterns.iter().collect(),
        ast::Clause::Merge(m) => vec![&m.pattern],
        ast::Clause::With(with) => {
            let mut next = if with.star { scope.clone() } else { Vec::new() };
            for item in &with.items {
                let (name, from) = match (&item.expression.kind, &item.alias) {
                    (ast::ExprKind::Variable(v), alias) => {
                        (alias.as_ref().map_or(v, |a| &a.text), of(scope, v))
                    }
                    (_, Some(alias)) => (&alias.text, None),
                    _ => continue,
                };
                set(&mut next, name, from);
            }
            *scope = next;
            return;
        }
        ast::Clause::Unwind(u) => return set(scope, &u.variable.text, None),
        ast::Clause::Subquery { clauses, .. } => {
            let mut inner = scope.clone();
            for c in clauses {
                bind(&mut inner, c);
                if let ast::Clause::Return(r) = c {
                    for item in &r.items {
                        if let (ast::ExprKind::Variable(v), alias) =
                            (&item.expression.kind, &item.alias)
                        {
                            let name = alias.as_ref().map_or(v, |a| &a.text);
                            set(scope, name, of(&inner, v));
                        }
                    }
                }
            }
            return;
        }
        _ => return,
    };
    for p in patterns {
        for n in std::iter::once(&p.start).chain(p.steps.iter().map(|(_, n)| n)) {
            if let (Some(v), [label]) = (&n.variable, n.labels.as_slice()) {
                set(scope, &v.text, Some(Name::Label(label.text.clone())));
            }
        }
        for (r, _) in &p.steps {
            if let (Some(v), [t]) = (&r.variable, r.types.as_slice()) {
                set(scope, &v.text, Some(Name::Type(t.text.clone())));
            }
        }
    }
}

/// The labels and types that `tree` writes, with their properties, and the properties that `SET`
/// writes on what no pattern names.
fn written(tree: &ast::Query) -> (Vec<Written>, Vec<(String, Kind)>) {
    let mut scope: Scope = Vec::new();
    let mut unnamed = Vec::new();
    // whether a clause before may give many rows
    let mut many = false;
    let mut all: Vec<Written> = Vec::new();
    for clause in &tree.clauses {
        bind(&mut scope, clause);
        let label_of = |n: &ast::NodePattern| match n.labels.as_slice() {
            [label] => Some(label.text.clone()),
            [] => match n.variable.as_ref().and_then(|v| of(&scope, &v.text)) {
                Some(Name::Label(label)) => Some(label),
                _ => None,
            },
            _ => None,
        };
        let (paths, merge, sets): (Vec<&ast::PathPattern>, bool, Vec<&ast::SetItem>) = match clause
        {
            ast::Clause::Create(c) => (c.patterns.iter().collect(), false, Vec::new()),
            ast::Clause::Merge(m) => (
                vec![&m.pattern],
                true,
                m.on_create.iter().chain(&m.on_match).collect(),
            ),
            ast::Clause::Set(s) => (Vec::new(), false, s.items.iter().collect()),
            _ => (Vec::new(), false, Vec::new()),
        };
        for p in paths {
            // the nodes of a `MERGE` of a relationship are bound before it
            if !merge || p.steps.is_empty() {
                for n in std::iter::once(&p.start).chain(p.steps.iter().map(|(_, n)| n)) {
                    // of several labels the first: a table that a statement declares has one
                    let Some(label) = n.labels.first() else {
                        continue;
                    };
                    let w = entry(&mut all, Name::Label(label.text.clone()));
                    let entries = map_of(&n.properties);
                    w.made += 1;
                    w.with_id += usize::from(
                        entries
                            .iter()
                            .any(|(k, v)| k.text == "id" && literal(v).is_some()),
                    );
                    for (k, v) in entries {
                        if let Some(kind) = literal(v) {
                            add(&mut w.properties, &k.text, kind);
                        }
                        let literal =
                            matches!(v.kind, ast::ExprKind::Integer(_) | ast::ExprKind::String(_));
                        if !merge && k.text == "id" && literal {
                            let id = format!("{:?}", v.kind);
                            w.repeated_id |= many || w.ids.contains(&id);
                            w.ids.push(id);
                        }
                    }
                    if merge && !entries.is_empty() {
                        w.merged
                            .push(entries.iter().map(|(k, _)| k.text.clone()).collect());
                    }
                }
            }
            let mut left = &p.start;
            for (r, right) in &p.steps {
                if let [t] = r.types.as_slice() {
                    let (from, to) = if r.direction == ast::Direction::In {
                        (right, left)
                    } else {
                        (left, right)
                    };
                    let ends = (label_of(from), label_of(to));
                    let w = entry(&mut all, Name::Type(t.text.clone()));
                    for (k, v) in map_of(&r.properties) {
                        if let Some(kind) = literal(v) {
                            add(&mut w.properties, &k.text, kind);
                        }
                    }
                    if !w.ends.contains(&ends) {
                        w.ends.push(ends);
                    }
                }
                left = right;
            }
        }
        for item in sets {
            match item {
                ast::SetItem::Property {
                    variable,
                    key,
                    value: Some(value),
                    ..
                } => {
                    if let Some(kind) = literal(value) {
                        match of(&scope, &variable.text) {
                            Some(name) => {
                                add(&mut entry(&mut all, name).properties, &key.text, kind)
                            }
                            None => add(&mut unnamed, &key.text, kind),
                        }
                    }
                }
                ast::SetItem::Map {
                    variable, value, ..
                } => {
                    if let (Some(name), ast::ExprKind::Map(entries)) =
                        (of(&scope, &variable.text), &value.kind)
                    {
                        let w = entry(&mut all, name);
                        for (k, v) in entries {
                            if let Some(kind) = literal(v) {
                                add(&mut w.properties, &k.text, kind);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        many |= matches!(
            clause,
            ast::Clause::Match(_)
                | ast::Clause::Unwind(_)
                | ast::Clause::Call(_)
                | ast::Clause::Subquery { .. }
        );
    }
    (all, unnamed)
}

/// A name as `CREATE NODE TABLE` and Cypher read it.
pub(crate) fn ident(name: &str) -> String {
    // words that the graph DDL reads as its own where a name may stand
    let word = [
        "primary",
        "from",
        "if",
        "one_one",
        "one_many",
        "many_one",
        "many_many",
    ]
    .iter()
    .any(|w| name.eq_ignore_ascii_case(w));
    let plain = !word
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

/// The column of a declaration, with a note where the statement does not give its type.
fn column(owner: &str, name: &str, kind: Kind, notes: &mut Vec<String>) -> String {
    let ty = match kind {
        Kind::Is(ty) => ty,
        Kind::Nested => {
            notes.push(format!(
                "{owner}.{name} is a list or a map, and a graph table has no such type: write it as a string of JSON"
            ));
            "STRING"
        }
        Kind::Unknown | Kind::Mixed => {
            let why = if kind == Kind::Mixed {
                "is written with values of two types, and a property has one"
            } else {
                "has a type that cannot be known from this statement"
            };
            notes.push(format!(
                "{owner}.{name} {why}: put INT64, DOUBLE, STRING, BOOL, DATE, TIMESTAMP, or TIMESTAMPTZ in place of <type>"
            ));
            "<type>"
        }
    };
    format!("{} {ty}", ident(name))
}

/// Whether `CREATE NODE TABLE` or `CREATE REL TABLE` declared `table`, so that the graph's
/// `ALTER TABLE` changes it.
fn declared(m: &Mapping, table: &str) -> bool {
    m.declared.iter().any(|t| t.eq_ignore_ascii_case(table))
}

#[derive(Default)]
struct Out {
    graph: Vec<String>,
    sql: Vec<String>,
    notes: Vec<String>,
}

/// The statements that add `name` to `table`.
fn alter(m: &Mapping, table: &str, name: &str, kind: Kind, out: &mut Out) {
    let facts = m.tables.get(table);
    let exists = facts.is_some_and(|f| f.columns.iter().any(|c| c.name.eq_ignore_ascii_case(name)));
    // a property graph that lists the properties does not take a new column by itself
    if exists || m.listed.contains(table) {
        out.notes.push(format!(
            "The property graph lists the properties of {table}: add {} to its PROPERTIES with CREATE OR REPLACE PROPERTY GRAPH (conn.property_graph() gives the text)",
            quote(name)
        ));
        if exists {
            return;
        }
    } else if declared(m, table) {
        let column = column(table, name, kind, &mut out.notes);
        out.graph
            .push(format!("ALTER TABLE {} ADD {column}", ident(table)));
        return;
    }
    let strict = facts.is_some_and(|f| f.strict);
    // a table that was made in SQL takes its column in SQL; with no type it holds any value
    let ty = match kind {
        Kind::Is("INT64") => " INTEGER",
        Kind::Is("DOUBLE") => " REAL",
        Kind::Is("STRING") => " TEXT",
        Kind::Is("BOOL") if strict => {
            out.notes.push(format!(
                "A STRICT table has no boolean type: write toInteger() of the value of {table}.{name}"
            ));
            " INTEGER"
        }
        Kind::Is("BOOL") => " BOOLEAN",
        Kind::Nested => {
            out.notes.push(format!(
                "{table}.{name} is a list or a map: write it as a string of JSON"
            ));
            if strict { " TEXT" } else { " JSON" }
        }
        Kind::Is(_) => {
            // SQLite has no date type: the column holds text, which a date is written to as such
            out.notes.push(format!(
                "A column added in SQL holds {table}.{name} as text: write toString() of the value"
            ));
            " TEXT"
        }
        Kind::Unknown | Kind::Mixed => {
            let types = if strict {
                "INTEGER, REAL, or TEXT"
            } else {
                "INTEGER, REAL, TEXT, BOOLEAN, or JSON"
            };
            out.notes.push(format!(
                "The type of {table}.{name} cannot be known from this statement: put {types} in place of <type>"
            ));
            " <type>"
        }
    };
    out.sql.push(format!(
        "ALTER TABLE {} ADD COLUMN {}{ty}",
        quote(table),
        quote(name)
    ));
}

/// The columns to add, by table: each once, whichever labels of the table write it.
type Needed = Vec<(String, Vec<(String, Kind)>)>;

fn need(needed: &mut Needed, table: &str, name: &str, kind: Kind) {
    let i = needed
        .iter()
        .position(|(t, _)| t.eq_ignore_ascii_case(table))
        .unwrap_or_else(|| {
            needed.push((table.to_owned(), Vec::new()));
            needed.len() - 1
        });
    add(&mut needed[i].1, name, kind);
}

/// The constraint that a `MERGE` on `names` needs, where it adds one of them to a table.
fn merge_constraint(m: &Mapping, n: &NodeSource, label: &str, names: &[String], out: &mut Out) {
    let new = |k: &String| !n.properties.iter().any(|p| &p.name == k);
    if m.dynamic.contains_key(&n.table) || m.listed.contains(&n.table) || !names.iter().any(new) {
        return;
    }
    if declared(m, &n.table) {
        let statement = constraint(label, names);
        if !out.graph.contains(&statement) {
            out.graph.push(statement);
        }
        return;
    }
    let columns: Vec<String> = names
        .iter()
        .map(|k| {
            let column = n.properties.iter().find(|p| &p.name == k);
            quote(column.map_or(k, |p| &p.column))
        })
        .collect();
    let statement = format!(
        "CREATE UNIQUE INDEX {} ON {}({})",
        quote(&format!("{}_{}_unique", n.table, names.join("_"))),
        quote(&n.table),
        columns.join(", ")
    );
    if !out.sql.contains(&statement) {
        out.sql.push(statement);
    }
}

fn constraint(label: &str, names: &[String]) -> String {
    let each: Vec<String> = names.iter().map(|k| format!("n.{}", ident(k))).collect();
    let each = match each.as_slice() {
        [one] => one.clone(),
        _ => format!("({})", each.join(", ")),
    };
    format!(
        "CREATE CONSTRAINT FOR (n:{}) REQUIRE {each} IS UNIQUE",
        ident(label)
    )
}

/// The columns that the table of `source` lacks among `properties`.
fn missing<'a>(
    m: &Mapping,
    table: &str,
    mapped: &[crate::mapping::Property],
    properties: &'a [(String, Kind)],
) -> impl Iterator<Item = &'a (String, Kind)> {
    let json = m.dynamic.get(table).is_some_and(|d| d.properties.is_some());
    properties
        .iter()
        .filter(move |(k, _)| !json && !mapped.iter().any(|p| &p.name == k))
}

fn label_of<'a>(m: &'a Mapping, label: &str) -> Option<&'a str> {
    m.nodes
        .iter()
        .flat_map(|n| &n.labels)
        .find(|l| l.eq_ignore_ascii_case(label))
        .map(String::as_str)
}

fn type_of<'a>(m: &'a Mapping, name: &str) -> Option<&'a str> {
    m.relationships
        .iter()
        .find(|r| r.rel_type.eq_ignore_ascii_case(name))
        .map(|r| r.rel_type.as_str())
}

fn node_table(m: &Mapping, label: &str, w: &Written, out: &mut Out) {
    if let Some(known) = label_of(m, label) {
        out.notes.push(format!(
            "Labels are case sensitive: write (:{})",
            ident(known)
        ));
        return;
    }
    if type_of(m, label).is_some() {
        out.notes.push(format!(
            "{label} names a relationship type, so give the label another name"
        ));
        return;
    }
    let id = w
        .properties
        .iter()
        .find(|(k, _)| k == "id")
        .map(|(_, t)| *t);
    let mut columns = Vec::new();
    let whole = w.made > 0 && w.with_id == w.made && !w.repeated_id;
    let taken = |c: &str| w.properties.iter().any(|(k, _)| k.eq_ignore_ascii_case(c));
    let key = if let (Some(kind), true) = (id, whole) {
        columns.push(column(label, "id", kind, &mut out.notes));
        "id".to_owned()
    } else if !w.repeated_id && matches!(id, Some(Kind::Is("INT64"))) || !taken("id") {
        // a number that HumemDB counts where the pattern gives none
        columns.push("id SERIAL".to_owned());
        "id".to_owned()
    } else {
        let mut key = "node_id".to_owned();
        let mut n = 1;
        while taken(&key) {
            n += 1;
            key = format!("node_id_{n}");
        }
        columns.push(format!("{key} SERIAL"));
        key
    };
    for (k, kind) in &w.properties {
        if k != "id" || key != "id" {
            columns.push(column(label, k, *kind, &mut out.notes));
        }
    }
    out.graph.push(format!(
        "CREATE NODE TABLE {}({}, PRIMARY KEY ({key}))",
        ident(label),
        columns.join(", ")
    ));
    // a `MERGE` finds its node by a key or a uniqueness constraint on just what it writes
    for names in &w.merged {
        if names.as_slice() == [key.as_str()] {
            continue;
        }
        let statement = constraint(label, names);
        if !out.graph.contains(&statement) {
            out.graph.push(statement);
        }
    }
}

/// Why `CREATE REL TABLE` cannot end at the label of a table, or `None` where it can: the table
/// is one that the graph schema declared, or one that its keys map under its own name.
fn no_end(m: &Mapping, label: &str) -> Option<String> {
    let sources: Vec<usize> = m.sources_reading(label).collect();
    let fits = matches!(sources.as_slice(), [i] if {
        let n = &m.nodes[*i];
        declared(m, &n.table) || n.labels == [n.table.clone()]
    });
    (!sources.is_empty() && !fits).then(|| {
        format!(
            "CREATE REL TABLE cannot end at the label {label}, whose table CREATE NODE TABLE did not make: make a table for the relationship in SQL, and add it to the edge tables with CREATE OR REPLACE PROPERTY GRAPH"
        )
    })
}

/// `made` holds the labels that the statement writes, which are declared before the type.
fn rel_table(m: &Mapping, name: &str, w: &Written, made: &[String], out: &mut Out) {
    if let Some(known) = type_of(m, name) {
        out.notes.push(format!(
            "Relationship types are case sensitive: write [:{}]",
            ident(known)
        ));
        return;
    }
    if label_of(m, name).is_some() {
        out.notes.push(format!(
            "{name} names a node label, so give the relationship type another name"
        ));
        return;
    }
    let Some((from, to)) = w.ends.first() else {
        return;
    };
    if w.ends.len() > 1 {
        out.notes.push(format!(
            "A relationship type joins one pair of labels, and the statement writes {name} between several: name a type for each pair"
        ));
    }
    for label in [from, to].into_iter().flatten() {
        if let Some(why) = label_of(m, label).and_then(|known| no_end(m, known)) {
            out.notes.push(why);
            return;
        }
    }
    let mut end = |label: &Option<String>, which: &str, placeholder: &str| {
        let why = match label {
            Some(label) => match label_of(m, label) {
                Some(known) => return ident(known),
                None if made.contains(label) => return ident(label),
                None => format!("No node table has the label {label}"),
            },
            None => format!(
                "The label of the {which} node of {name} cannot be known from this statement"
            ),
        };
        out.notes.push(format!(
            "{why}: put the label of a node table in place of {placeholder}"
        ));
        placeholder.to_owned()
    };
    let (from, to) = (
        end(from, "start", "<source label>"),
        end(to, "end", "<target label>"),
    );
    let mut columns = vec![format!("FROM {from} TO {to}")];
    for (k, kind) in &w.properties {
        columns.push(column(name, k, *kind, &mut out.notes));
    }
    out.graph.push(format!(
        "CREATE REL TABLE {}({})",
        ident(name),
        columns.join(", ")
    ));
}

fn plan(m: &Mapping, tree: &ast::Query, known: &Known<'_>) -> Out {
    let (mut all, unnamed) = written(tree);
    if let Known::Ends(name, from, to) = known {
        let w = entry(&mut all, Name::Type((*name).to_owned()));
        // two labels of one table are one end
        let same = |said: &Option<String>, known: &Option<&str>| match (said, known) {
            (Some(a), Some(b)) => {
                a == b || {
                    let tables: Vec<usize> = m.sources_reading(a).collect();
                    !tables.is_empty() && tables == m.sources_reading(b).collect::<Vec<_>>()
                }
            }
            _ => true,
        };
        let mut found = false;
        for (start, end) in &mut w.ends {
            if same(start, from) && same(end, to) {
                found = true;
                *start = start.take().or_else(|| from.map(str::to_owned));
                *end = end.take().or_else(|| to.map(str::to_owned));
            }
        }
        if !found {
            w.ends
                .push((from.map(str::to_owned), to.map(str::to_owned)));
        }
        let mut seen = Vec::new();
        w.ends.retain(|e| {
            let new = !seen.contains(e);
            seen.push(e.clone());
            new
        });
    }
    let mut out = Out::default();
    let mut needed = Needed::new();
    let mut merges: Vec<(&NodeSource, &str, &[String])> = Vec::new();
    // node tables before the relationship tables that end at them
    all.sort_by_key(|w| matches!(w.name, Name::Type(_)));
    let made: Vec<String> = all
        .iter()
        .filter_map(|w| match &w.name {
            Name::Label(label) => Some(label.clone()),
            Name::Type(_) => None,
        })
        .collect();
    for w in &all {
        match &w.name {
            Name::Label(label) => {
                let sources: Vec<&NodeSource> =
                    m.sources_reading(label).map(|i| &m.nodes[i]).collect();
                match sources.as_slice() {
                    [] => node_table(m, label, w, &mut out),
                    [n] => {
                        for (k, kind) in missing(m, &n.table, &n.properties, &w.properties) {
                            need(&mut needed, &n.table, k, *kind);
                        }
                        for names in &w.merged {
                            if names != &n.key {
                                merges.push((n, label, names));
                            }
                        }
                    }
                    _ => {}
                }
            }
            Name::Type(name) => {
                let sources: Vec<_> = m
                    .relationships
                    .iter()
                    .filter(|r| &r.rel_type == name)
                    .collect();
                match sources.as_slice() {
                    [] => rel_table(m, name, w, &made, &mut out),
                    [r] => {
                        if let RelationshipOrigin::Table { table, .. } = &r.origin {
                            for (k, kind) in missing(m, table, &r.properties, &w.properties) {
                                need(&mut needed, table, k, *kind);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if let Known::Column(table, name) = known
        && !needed
            .iter()
            .any(|(t, c)| t.eq_ignore_ascii_case(table) && c.iter().any(|(k, _)| k == name))
    {
        // what is written on a node that no pattern names is what the refused write wrote
        let mut kinds = Vec::new();
        for (k, kind) in unnamed.iter().filter(|(k, _)| k == name) {
            add(&mut kinds, k, *kind);
        }
        if kinds.is_empty() {
            for (k, kind) in all.iter().flat_map(|w| &w.properties) {
                if k == name {
                    add(&mut kinds, k, *kind);
                }
            }
        }
        let kind = kinds.first().map_or(Kind::Unknown, |(_, kind)| *kind);
        need(&mut needed, table, name, kind);
    }
    for (table, columns) in &needed {
        for (name, kind) in columns {
            alter(m, table, name, *kind, &mut out);
        }
    }
    // after the columns that they cover
    for (n, label, names) in merges {
        merge_constraint(m, n, label, names, &mut out);
    }
    out
}

/// The statement that declares the type `new` from `from` to `to`, with the properties that the
/// statement writes on `name`, and what it cannot tell.
pub(crate) fn another_type(
    m: &Mapping,
    tree: &ast::Query,
    name: &str,
    new: &str,
    from: &str,
    to: &str,
) -> Result<(String, Vec<String>), String> {
    if let Some(why) = no_end(m, from).or_else(|| no_end(m, to)) {
        return Err(why);
    }
    let mut notes = Vec::new();
    let mut columns = vec![format!("FROM {} TO {}", ident(from), ident(to))];
    let name = Name::Type(name.to_owned());
    for w in written(tree).0.iter().filter(|w| w.name == name) {
        for (k, kind) in &w.properties {
            columns.push(column(new, k, *kind, &mut notes));
        }
    }
    let statement = format!("CREATE REL TABLE {}({})", ident(new), columns.join(", "));
    Ok((statement, notes))
}

/// `refused`, followed by what to run before the statement and what the statement cannot tell.
pub(crate) fn fix(m: &Mapping, tree: &ast::Query, known: &Known<'_>, refused: &str) -> String {
    let out = plan(m, tree, known);
    let mut text = refused.to_owned();
    if !out.graph.is_empty() {
        text.push_str(&format!(". Run: {}", out.graph.join("; ")));
    }
    if !out.sql.is_empty() {
        text.push_str(&format!(
            ". {} with conn.execute, since CREATE NODE TABLE did not make the table: {}",
            if out.graph.is_empty() { "Run" } else { "And" },
            out.sql.join("; ")
        ));
    }
    if !out.graph.is_empty() || !out.sql.is_empty() {
        text.push_str("; then this statement again");
    }
    for note in &out.notes {
        text.push_str(". ");
        text.push_str(note);
    }
    text
}

/// How to add a property to `table` when the statement does not name it: its key comes from a
/// parameter.
pub(crate) fn add_a_property(m: &Mapping, table: &str) -> String {
    if declared(m, table) {
        format!("ALTER TABLE {} ADD <property> <type>", ident(table))
    } else {
        format!(
            "ALTER TABLE {} ADD COLUMN <property> <type> with conn.execute",
            quote(table)
        )
    }
}
