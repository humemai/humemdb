//! What a refused write has to declare (#1323). A plain statement (`MATCH`, `CREATE`, `MERGE`,
//! `SET variable.key = literal`) whose names are plain words is answered with the statements
//! that declare what it writes. Anything else gets a note and no statement: the rules of the
//! graph DDL and of writes live where they are enforced, and are not repeated here.

use crate::mapping::{Mapping, RelationshipOrigin};
use crate::render::quote;
use crate::syntax::ast;

/// Why there is no statement to run: something to say, or nothing beyond the refusal itself.
type No = Option<String>;

/// A label or a relationship type that the statement writes.
#[derive(Default)]
struct Written<'a> {
    name: &'a str,
    is_type: bool,
    properties: Vec<(&'a str, &'static str)>,
    /// For each node pattern that makes a row, the properties that give the row a value, and the
    /// values of `id` of all of them.
    rows: Vec<Vec<&'a str>>,
    ids: Vec<String>,
    /// The property names of a `MERGE` of one node.
    merged: Option<Vec<&'a str>>,
    /// The property names that a `SET` changes.
    sets: Vec<&'a str>,
    /// The labels at the start and the end of a relationship.
    ends: Option<(&'a str, &'a str)>,
}

struct Walk<'a> {
    mapping: &'a Mapping,
    written: Vec<Written<'a>>,
    /// Variables of one label or one type: the name, and whether it is a type.
    variables: Vec<(&'a str, &'a str, bool)>,
    matched: bool,
    /// The variables that `CREATE` bound.
    made: Vec<&'a str>,
}

impl<'a> Walk<'a> {
    fn entry(&mut self, name: &'a str, is_type: bool) -> &mut Written<'a> {
        let found = self
            .written
            .iter()
            .position(|w| w.name == name && w.is_type == is_type);
        let i = found.unwrap_or_else(|| {
            self.written.push(Written {
                name,
                is_type,
                ..Written::default()
            });
            self.written.len() - 1
        });
        &mut self.written[i]
    }

    fn variable(&self, variable: &ast::Name) -> Option<(&'a str, bool)> {
        self.variables
            .iter()
            .find(|v| v.0 == variable.text)
            .map(|v| (v.1, v.2))
    }

    fn bind(&mut self, variable: &'a Option<ast::Name>, names: &'a [ast::Name], is_type: bool) {
        if let (Some(v), [one]) = (variable, names) {
            self.variables.push((&v.text, &one.text, is_type));
        }
    }

    /// The label of a node: the one it is written with, or that of its variable.
    fn label(&self, n: &'a ast::NodePattern) -> Result<&'a str, No> {
        match (n.labels.as_slice(), &n.variable) {
            ([one], _) => Ok(&one.text),
            ([], Some(v)) => match self.variable(v) {
                Some((label, false)) => Ok(label),
                _ => Err(None),
            },
            _ => Err(None),
        }
    }

    fn property(
        &mut self,
        name: &'a str,
        is_type: bool,
        key: &'a str,
        value: &ast::Expr,
    ) -> Result<(), No> {
        // a list that the property exists for needs nothing declared, empty or not
        if matches!(value.kind, ast::ExprKind::List(_))
            && declared(self.mapping, name, is_type, key)
        {
            return Ok(());
        }
        let Some(ty) = literal(value, &format!("{name}.{key}"))? else {
            return Ok(());
        };
        let w = self.entry(name, is_type);
        match w
            .properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
        {
            None => w.properties.push((key, ty)),
            Some(&(k, t)) if k == key && t == ty => {}
            Some(&(k, _)) if k == key => {
                return Err(Some(format!(
                    "{name}.{key} is written with values of two types, and a property has one: declare it first"
                )));
            }
            Some(_) => return Err(None),
        }
        Ok(())
    }

    fn write(&mut self, path: &'a ast::PathPattern, merge: bool) -> Result<(), No> {
        let nodes = || std::iter::once(&path.start).chain(path.steps.iter().map(|(_, n)| n));
        // a `MERGE` pattern with a null is refused whatever is declared
        let properties = nodes()
            .map(|n| &n.properties)
            .chain(path.steps.iter().map(|(r, _)| &r.properties));
        if merge
            && properties.flatten().any(|p| {
                matches!(p, ast::Properties::Map(e) if e.iter().any(|(_, v)| v.kind == ast::ExprKind::Null))
            })
        {
            return Err(None);
        }
        // a `MERGE` writes one relationship at most
        if merge
            && nodes().any(|n| {
                matches!(&n.properties, Some(ast::Properties::Map(e)) if e.iter().any(|(_, v)| matches!(v.kind, ast::ExprKind::List(_))))
            })
        {
            return Err(Some(
                "MERGE does not find a node by a list: MERGE on a property of a simple type, and write the list in ON CREATE SET".to_owned(),
            ));
        }
        if merge && path.steps.len() > 1 {
            return Err(None);
        }
        // the nodes of a `MERGE` of a relationship are bound before it
        let bound = merge && !path.steps.is_empty();
        for n in nodes() {
            let reference = n.labels.is_empty()
                && n.properties.is_none()
                && n.variable
                    .as_ref()
                    .is_some_and(|v| self.variable(v).is_some());
            if reference {
                continue;
            }
            let ([label], false) = (n.labels.as_slice(), bound) else {
                return Err(None);
            };
            let entries = match &n.properties {
                None => &[][..],
                Some(ast::Properties::Map(entries)) => entries.as_slice(),
                Some(ast::Properties::Parameter(_)) => return Err(None),
            };
            let w = self.entry(&label.text, false);
            if repeats(entries) {
                return Err(None);
            }
            w.rows.push(
                entries
                    .iter()
                    .filter(|(_, v)| v.kind != ast::ExprKind::Null)
                    .map(|(k, _)| k.text.as_str())
                    .collect(),
            );
            if merge {
                if w.merged.is_some() || entries.is_empty() {
                    return Err(None);
                }
                w.merged = Some(entries.iter().map(|(k, _)| k.text.as_str()).collect());
            }
            for (key, value) in entries {
                if key.text == "id" {
                    match &value.kind {
                        ast::ExprKind::Integer(i) => w.ids.push(format!("i{i}")),
                        ast::ExprKind::String(s) => w.ids.push(format!("s{s}")),
                        ast::ExprKind::Unary(ast::UnaryOp::Negate, x) => match x.kind {
                            ast::ExprKind::Integer(i) => {
                                w.ids.push(format!("i{}", i.checked_neg().ok_or(None)?));
                            }
                            _ => return Err(None),
                        },
                        _ => return Err(None),
                    }
                }
            }
            for (key, value) in entries {
                self.property(&label.text, false, &key.text, value)?;
            }
            self.bind(&n.variable, &n.labels, false);
            if !merge {
                self.made.extend(n.variable.iter().map(|v| v.text.as_str()));
            }
        }
        let mut left = &path.start;
        for (r, right) in &path.steps {
            let ([t], None) = (r.types.as_slice(), r.length) else {
                return Err(None);
            };
            let (from, to) = match r.direction {
                ast::Direction::Out => (left, right),
                ast::Direction::In => (right, left),
                _ => return Err(None),
            };
            let ends = (self.label(from)?, self.label(to)?);
            let w = self.entry(&t.text, true);
            if w.ends.is_some_and(|have| have != ends) {
                return Err(None);
            }
            w.ends = Some(ends);
            match &r.properties {
                None => {}
                Some(ast::Properties::Map(entries)) => {
                    if repeats(entries) {
                        return Err(None);
                    }
                    for (key, value) in entries {
                        self.property(&t.text, true, &key.text, value)?;
                    }
                }
                Some(ast::Properties::Parameter(_)) => return Err(None),
            }
            self.bind(&r.variable, &r.types, true);
            if !merge {
                self.made.extend(r.variable.iter().map(|v| v.text.as_str()));
            }
            left = right;
        }
        Ok(())
    }

    /// `updates` is false for `ON CREATE SET`, whose values are those of a new row.
    fn set(&mut self, item: &'a ast::SetItem, updates: bool) -> Result<(), No> {
        let ast::SetItem::Property {
            variable,
            key,
            value: Some(value),
            ..
        } = item
        else {
            return Err(None);
        };
        let (name, is_type) = self.variable(variable).ok_or(None)?;
        if updates {
            self.entry(name, is_type).sets.push(&key.text);
        } else if !is_type
            && value.kind != ast::ExprKind::Null
            && let Some(row) = self.entry(name, is_type).rows.last_mut()
        {
            row.push(&key.text);
        }
        self.property(name, is_type, &key.text, value)
    }

    fn clause(&mut self, clause: &'a ast::Clause) -> Result<(), No> {
        match clause {
            ast::Clause::Match(m) => {
                self.matched = true;
                for p in &m.patterns {
                    for n in std::iter::once(&p.start).chain(p.steps.iter().map(|(_, n)| n)) {
                        self.bind(&n.variable, &n.labels, false);
                    }
                    for (r, _) in &p.steps {
                        if r.length.is_none() {
                            self.bind(&r.variable, &r.types, true);
                        }
                    }
                }
            }
            ast::Clause::Create(c) => {
                for p in &c.patterns {
                    self.write(p, false)?;
                }
            }
            ast::Clause::Merge(m) => {
                self.write(&m.pattern, true)?;
                // `ON CREATE SET` and `ON MATCH SET` change only what the `MERGE` writes
                let own = match m.pattern.steps.first() {
                    Some((r, _)) => &r.variable,
                    None => &m.pattern.start.variable,
                };
                let own = own.as_ref().map(|v| v.text.as_str());
                if m.on_create.iter().chain(&m.on_match).any(|item| {
                    let (ast::SetItem::Property { variable, .. }
                    | ast::SetItem::Map { variable, .. }) = item;
                    own != Some(variable.text.as_str())
                }) {
                    return Err(Some(
                        "ON CREATE SET and ON MATCH SET change what their MERGE writes: write another change as a SET after the MERGE, where it should happen whether the MERGE matched or created".to_owned(),
                    ));
                }
                if rewrites(m) {
                    return Err(None);
                }
                for item in &m.on_create {
                    self.set(item, false)?;
                }
                for item in &m.on_match {
                    self.set(item, true)?;
                }
            }
            ast::Clause::Set(s) => {
                for item in &s.items {
                    // a `SET` of a row that the same statement makes is refused
                    if matches!(item, ast::SetItem::Property { variable, .. } if self.made.contains(&variable.text.as_str()))
                    {
                        return Err(None);
                    }
                    self.set(item, true)?;
                }
            }
            ast::Clause::Return(_) => {}
            _ => return Err(None),
        }
        Ok(())
    }
}

/// Whether a map writes a property twice, which no write takes.
fn repeats(entries: &[(ast::Name, ast::Expr)]) -> bool {
    entries
        .iter()
        .enumerate()
        .any(|(i, (k, _))| entries[..i].iter().any(|(x, _)| x.text == k.text))
}

/// The variable and the key that a `SET` item writes, where it writes one property.
fn target(item: &ast::SetItem) -> Option<(&String, &String)> {
    match item {
        ast::SetItem::Property { variable, key, .. } => Some((&variable.text, &key.text)),
        ast::SetItem::Map { .. } => None,
    }
}

/// Whether `ON CREATE SET` or `ON MATCH SET` writes a property of the pattern again, or
/// `ON CREATE SET` writes one twice.
fn rewrites(m: &ast::Merge) -> bool {
    let nodes = std::iter::once(&m.pattern.start).chain(m.pattern.steps.iter().map(|(_, n)| n));
    let pattern = nodes.map(|n| (&n.variable, &n.properties)).chain(
        m.pattern
            .steps
            .iter()
            .map(|(r, _)| (&r.variable, &r.properties)),
    );
    let mut own = Vec::new();
    for (variable, properties) in pattern {
        if let (Some(v), Some(ast::Properties::Map(entries))) = (variable, properties) {
            own.extend(entries.iter().map(|(k, _)| (&v.text, &k.text)));
        }
    }
    let matched = m
        .on_match
        .iter()
        .filter_map(target)
        .any(|t| own.contains(&t));
    matched
        || m.on_create.iter().filter_map(target).any(|t| {
            let again = own.contains(&t);
            own.push(t);
            again
        })
}

/// Whether the label or the type `name` has the property `key`.
fn declared(m: &Mapping, name: &str, is_type: bool, key: &str) -> bool {
    let has = |p: &[crate::mapping::Property]| p.iter().any(|p| p.name == key);
    if is_type {
        m.relationships
            .iter()
            .any(|r| r.rel_type == name && has(&r.properties))
    } else {
        m.nodes
            .iter()
            .any(|n| n.labels.iter().any(|l| l == name) && has(&n.properties))
    }
}

fn list_fix(what: &str) -> String {
    format!(
        "{what} is a list, and a column holds a list of strings, integers, floats, or booleans, \
         all of one type and with no null: declare it as STRING[], INT64[], DOUBLE[], or BOOL[]"
    )
}

/// The column type of a literal; `None` for a null, which writes no property.
fn literal(e: &ast::Expr, what: &str) -> Result<Option<&'static str>, No> {
    use ast::ExprKind as E;
    Ok(Some(match &e.kind {
        E::Null => return Ok(None),
        E::Integer(_) => "INT64",
        E::Float(_) => "DOUBLE",
        E::String(_) => "STRING",
        E::Bool(_) => "BOOL",
        E::Unary(ast::UnaryOp::Negate, x) => match x.kind {
            E::Integer(i) if i.checked_neg().is_some() => "INT64",
            E::Float(_) => "DOUBLE",
            _ => return Err(None),
        },
        E::List(items) => {
            let mut types = items.iter().map(|x| literal(x, what));
            let list = match types.next() {
                Some(Ok(Some("STRING"))) => "STRING[]",
                Some(Ok(Some("INT64"))) => "INT64[]",
                Some(Ok(Some("DOUBLE"))) => "DOUBLE[]",
                Some(Ok(Some("BOOL"))) => "BOOL[]",
                _ => return Err(Some(list_fix(what))),
            };
            let first = list.strip_suffix("[]");
            if types.any(|t| t.ok().flatten() != first) {
                return Err(Some(list_fix(what)));
            }
            list
        }
        E::Map(_) => {
            return Err(Some(format!(
                "{what} is a map, and a graph table has no such type: write it as a string of JSON"
            )));
        }
        E::Function {
            name, arguments, ..
        } if matches!(arguments.as_slice(), [a] if matches!(a.kind, E::String(_))) => {
            match name.text.to_ascii_lowercase().as_str() {
                "date" => "DATE",
                "datetime" => "TIMESTAMPTZ",
                "localdatetime" => "TIMESTAMP",
                _ => return Err(None),
            }
        }
        _ => return Err(None),
    }))
}

/// Whether `name` stands as written in the graph DDL and in Cypher: a word that neither reads as
/// its own, and that HumemDB and SQLite do not reserve.
fn plain(name: &str) -> bool {
    let l = name.to_ascii_lowercase();
    let taken = [
        "primary",
        "from",
        "to",
        "if",
        "column",
        "table",
        "one_one",
        "one_many",
        "many_one",
        "many_many",
        "src",
        "dst",
        "rowid",
        "oid",
        "_rowid_",
    ];
    !taken.contains(&l.as_str())
        && !["humemdb_", "sqlite_", "src_", "dst_"]
            .iter()
            .any(|p| l.starts_with(p))
        && l.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Whether `CREATE NODE TABLE` or `CREATE REL TABLE` declared `table`.
fn ours(m: &Mapping, table: &str) -> bool {
    m.declared.iter().any(|t| t.eq_ignore_ascii_case(table))
}

/// Whether `key` is the primary key or a unique index of `table`.
fn unique(m: &Mapping, table: &str, key: &[String]) -> bool {
    m.tables.get(table).is_some_and(|f| {
        f.unique.iter().any(|u| {
            u.len() == key.len()
                && key
                    .iter()
                    .all(|k| u.iter().any(|c| c.eq_ignore_ascii_case(k)))
        })
    })
}

/// The label or type of the mapping that is `name`, or else one that is `name` in another case.
fn known<'m>(m: &'m Mapping, name: &str, is_type: bool) -> Option<&'m str> {
    let all: Vec<&str> = if is_type {
        m.relationships
            .iter()
            .map(|r| r.rel_type.as_str())
            .collect()
    } else {
        let labels = m.nodes.iter().flat_map(|n| &n.labels);
        labels.map(String::as_str).collect()
    };
    all.iter()
        .find(|x| **x == name)
        .or_else(|| all.iter().find(|x| x.eq_ignore_ascii_case(name)))
        .copied()
}

/// The `ALTER TABLE` statements that add what `table` lacks of `w`.
fn alter(
    m: &Mapping,
    table: &str,
    mapped: &[crate::mapping::Property],
    w: &Written<'_>,
    run: &mut Vec<String>,
) -> Result<(), No> {
    for (key, ty) in &w.properties {
        if mapped.iter().any(|p| p.name == *key) {
            continue;
        }
        if !ours(m, table) {
            return Err(Some(format!(
                "CREATE NODE TABLE did not make the table {table}: add the column {key} to it with ALTER TABLE in SQL first"
            )));
        }
        let exists = m
            .tables
            .get(table)
            .is_some_and(|f| f.columns.iter().any(|c| c.name.eq_ignore_ascii_case(key)));
        // the table of one pair of a type is changed by the type's name
        let name = m.pair_of(table).unwrap_or(table);
        let another = name != table
            && m.schema
                .as_ref()
                .is_some_and(|s| s.names.contains(&name.to_ascii_lowercase()));
        if exists || another || !plain(name) || !plain(key) {
            return Err(None);
        }
        run.push(format!("ALTER TABLE {name} ADD {key} {ty}"));
    }
    Ok(())
}

/// The statements that declare what `tree` writes and the mapping lacks.
fn plan(m: &Mapping, tree: &ast::Query) -> Result<Vec<String>, No> {
    let mut walk = Walk {
        mapping: m,
        written: Vec::new(),
        variables: Vec::new(),
        matched: false,
        made: Vec::new(),
    };
    for clause in &tree.clauses {
        walk.clause(clause)?;
    }
    let mut all = walk.written;
    // node tables before the relationship tables that end at them
    all.sort_by_key(|w| w.is_type);
    for (i, w) in all.iter().enumerate() {
        if all[..i].iter().any(|x| x.name.eq_ignore_ascii_case(w.name)) {
            return Err(Some(format!(
                "The statement uses the name {} twice, as a label and a type or in two cases: each table needs its own name",
                w.name
            )));
        }
        if let Some(have) = known(m, w.name, w.is_type)
            && have != w.name
        {
            return Err(Some(if w.is_type {
                format!("Relationship types are case sensitive: write [:{have}]")
            } else {
                format!("Labels are case sensitive: write (:{have})")
            }));
        }
    }
    let new = |w: &Written<'_>| known(m, w.name, w.is_type).is_none();
    let mut run = Vec::new();
    for w in &all {
        if new(w) {
            let used = known(m, w.name, !w.is_type).is_some()
                || m.nodes.iter().any(|n| n.table.eq_ignore_ascii_case(w.name))
                || m.declared.iter().any(|t| t.eq_ignore_ascii_case(w.name))
                || m.schema
                    .as_ref()
                    .is_some_and(|s| s.names.contains(&w.name.to_ascii_lowercase()));
            if used || !plain(w.name) || w.properties.iter().any(|(k, _)| !plain(k)) {
                return Err(None);
            }
        }
        let mut columns: Vec<String> = w
            .properties
            .iter()
            .map(|(k, ty)| format!("{k} {ty}"))
            .collect();
        if w.is_type {
            let sources: Vec<_> = m
                .relationships
                .iter()
                .filter(|r| r.rel_type == w.name)
                .collect();
            match sources.as_slice() {
                [] => {
                    if w.sets.iter().any(|k| k.eq_ignore_ascii_case("id")) {
                        return Err(None);
                    }
                    let (from, to) = w.ends.ok_or(None)?;
                    for label in [from, to] {
                        let same: Vec<_> = m
                            .nodes
                            .iter()
                            .filter(|n| n.labels.iter().any(|l| l.eq_ignore_ascii_case(label)))
                            .collect();
                        let declared = match same[..] {
                            [n] => {
                                known(m, label, false) == Some(label)
                                    && ours(m, &n.table)
                                    && unique(m, &n.table, &n.key)
                            }
                            [] => all
                                .iter()
                                .any(|x| !x.is_type && x.name == label && !x.rows.is_empty()),
                            _ => false,
                        };
                        if !declared && known(m, label, false).is_none() {
                            return Err(Some(format!(
                                "No node table has the label {label}, and no relationship table has the type {}: declare them first",
                                w.name
                            )));
                        }
                        if !declared || !plain(label) {
                            return Err(None);
                        }
                    }
                    columns.insert(0, format!("FROM {from} TO {to}"));
                    run.push(format!(
                        "CREATE REL TABLE {}({})",
                        w.name,
                        columns.join(", ")
                    ));
                }
                several => {
                    let is = |label: &str, end: &str| {
                        m.sources_of(label)
                            .any(|i| m.nodes[i].table.eq_ignore_ascii_case(end))
                    };
                    // a type that joins several pairs has one table for each
                    let pairs = several.len() > 1;
                    if pairs
                        && !several.iter().all(|r| {
                            matches!(&r.origin, RelationshipOrigin::Table { table, .. } if m.pair_of(table).is_some())
                        })
                    {
                        return Err(None);
                    }
                    let r = several
                        .iter()
                        .find(|r| {
                            w.ends.is_none_or(|(from, to)| {
                                is(from, &r.from.table) && is(to, &r.to.table)
                            })
                        })
                        .ok_or(None)?;
                    let RelationshipOrigin::Table { table, key } = &r.origin else {
                        return Err(None);
                    };
                    // a `SET` needs a key of one column, and does not change it
                    if !w.sets.is_empty()
                        && (key.len() != 1
                            || w.sets.iter().any(|k| k.eq_ignore_ascii_case(&key[0])))
                    {
                        return Err(None);
                    }
                    alter(m, table, &r.properties, w, &mut run)?;
                }
            }
            continue;
        }
        let sources: Vec<usize> = m.sources_of(w.name).collect();
        let (names, has) = match sources.as_slice() {
            [] => {
                // the table to declare is keyed by `id`, which a `SET` does not change
                if w.rows.is_empty() || w.sets.iter().any(|k| k.eq_ignore_ascii_case("id")) {
                    return Err(None);
                }
                if w.ids.is_empty() {
                    if w.properties
                        .iter()
                        .any(|(k, _)| k.eq_ignore_ascii_case("id"))
                    {
                        return Err(None);
                    }
                    columns.insert(0, "id SERIAL".to_owned());
                } else {
                    // `id` is the key where every node gives its own
                    let mut values = w.ids.clone();
                    values.sort_unstable();
                    values.dedup();
                    if walk.matched || values.len() != w.rows.len() {
                        return Err(None);
                    }
                }
                run.push(format!(
                    "CREATE NODE TABLE {}({}, PRIMARY KEY (id))",
                    w.name,
                    columns.join(", ")
                ));
                (w.merged.as_ref(), vec!["id".to_owned()])
            }
            [i] => {
                let n = &m.nodes[*i];
                if w.merged.is_some() && n.key.len() != 1 {
                    return Err(None);
                }
                // a `SET` needs a key of one column, and does not change it
                let is_key = |name: &&str| {
                    n.properties.iter().any(|p| {
                        p.name == *name && n.key.iter().any(|k| k.eq_ignore_ascii_case(&p.column))
                    })
                };
                if !w.sets.is_empty() && (n.key.len() != 1 || w.sets.iter().any(is_key)) {
                    return Err(None);
                }
                alter(m, &n.table, &n.properties, w, &mut run)?;
                // a new row gives each key column that the database does not fill
                let filled = |key: &String| {
                    m.tables.get(&n.table).is_some_and(|f| {
                        f.rowid
                            .as_ref()
                            .is_some_and(|c| c.eq_ignore_ascii_case(key))
                            || f.columns
                                .iter()
                                .any(|c| c.name.eq_ignore_ascii_case(key) && c.default.is_some())
                    })
                };
                let given = |key: &String| {
                    w.rows.iter().all(|row| {
                        row.iter().any(|name| {
                            n.properties
                                .iter()
                                .any(|p| p.name == *name && p.column.eq_ignore_ascii_case(key))
                        })
                    })
                };
                if !n.key.iter().all(|key| filled(key) || given(key)) {
                    return Err(None);
                }
                let new_name = |k: &&str| !n.properties.iter().any(|p| p.name == *k);
                let added = w
                    .merged
                    .as_ref()
                    .is_some_and(|names| names.iter().any(new_name));
                if added && !ours(m, &n.table) {
                    return Err(None);
                }
                // a `MERGE` on columns that exist finds its node by the key or by a uniqueness
                // constraint that the table has already
                if !added && let Some(names) = &w.merged {
                    let columns: Vec<String> = names
                        .iter()
                        .filter_map(|k| n.properties.iter().find(|p| p.name == *k))
                        .map(|p| p.column.clone())
                        .collect();
                    if !unique(m, &n.table, &columns) {
                        return Err(None);
                    }
                }
                (w.merged.as_ref().filter(|_| added), n.key.clone())
            }
            _ => return Err(None),
        };
        // a `MERGE` finds its node by a key or a uniqueness constraint on just what it writes
        if let Some(names) = names
            && *names != has
        {
            if w.rows.len() != 1 || !names.iter().all(|k| plain(k)) {
                return Err(None);
            }
            let each: Vec<String> = names.iter().map(|k| format!("n.{k}")).collect();
            let each = match each.as_slice() {
                [one] => one.clone(),
                _ => format!("({})", each.join(", ")),
            };
            run.push(format!(
                "CREATE CONSTRAINT FOR (n:{}) REQUIRE {each} IS UNIQUE",
                w.name
            ));
        }
    }
    Ok(run)
}

/// `refused`, followed by what to run before the statement, or else by a note: `first`, where
/// there is nothing more exact to say.
pub(crate) fn fix(m: &Mapping, tree: &ast::Query, refused: &str, first: &str) -> String {
    let note = match plan(m, tree) {
        Ok(run) if !run.is_empty() => {
            return format!(
                "{refused}. Run: {}; then this statement again",
                run.join("; ")
            );
        }
        Ok(_) | Err(None) => first.to_owned(),
        Err(Some(note)) => note,
    };
    if note.is_empty() {
        refused.to_owned()
    } else {
        format!("{refused}. {note}")
    }
}

/// How to add a property to `table` when the statement does not name it: its key comes from a
/// parameter.
pub(crate) fn add_a_property(m: &Mapping, table: &str) -> String {
    if m.declared.iter().any(|t| t.eq_ignore_ascii_case(table)) {
        let table = m.pair_of(table).unwrap_or(table);
        let name = if plain(table) {
            table.to_owned()
        } else {
            format!("`{}`", table.replace('`', "``"))
        };
        format!("ALTER TABLE {name} ADD <property> <type>")
    } else {
        format!(
            "ALTER TABLE {} ADD COLUMN <property> <type> with conn.execute",
            quote(table)
        )
    }
}
