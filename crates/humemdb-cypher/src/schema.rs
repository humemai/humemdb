//! Schema commands bound against the mapping and rendered: `CREATE INDEX ... IF NOT EXISTS` and
//! `CREATE CONSTRAINT ... IS UNIQUE` (support matrix rows `schema.index.create` and
//! `schema.constraint.unique`).
//!
//! An index becomes one SQLite index per table that carries the label (or the relationship type)
//! and maps every key, named as the statement names it (`<name>_<table>` when there are several
//! tables), or `humemdb_<table>_<columns>` when it gives no name. A uniqueness constraint becomes
//! one unique index, so it needs the label on exactly one table: a unique index on each of
//! several tables would not hold across them. SQLite's `IF NOT EXISTS` is silent, so the caller
//! gets no notice where Neo4j notifies that the index or constraint exists already.

use crate::mapping::{Mapping, RelationshipOrigin};
use crate::render::{Dialect, quote};
use crate::syntax::ast::{Name, Schema, SchemaKind, SchemaTarget};
use crate::syntax::{self, Span};
use crate::{Access, Error, Program, Step};

fn refuse(query: &str, feature: &'static str, span: Span, fix: &'static str) -> Error {
    match syntax::refuse(query, feature, span, Some(fix)) {
        syntax::Error::Unsupported(u) => Error::Unsupported(u),
        syntax::Error::Syntax(s) => Error::Syntax(s),
    }
}

/// The tables the command covers, each with the columns of its keys in the order written.
fn targets(s: &Schema, mapping: &Mapping) -> (usize, Vec<(String, Vec<String>)>) {
    let mut candidates: Vec<(&str, Vec<(&str, &str)>)> = Vec::new();
    match &s.target {
        SchemaTarget::Label(l) => {
            for n in mapping.nodes.iter().filter(|n| n.labels.contains(&l.text)) {
                let props = n
                    .properties
                    .iter()
                    .map(|p| (p.name.as_str(), p.column.as_str()));
                candidates.push((n.table.as_str(), props.collect()));
            }
        }
        SchemaTarget::RelationshipType(t) => {
            for r in mapping
                .relationships
                .iter()
                .filter(|r| r.rel_type == t.text)
            {
                let table = match &r.origin {
                    RelationshipOrigin::Table { table, .. } => table,
                    RelationshipOrigin::ForeignKey { table } => table,
                };
                let props = r
                    .properties
                    .iter()
                    .map(|p| (p.name.as_str(), p.column.as_str()));
                candidates.push((table.as_str(), props.collect()));
            }
        }
    }
    let carriers = candidates.len();
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (table, props) in candidates {
        let columns: Option<Vec<String>> = s
            .properties
            .iter()
            .map(|k| {
                props
                    .iter()
                    .find(|(name, _)| *name == k.text)
                    .map(|(_, c)| (*c).to_owned())
            })
            .collect();
        if let Some(columns) = columns {
            let t = (table.to_owned(), columns);
            if !out.contains(&t) {
                out.push(t);
            }
        }
    }
    (carriers, out)
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The check before a uniqueness constraint: a row when a plain (not unique, not partial) index
/// of `table` has exactly `columns`, in order. Neo4j 2026.10.2 refuses the constraint then, even
/// with `IF NOT EXISTS` (`Neo.ClientError.Schema.IndexAlreadyExists`, recorded in the `schema`
/// suite of the conformance cases).
fn index_check(table: &str, columns: &[String]) -> String {
    let mut keys = format!(
        "(SELECT count(*) FROM pragma_index_info(l.name)) = {}",
        columns.len()
    );
    for (i, c) in columns.iter().enumerate() {
        keys.push_str(&format!(
            " AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = {i}) = {}",
            literal(c)
        ));
    }
    format!(
        "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an \
         index ' || l.name || ' on these keys of ' || {table} || '; a constraint cannot be \
         created until the index has been dropped' AS message FROM pragma_index_list({table}) AS l \
         WHERE l.\"unique\" = 0 AND l.partial = 0 AND {keys} LIMIT 1",
        table = literal(table)
    )
}

fn index_name(
    given: Option<&Name>,
    kind: SchemaKind,
    table: &str,
    columns: &[String],
    several: bool,
) -> String {
    match given {
        Some(n) if several => format!("{}_{table}", n.text),
        Some(n) => n.text.clone(),
        None => {
            let mut name = format!("humemdb_{table}_{}", columns.join("_"));
            if kind == SchemaKind::Unique {
                name.push_str("_unique");
            }
            name
        }
    }
}

pub(crate) fn compile(
    query: &str,
    s: &Schema,
    mapping: &Mapping,
    dialect: Dialect,
) -> Result<Program, Error> {
    let Dialect::Sqlite = dialect;
    let row = match s.kind {
        SchemaKind::Index => "schema.index.create",
        SchemaKind::Unique => "schema.constraint.unique",
    };
    let target_span = match &s.target {
        SchemaTarget::Label(n) | SchemaTarget::RelationshipType(n) => n.span,
    };
    if s.kind == SchemaKind::Unique && matches!(s.target, SchemaTarget::RelationshipType(_)) {
        return Err(refuse(
            query,
            row,
            target_span,
            "uniqueness on a relationship type is not built; create a unique index in SQL on the \
             relationship's table",
        ));
    }
    let (carriers, tables) = targets(s, mapping);
    if carriers == 0 {
        return Err(refuse(
            query,
            row,
            target_span,
            "no table of the mapping carries this label or type; map a table to it first",
        ));
    }
    if tables.is_empty() {
        return Err(refuse(
            query,
            row,
            s.properties.first().map_or(s.span, |p| p.span),
            "a key of the command is not a property of the mapping; map its column first",
        ));
    }
    if s.kind == SchemaKind::Unique && (carriers > 1 || tables.len() > 1) {
        return Err(refuse(
            query,
            row,
            target_span,
            "the label is on several tables, and a unique index on each would not hold across \
             them; create the unique indexes in SQL",
        ));
    }
    let several = tables.len() > 1;
    let unique = if s.kind == SchemaKind::Unique {
        "UNIQUE "
    } else {
        ""
    };
    let mut steps: Vec<Step> = Vec::new();
    if s.kind == SchemaKind::Unique {
        let (table, columns) = &tables[0];
        steps.push(Step::Query {
            sql: index_check(table, columns),
            binds: Vec::new(),
        });
    }
    steps.extend(tables.iter().map(|(table, columns)| {
        let name = index_name(s.name.as_ref(), s.kind, table, columns, several);
        let cols: Vec<String> = columns.iter().map(|c| quote(c)).collect();
        Step::Execute {
            sql: format!(
                "CREATE {unique}INDEX IF NOT EXISTS {} ON {} ({})",
                quote(&name),
                quote(table),
                cols.join(", ")
            ),
            binds: Vec::new(),
        }
    }));
    Ok(Program {
        steps,
        parameters: Vec::new(),
        columns: Vec::new(),
        access: Access::Schema,
        notes: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use crate::mapping::{NodeSource, Property, ValueType};
    use crate::resolve::tests::sample;
    use crate::{Access, Dialect, Error, Options, Step, compile};

    fn sql(q: &str, m: &crate::mapping::Mapping) -> Vec<String> {
        let p = compile(q, m, Dialect::Sqlite, &Options::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        assert_eq!(p.access, Access::Schema);
        assert!(p.columns.is_empty() && p.parameters.is_empty());
        p.steps
            .into_iter()
            .filter_map(|s| match s {
                Step::Execute { sql, binds } => {
                    assert!(binds.is_empty());
                    Some(sql)
                }
                Step::Query { sql, .. } => {
                    assert!(q.contains("CONSTRAINT"), "{q}: a check before an index");
                    assert!(sql.starts_with("SELECT 'Neo.ClientError.Schema.IndexAlreadyExists'"));
                    None
                }
                other => panic!("{q}: a schema program with {other:?}"),
            })
            .collect()
    }

    #[test]
    fn the_check_before_a_constraint_finds_a_plain_index_on_the_same_keys() {
        let m = sample();
        let p = compile(
            "CREATE CONSTRAINT c IF NOT EXISTS FOR (p:Person) REQUIRE (p.name, p.age) IS UNIQUE",
            &m,
            Dialect::Sqlite,
            &Options::default(),
        )
        .unwrap();
        let Step::Query { sql, .. } = &p.steps[0] else {
            panic!("{:?}", p.steps)
        };
        assert!(sql.contains("pragma_index_list('Person')"), "{sql}");
        assert!(
            sql.contains("seqno = 0) = 'name'") && sql.contains("seqno = 1) = 'age'"),
            "{sql}"
        );
        assert!(
            sql.contains("count(*) FROM pragma_index_info(l.name)) = 2"),
            "{sql}"
        );
    }

    fn refused(q: &str, m: &crate::mapping::Mapping) -> (&'static str, &'static str) {
        match compile(q, m, Dialect::Sqlite, &Options::default()) {
            Err(Error::Unsupported(u)) => (u.feature, u.fix.unwrap_or("")),
            other => panic!("{q}: expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn an_index_is_named_as_the_statement_names_it() {
        let m = sample();
        assert_eq!(
            sql(
                "CREATE INDEX person_name IF NOT EXISTS FOR (p:Person) ON (p.name)",
                &m
            ),
            [r#"CREATE INDEX IF NOT EXISTS "person_name" ON "Person" ("name")"#]
        );
        assert_eq!(
            sql(
                "CREATE INDEX IF NOT EXISTS FOR (p:Person) ON (p.name, p.age)",
                &m
            ),
            [r#"CREATE INDEX IF NOT EXISTS "humemdb_Person_name_age" ON "Person" ("name", "age")"#]
        );
        assert_eq!(
            sql(
                "CREATE INDEX k IF NOT EXISTS FOR ()-[k:KNOWS]-() ON (k.since)",
                &m
            ),
            [r#"CREATE INDEX IF NOT EXISTS "k" ON "KNOWS" ("since")"#]
        );
    }

    #[test]
    fn a_constraint_is_a_unique_index_on_one_table() {
        let m = sample();
        assert_eq!(
            sql(
                "CREATE CONSTRAINT person_id IF NOT EXISTS FOR (p:Person) REQUIRE p.id IS UNIQUE",
                &m
            ),
            [r#"CREATE UNIQUE INDEX IF NOT EXISTS "person_id" ON "Person" ("id")"#]
        );
        assert_eq!(
            sql(
                "CREATE CONSTRAINT IF NOT EXISTS FOR (p:Person) REQUIRE p.name IS UNIQUE",
                &m
            ),
            [
                r#"CREATE UNIQUE INDEX IF NOT EXISTS "humemdb_Person_name_unique" ON "Person" ("name")"#
            ]
        );
    }

    #[test]
    fn a_label_over_several_tables_gets_one_index_per_table_and_no_constraint() {
        let mut m = sample();
        let mut other = m.nodes.iter().find(|n| n.table == "City").cloned().unwrap();
        other.labels.push("Place".into());
        m.nodes.retain(|n| n.table != "City");
        m.nodes.push(other);
        m.nodes.push(NodeSource {
            labels: vec!["Place".into()],
            table: "Region".into(),
            key: vec!["id".into()],
            properties: vec![Property {
                name: "name".into(),
                column: "title".into(),
                value_type: ValueType::String,
            }],
        });
        assert_eq!(
            sql(
                "CREATE INDEX place_name IF NOT EXISTS FOR (p:Place) ON (p.name)",
                &m
            ),
            [
                r#"CREATE INDEX IF NOT EXISTS "place_name_City" ON "City" ("name")"#,
                r#"CREATE INDEX IF NOT EXISTS "place_name_Region" ON "Region" ("title")"#
            ]
        );
        let (id, fix) = refused(
            "CREATE CONSTRAINT IF NOT EXISTS FOR (p:Place) REQUIRE p.name IS UNIQUE",
            &m,
        );
        assert_eq!(id, "schema.constraint.unique");
        assert!(fix.contains("several tables"), "{fix}");
    }

    #[test]
    fn what_the_mapping_lacks_is_refused_with_the_fix() {
        let m = sample();
        for (q, id, words) in [
            (
                "CREATE INDEX i IF NOT EXISTS FOR (n:Nobody) ON (n.x)",
                "schema.index.create",
                "map a table",
            ),
            (
                "CREATE INDEX i IF NOT EXISTS FOR (n:Person) ON (n.email)",
                "schema.index.create",
                "map its column",
            ),
            (
                "CREATE CONSTRAINT c IF NOT EXISTS FOR ()-[k:KNOWS]-() REQUIRE k.since IS UNIQUE",
                "schema.constraint.unique",
                "relationship",
            ),
        ] {
            let (f, fix) = refused(q, &m);
            assert_eq!(f, id, "{q}");
            assert!(fix.contains(words), "{q}: {fix}");
        }
    }
}
