//! `GET /v1/schema`: the tables, labels, relationship types, and indexes, all of one state.

use humemdb::{Database, Error, Rows, Transaction};
use humemdb_cypher::graph_ddl::{self, Element, Statement};
use serde_json::{Value as Json, json};

use crate::{engine, values};

const TABLES: &str = "\
SELECT m.name, m.type, p.name, p.type FROM pragma_table_list AS m, pragma_table_info(m.name) AS p \
WHERE m.schema = 'main' AND m.type <> 'shadow' AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
AND m.name NOT LIKE 'humemdb\\_%' ESCAPE '\\' ORDER BY m.name, p.cid";

const INDEXES: &str = "\
SELECT name, tbl_name, sql FROM main.sqlite_schema WHERE type = 'index' AND sql IS NOT NULL \
AND tbl_name NOT LIKE 'humemdb\\_%' ESCAPE '\\' ORDER BY name";

/// The full-text and vector indexes, which a search names.
const SEARCH: &str = "\
SELECT DISTINCT name, kind, entity, columns FROM humemdb_objects \
WHERE kind IN ('FULLTEXT', 'VECTOR') ORDER BY name";

pub fn read(db: &Database) -> Result<Json, Error> {
    engine::read(db, |tx| {
        let mut tables: Vec<(String, String, Vec<Json>)> = Vec::new();
        for row in rows(tx, TABLES)? {
            let [name, kind, column, declared] = &row[..] else {
                continue;
            };
            let name = text(name);
            if tables.last().is_none_or(|t| t.0 != name) {
                tables.push((name, text(kind), Vec::new()));
            }
            if let Some(table) = tables.last_mut() {
                table.2.push(json!({"name": column, "type": declared}));
            }
        }
        let mut indexes: Vec<Json> = rows(tx, INDEXES)?
            .into_iter()
            .map(|r| json!({"name": r[0], "table": r[1], "sql": r[2]}))
            .collect();
        let record = rows(
            tx,
            "SELECT 1 FROM sqlite_schema WHERE name = 'humemdb_objects'",
        )?;
        if !record.is_empty() {
            indexes.extend(
                rows(tx, SEARCH)?
                    .into_iter()
                    .map(|r| json!({"name": r[0], "kind": r[1], "on": r[2], "columns": r[3]})),
            );
        }
        let graph = tx.property_graph()?;
        let (mut labels, mut types) = (Vec::new(), Vec::new());
        if let Ok(Statement::Create { graph, .. }) = graph_ddl::parse(&graph) {
            labels = names(&graph.vertex_tables);
            types = names(&graph.edge_tables);
        }
        Ok(json!({
            "tables": tables
                .into_iter()
                .map(|(name, kind, columns)| json!({"name": name, "type": kind, "columns": columns}))
                .collect::<Vec<_>>(),
            "labels": labels,
            "relationship_types": types,
            "indexes": indexes,
            "graph": graph,
        }))
    })
}

fn names(elements: &[Element]) -> Vec<String> {
    let mut names: Vec<String> = elements
        .iter()
        .flat_map(|e| e.labels.iter().filter_map(|l| l.name.clone()))
        .collect();
    names.sort();
    names.dedup();
    names
}

fn rows(tx: &Transaction<'_>, sql: &str) -> Result<Vec<Vec<Json>>, Error> {
    let rows: Rows = tx.query(sql, &[])?;
    Ok(rows
        .iter()
        .map(|row| row.iter().map(|v| values::encode(v, None)).collect())
        .collect())
}

fn text(v: &Json) -> String {
    v.as_str().unwrap_or_default().to_owned()
}
