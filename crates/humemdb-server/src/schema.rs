//! `GET /v1/schema`: the tables, labels, relationship types, and indexes, all of one state.

use std::time::Duration;

use humemdb::{Database, Error, Rows, Transaction, Value};
use humemdb_cypher::graph_ddl::{self, Element, Statement};
use serde_json::{Value as Json, json};

use crate::{engine, values};

const TABLES: &str = "\
SELECT name, type FROM pragma_table_list WHERE schema = 'main' AND type <> 'shadow' \
AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND name NOT LIKE 'humemdb\\_%' ESCAPE '\\' ORDER BY name";

const COLUMNS: &str = "SELECT name, type FROM pragma_table_info(?) ORDER BY cid";

const INDEXES: &str = "\
SELECT name, tbl_name, sql FROM main.sqlite_schema WHERE type = 'index' AND sql IS NOT NULL \
AND tbl_name NOT LIKE 'humemdb\\_%' ESCAPE '\\' ORDER BY name";

/// The full-text and vector indexes, which a search names.
const SEARCH: &str = "\
SELECT DISTINCT name, kind, entity, columns FROM humemdb_objects \
WHERE kind IN ('FULLTEXT', 'VECTOR') ORDER BY name";

pub fn read(db: &Database, time: Duration) -> Result<Json, Error> {
    engine::snapshot(db, time, |tx| {
        let mut tables: Vec<Json> = Vec::new();
        for row in rows(tx, TABLES)? {
            let name = text(&row[0]);
            // one table at a time: a view whose table was dropped has no columns to tell
            let columns = match tx.query(COLUMNS, &[Value::Text(name.clone())]) {
                Ok(columns) => columns,
                Err(e) => {
                    tables.push(json!({"name": name, "type": row[1], "error": e.to_string()}));
                    continue;
                }
            };
            let columns: Vec<Json> = columns
                .iter()
                .map(|c| {
                    json!({"name": values::encode(c.get(0), None), "type": values::encode(c.get(1), None)})
                })
                .collect();
            tables.push(json!({"name": name, "type": row[1], "columns": columns}));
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
            "tables": tables,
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
