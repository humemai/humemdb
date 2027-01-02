//! The mapping of a database, read from the database: its tables as a catalog, the mapping
//! that `humemdb-cypher` infers from them (or the one declared at open), and the record of what
//! HumemDB's schema commands created (#112).

use std::collections::{BTreeMap, BTreeSet};

use humemdb_cypher::element;
use humemdb_cypher::graph_schema::{self, Declared};
use humemdb_cypher::mapping::{
    Catalog, Column, FACTS_READ, FactRow, ForeignKey, Mapping, RECORD_READ, RECORD_TABLE, Recorded,
    RelationshipOrigin, SchemaFacts, Table,
};
use humemdb_cypher::traversal::{self, IndexInfo};
use humemdb_cypher::vector_index_name;
use rusqlite::Connection;

use crate::Result;

/// The user's tables, in the order they were created: no internal, virtual, or shadow table.
pub(crate) fn read_catalog(db: &Connection) -> Result<Catalog> {
    let mut names = Vec::new();
    {
        let mut st = db.prepare(
            "SELECT s.name FROM sqlite_schema s \
             JOIN temp.pragma_table_list t ON t.schema = 'main' AND t.name = s.name \
             WHERE s.type = 'table' AND t.type = 'table' \
             AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY s.rowid",
        )?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            names.push(r.get::<_, String>(0)?);
        }
    }
    let enforced: bool = db.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
    let mut tables = Vec::with_capacity(names.len());
    for name in names {
        let mut table = Table {
            name: name.clone(),
            ..Table::default()
        };
        let mut pk: Vec<(i64, String)> = Vec::new();
        let mut st = db.prepare(
            "SELECT name, type, pk, \"notnull\" FROM temp.pragma_table_info(?1, 'main') ORDER BY cid",
        )?;
        let mut rows = st.query([&name])?;
        while let Some(r) = rows.next()? {
            let column: String = r.get(0)?;
            let position: i64 = r.get(2)?;
            if position > 0 {
                pk.push((position, column.clone()));
            }
            if r.get(3)? {
                table.not_null.push(column.clone());
            }
            table.columns.push(Column {
                name: column,
                declared_type: r.get(1)?,
            });
        }
        pk.sort();
        table.primary_key = pk.into_iter().map(|(_, c)| c).collect();
        table.indexed_primary_key = db.query_row(
            "SELECT count(*) FROM temp.pragma_index_list(?1, 'main') WHERE origin = 'pk'",
            [&name],
            |r| r.get(0),
        )?;
        let indexes: Vec<String> = db
            .prepare(
                "SELECT name FROM temp.pragma_index_list(?1, 'main') WHERE \"unique\" = 1 AND origin = 'u' \
                 ORDER BY seq DESC",
            )?
            .query_map([&name], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for index in indexes {
            let columns: Vec<String> = db
                .prepare("SELECT name FROM temp.pragma_index_info(?1, 'main') ORDER BY seqno")?
                .query_map([&index], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            table.unique.push(columns);
        }
        let indexes: Vec<String> = db
            .prepare(
                "SELECT name FROM temp.pragma_index_list(?1, 'main') WHERE \"unique\" = 1 AND origin = 'c' \
                 AND partial = 0 ORDER BY seq DESC",
            )?
            .query_map([&name], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for index in indexes {
            // an expression has no column name: such an index is not one of columns
            let columns: Vec<Option<String>> = db
                .prepare("SELECT name FROM temp.pragma_index_info(?1, 'main') ORDER BY seqno")?
                .query_map([&index], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            if let Some(columns) = columns.into_iter().collect() {
                table.unique_indexes.push(columns);
            }
        }
        let mut st = db.prepare(
            "SELECT id, \"table\", \"from\", \"to\" FROM temp.pragma_foreign_key_list(?1, 'main') \
             ORDER BY id, seq",
        )?;
        let mut rows = st.query([&name])?;
        let mut last = None;
        while let Some(r) = rows.next()? {
            let id: i64 = r.get(0)?;
            if last != Some(id) {
                table.foreign_keys.push(ForeignKey {
                    table: r.get(1)?,
                    enforced,
                    ..ForeignKey::default()
                });
                last = Some(id);
            }
            let fk = table.foreign_keys.last_mut().expect("pushed above");
            fk.columns.push(r.get(2)?);
            // a reference without columns names the primary key of the table it references
            if let Some(to) = r.get::<_, Option<String>>(3)? {
                fk.referenced.push(to);
            }
        }
        tables.push(table);
    }
    // fill in the references to a primary key
    let keys: Vec<(String, Vec<String>)> = tables
        .iter()
        .map(|t| (t.name.clone(), t.primary_key.clone()))
        .collect();
    for t in &mut tables {
        for fk in &mut t.foreign_keys {
            if fk.referenced.is_empty()
                && let Some((_, key)) = keys.iter().find(|(n, _)| n.eq_ignore_ascii_case(&fk.table))
            {
                fk.referenced = key.clone();
            }
        }
    }
    Ok(Catalog { tables })
}

/// The record of #112, empty when no schema command has run yet.
pub(crate) fn read_record(db: &Connection) -> Result<Vec<Recorded>> {
    let mut rows = read_record_rows(db)?;
    rows.retain(|r| r.kind != graph_schema::KIND);
    for r in rows.iter_mut().filter(|r| r.kind == "VECTOR") {
        let index = vector_index_name(&r.name);
        r.vector_type = humemdb_vector::vector_type(db, &index)?;
        r.graph = Some(humemdb_vector::graph_settings(db, &index)?);
    }
    Ok(rows)
}

/// The tables and triggers of HumemDB's own names in the main schema, as `(type, name, tbl_name)`
/// with the name in lower case: what a search index of the record is checked against (#817).
fn read_search_objects(db: &Connection) -> Result<Vec<(String, String, String)>> {
    let mut st = db.prepare(
        "SELECT type, lower(name), tbl_name FROM main.sqlite_schema \
         WHERE type IN ('table', 'trigger') AND name LIKE 'humemdb\\_%' ESCAPE '\\'",
    )?;
    let rows = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// The names of the search indexes (full-text and vector) of the record that are on `table`
/// (#817), in the order they were made; none when the file has no record.
pub(crate) fn search_index_names(db: &Connection, table: &str) -> Result<Vec<String>> {
    let exists: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [RECORD_TABLE],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let mut st = db.prepare(
        "SELECT name FROM humemdb_objects WHERE kind IN ('FULLTEXT', 'VECTOR') \
         AND lower(tbl) = lower(?1) GROUP BY name ORDER BY min(rowid)",
    )?;
    let names = st
        .query_map([table], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(names)
}

/// The record of the search indexes, with those that do not fit their tables marked (#817): what a
/// rename of a table needs, without the rest of the mapping.
pub(crate) fn search_record(db: &Connection) -> Result<Mapping> {
    let mut mapping = Mapping::default();
    mapping.record(read_record(db)?);
    mapping.check_search(&read_search_objects(db)?);
    Ok(mapping)
}

fn read_record_rows(db: &Connection) -> Result<Vec<Recorded>> {
    let exists: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [RECORD_TABLE],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let mut st = db.prepare(RECORD_READ)?;
    let rows = st
        .query_map([], |r| {
            Ok(Recorded {
                name: r.get(0)?,
                kind: r.get(1)?,
                entity: r.get(2)?,
                table: r.get(3)?,
                columns: r.get(4)?,
                similarity: r.get(5)?,
                dimensions: r.get(6)?,
                tokenizer: r.get(7)?,
                object_type: r.get(8)?,
                object: r.get(9)?,
                sql: r.get(10)?,
                vector_type: Default::default(),
                graph: None,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// `None` when SQLite answers with its plain error (`SQLITE_ERROR`: no such column, a module that is not loaded), so
/// that the mapping says nothing about what was asked. Every other failure (an interrupt, a lock, I/O) is the caller's:
/// a mapping read in part would be kept as if it were whole.
fn if_there<T>(read: rusqlite::Result<T>) -> rusqlite::Result<Option<T>> {
    match read {
        Ok(v) => Ok(Some(v)),
        Err(rusqlite::Error::SqliteFailure(e, _)) if e.code == rusqlite::ErrorCode::Unknown => {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// The type a table declares a column with, for its affinity.
fn declared_type(db: &Connection, table: &str, column: &str) -> rusqlite::Result<Option<String>> {
    Ok(if_there(db.column_metadata(Some("main"), table, column))?
        .and_then(|(declared, ..)| declared.map(|c| c.to_string_lossy().into_owned())))
}

/// The collation a table declares a column with. SQLite gives none for a column of a view (nor
/// for a table or column that is not there, which the statement itself then reports).
pub(crate) fn collation(
    db: &Connection,
    table: &str,
    column: &str,
) -> rusqlite::Result<Option<String>> {
    Ok(if_there(db.column_metadata(Some("main"), table, column))?
        .and_then(|(_, collation, ..)| collation.map(|c| c.to_string_lossy().into_owned())))
}

/// Index names can be reused after a rename leaves stale statistics behind.
type LookupSizes = BTreeMap<String, BTreeMap<String, (i64, i64)>>;

/// Read the optional statistics once per mapping, never once per table or query.
/// The first two integers are index size and average rows per leading value.
fn lookup_sizes(db: &Connection) -> rusqlite::Result<LookupSizes> {
    let mut sizes = LookupSizes::new();
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='sqlite_stat1')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(sizes);
    }
    let mut st =
        db.prepare("SELECT tbl, idx, stat FROM main.sqlite_stat1 WHERE idx IS NOT NULL")?;
    let mut rows = st.query([])?;
    while let Some(row) = rows.next()? {
        let (Ok(table), Ok(index), Ok(stat)) = (
            row.get_ref(0)?.as_str(),
            row.get_ref(1)?.as_str(),
            row.get_ref(2)?.as_str(),
        ) else {
            continue;
        };
        let mut fields = stat.split_ascii_whitespace();
        if let (Some(n), Some(avg)) = (fields.next(), fields.next())
            && let (Ok(n), Ok(avg)) = (n.parse::<i64>(), avg.parse::<i64>())
            && avg > 0
            && avg <= n
        {
            sizes
                .entry(table.to_owned())
                .or_default()
                .insert(index.to_owned(), (n, avg));
        }
    }
    Ok(sizes)
}

/// What a write has to know of one table. A table that cannot be read (a view over a table
/// that is gone) is left undescribed, so a read goes on and a write to it is refused.
fn facts(db: &Connection, table: &str) -> rusqlite::Result<Vec<FactRow>> {
    db.prepare_cached(FACTS_READ)?
        .query_map([table], |r| {
            Ok(FactRow {
                what: r.get(0)?,
                name: r.get(1)?,
                first: r.get(2)?,
                second: r.get(3)?,
                third: r.get(4)?,
                text: r.get(5)?,
            })
        })?
        .collect()
}

/// Up to 0.11.0 a file could hold a graph that was stored in the record, under this kind, and
/// that the tables were read through. It is not read any more, and reading the tables without it
/// would give other labels and relationships, so such a file is not opened, and none of its
/// mappings is read (another process can add the record while the file is open).
pub(crate) fn refuse_stored_graph(db: &Connection) -> Result<()> {
    let stored = read_record_rows(db)?
        .into_iter()
        .find(|r| r.kind == "PROPERTY GRAPH");
    let Some(r) = stored else {
        return Ok(());
    };
    Err(crate::Error::Open(crate::Message::with_fix(
        format!(
            "the database file holds the stored graph {}, which HumemDB reads no longer: ",
            r.name
        ),
        format!(
            "open it with HumemDB 0.11.0 and run DROP PROPERTY GRAPH \"{}\", after which the tables \
             are read by their keys and declarations",
            r.name.replace('"', "\"\"")
        ),
    )))
}

/// The tables that `CREATE NODE TABLE`, `CREATE REL TABLE` and the constraints declared (#511),
/// nodes first, in the order they were made.
pub(crate) fn read_declared(db: &Connection) -> Result<Vec<Declared>> {
    let mut out: Vec<Declared> = read_record_rows(db)?
        .into_iter()
        .filter(|r| r.kind == graph_schema::KIND)
        .map(|r| Declared {
            node: r.entity.starts_with("NODE"),
            by_constraint: r.entity == "NODE BY CONSTRAINT",
            table: r.table,
            text: r.sql,
        })
        .collect();
    out.sort_by_key(|d| !d.node);
    Ok(out)
}

/// The mapping with the declared tables on top (#511), read from their elements.
fn with_declared(declared: &[Declared], catalog: &Catalog, mapping: Mapping) -> Result<Mapping> {
    if declared.is_empty() {
        return Ok(mapping);
    }
    let fit = |why: crate::Message| {
        crate::Error::Misuse(crate::Message::with_fix(
            format!(
                "the tables declared by CREATE NODE TABLE and CREATE REL TABLE no longer fit the \
             database ({why}): "
            ),
            "restore what they name, or DROP TABLE the table that is gone",
        ))
    };
    let elements = |node: bool| {
        declared
            .iter()
            .filter(|d| d.node == node)
            .map(|d| element::parse(&d.text).map_err(fit))
            .collect::<Result<Vec<_>>>()
    };
    element::resolve(&elements(true)?, &elements(false)?, catalog, &mapping).map_err(fit)
}

/// The mapping before the declared tables are applied: the one given at open, or the inferred
/// one.
pub(crate) fn base_mapping(catalog: &Catalog, declared: Option<&Mapping>) -> Result<Mapping> {
    Ok(match declared {
        Some(m) => m.clone(),
        None => Mapping::infer(catalog)?.mapping,
    })
}

/// What the main schema holds that the generated checks of a write would ask for on every call:
/// the columns that a foreign key references, the tables whose `ON DELETE` acts, and the tables
/// that have a trigger. Read with the mapping, once per schema version (#575, #577).
fn schema_facts(db: &Connection) -> Result<SchemaFacts> {
    let mut facts = SchemaFacts::default();
    let mut st = db.prepare(
        "SELECT DISTINCT f.\"table\", f.\"to\", f.on_delete FROM temp.pragma_table_list AS t, \
         temp.pragma_foreign_key_list(t.name, t.schema) AS f WHERE t.schema = 'main'",
    )?;
    let mut by_key: BTreeSet<String> = BTreeSet::new();
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (parent, to, on_delete): (String, Option<String>, String) =
            (r.get(0)?, r.get(1)?, r.get(2)?);
        let parent = parent.to_ascii_lowercase();
        if !matches!(on_delete.as_str(), "NO ACTION" | "RESTRICT") {
            facts.acting_parents.insert(parent.clone());
        }
        match to {
            Some(column) => {
                facts
                    .referenced
                    .insert((parent, column.to_ascii_lowercase()));
            }
            None => {
                by_key.insert(parent);
            }
        }
    }
    drop(rows);
    drop(st);
    // a reference without columns is to the primary key of the table it names
    let mut st = db.prepare(
        "SELECT lower(x.name) FROM temp.pragma_table_xinfo(?1, 'main') AS x WHERE x.pk > 0",
    )?;
    for parent in by_key {
        let columns = st
            .query_map([&parent], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        facts
            .referenced
            .extend(columns.into_iter().map(|c| (parent.clone(), c)));
    }
    drop(st);
    let mut st =
        db.prepare("SELECT lower(name) FROM main.sqlite_schema WHERE type <> 'trigger'")?;
    facts.names = st
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?;
    drop(st);
    let mut st = db.prepare(
        "SELECT DISTINCT lower(tbl_name) FROM main.sqlite_schema WHERE type = 'trigger' \
         AND name NOT LIKE 'humemdb\\_%' ESCAPE '\\'",
    )?;
    facts.triggered = st
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(facts)
}

/// The mapping to compile against: the one given at open, or the one inferred from the catalog,
/// with the declared tables on top, the record and the facts of its node tables added.
pub(crate) fn mapping(db: &Connection, declared: Option<&Mapping>) -> Result<Mapping> {
    refuse_stored_graph(db)?;
    let catalog = read_catalog(db)?;
    let mut mapping = base_mapping(&catalog, declared)?;
    let declared = read_declared(db)?;
    mapping = with_declared(&declared, &catalog, mapping)?;
    mapping.declared = declared.iter().map(|d| d.table.clone()).collect();
    mapping.record(read_record(db)?);
    // a search index whose objects do not fit its table is refused when used (#817)
    if !mapping.search.is_empty() {
        mapping.check_search(&read_search_objects(db)?);
    }
    // the facts that a write needs, of the tables of nodes and of relationships
    let tables: BTreeSet<String> = mapping
        .nodes
        .iter()
        .map(|n| n.table.clone())
        .chain(mapping.relationships.iter().map(|r| match &r.origin {
            RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
                table.clone()
            }
        }))
        .collect();
    mapping.know_schema(schema_facts(db)?);
    // Outside a transaction another handle can drop sqlite_stat1 between
    // the schema check and prepare. Keep interrupts, lock and I/O errors.
    let sizes = match if_there(lookup_sizes(db)) {
        Err(rusqlite::Error::SqlInputError { error, .. })
            if error.code == rusqlite::ErrorCode::Unknown =>
        {
            LookupSizes::new()
        }
        other => other?.unwrap_or_default(),
    };
    for table in tables {
        if let Some(mut rows) = if_there(facts(db, &table))? {
            if let Some(indexes) = sizes.get(&table) {
                for row in rows.iter_mut().filter(|row| row.what == "lookup") {
                    // WITHOUT ROWID stores primary key statistics under the table name.
                    let by_index = row.text.as_ref().and_then(|name| indexes.get(name));
                    if let Some(size) = by_index.or_else(|| {
                        if row.third != 0 {
                            indexes.get(&table)
                        } else {
                            None
                        }
                    }) {
                        (row.first, row.second) = *size;
                    }
                }
            }
            mapping.describe(&table, rows);
        }
    }
    for (table, column) in mapping.compared_columns() {
        let name = collation(db, &table, &column)?;
        mapping.collate(&table, &column, name.as_deref());
        if let Some(d) = declared_type(db, &table, &column)? {
            mapping.declare(&table, &column, Some(&d));
        }
    }
    Ok(mapping)
}

/// The indexes of the user's tables that can serve a lookup by their leading columns: every
/// complete index on columns only, and each primary key (a rowid alias has no index in SQLite).
pub(crate) fn read_indexes(db: &Connection, catalog: &Catalog) -> Result<Vec<IndexInfo>> {
    let mut out = Vec::new();
    for t in &catalog.tables {
        if !t.primary_key.is_empty() {
            out.push(IndexInfo {
                table: t.name.clone(),
                columns: t.primary_key.clone(),
                unique: true,
            });
        }
        let mut st = db.prepare(
            "SELECT il.name, il.\"unique\", ix.name, ix.coll FROM temp.pragma_index_list(?1, 'main') AS il, \
             temp.pragma_index_xinfo(il.name, 'main') AS ix WHERE il.partial = 0 AND ix.key \
             ORDER BY il.seq, ix.seqno",
        )?;
        let mut rows = st.query([&t.name])?;
        let mut last: Option<String> = None;
        let mut broken = false;
        while let Some(r) = rows.next()? {
            let (index, unique, column, coll): (String, bool, Option<String>, Option<String>) =
                (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            if last.as_deref() != Some(index.as_str()) {
                out.push(IndexInfo {
                    table: t.name.clone(),
                    columns: Vec::new(),
                    unique,
                });
                last = Some(index);
                broken = false;
            }
            // a lookup by the column compares it by the column's own collation: an index that
            // orders it by another serves no such lookup
            let compatible = match &column {
                Some(c) if !broken => {
                    let own = collation(db, &t.name, c)?.unwrap_or_else(|| "BINARY".to_owned());
                    coll.as_deref()
                        .unwrap_or("BINARY")
                        .eq_ignore_ascii_case(&own)
                }
                _ => false,
            };
            let last_index = out.last_mut().expect("pushed above");
            match column {
                Some(c) if compatible => last_index.columns.push(c),
                // an index on an expression or another collation serves no lookup by a column
                // that follows it, and the columns before it are no longer a unique key
                _ => {
                    broken = true;
                    last_index.unique = false;
                }
            }
        }
    }
    out.retain(|i| !i.columns.is_empty());
    Ok(out)
}

/// What the tables of the mapping lack for traversals (#510): the indexes of the columns that
/// join a node to a relationship, and the referenced keys that are not unique.
pub(crate) fn traversal_gap(
    db: &Connection,
    catalog: &Catalog,
    mapping: &Mapping,
) -> Result<traversal::Gap> {
    let tables: Vec<String> = catalog.tables.iter().map(|t| t.name.clone()).collect();
    Ok(traversal::gap(
        mapping,
        &tables,
        &read_indexes(db, catalog)?,
    ))
}

/// The notice of an inferred mapping (#510), or `None` when nothing is lacking. A mapping that the caller declared is not inferred.
pub(crate) fn traversal_notice(
    db: &Connection,
    mapping: &Mapping,
    declared: Option<&Mapping>,
) -> Result<Option<String>> {
    if declared.is_some() {
        return Ok(None);
    }
    let catalog = read_catalog(db)?;
    let gap = traversal_gap(db, &catalog, mapping)?;
    let mut taken = db
        .prepare("SELECT name FROM main.sqlite_schema")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    // search indexes are recorded only, and DROP INDEX finds them by name
    taken.extend(read_record_rows(db)?.into_iter().map(|r| r.name));
    Ok(traversal::notice(&gap, &taken, crate::sql_name))
}
