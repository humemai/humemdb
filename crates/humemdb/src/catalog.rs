//! The mapping of a database, read from the database: its tables as a catalog, the mapping
//! that `humemdb-cypher` infers from them (or the one declared at open), and the record of what
//! HumemDB's schema commands created (#112).

use std::collections::BTreeSet;

use humemdb_cypher::graph_ddl;
use humemdb_cypher::graph_schema::{self, Declared};
use humemdb_cypher::mapping::{
    Catalog, Column, FACTS_READ, FactRow, ForeignKey, Mapping, RECORD_READ, RECORD_TABLE, Recorded,
    RelationshipOrigin, SchemaFacts, Table,
};
use humemdb_cypher::traversal::{self, IndexInfo};
use rusqlite::Connection;

use crate::Result;

/// The shadow tables that `vec1` creates beside each of its virtual tables. `vec1` does not
/// name them to SQLite (no `xShadowName`), so `pragma_table_list` lists them as tables.
pub(crate) const VEC1_SHADOW: [&str; 5] = ["config", "base", "idx", "model", "meta"];

/// The user's tables, in the order they were created: no internal, virtual, or shadow table.
pub(crate) fn read_catalog(db: &Connection) -> Result<Catalog> {
    let mut names = Vec::new();
    let mut vec1_tables = Vec::new();
    {
        let mut st = db.prepare(
            "SELECT s.name, t.type, coalesce(s.sql, '') FROM sqlite_schema s \
             JOIN pragma_table_list t ON t.schema = 'main' AND t.name = s.name \
             WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
             ORDER BY s.rowid",
        )?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let (name, kind, sql): (String, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
            match kind.as_str() {
                "table" => names.push(name),
                "virtual" if is_vec1(&sql) => vec1_tables.push(name),
                _ => {}
            }
        }
    }
    names.retain(|n| {
        !vec1_tables.iter().any(|v| {
            n.strip_prefix(v.as_str())
                .and_then(|rest| rest.strip_prefix('_'))
                .is_some_and(|suffix| VEC1_SHADOW.contains(&suffix))
        })
    });
    let enforced: bool = db.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
    let mut tables = Vec::with_capacity(names.len());
    for name in names {
        let mut table = Table {
            name: name.clone(),
            ..Table::default()
        };
        let mut pk: Vec<(i64, String)> = Vec::new();
        let mut st =
            db.prepare("SELECT name, type, pk FROM pragma_table_info(?1, 'main') ORDER BY cid")?;
        let mut rows = st.query([&name])?;
        while let Some(r) = rows.next()? {
            let column: String = r.get(0)?;
            let position: i64 = r.get(2)?;
            if position > 0 {
                pk.push((position, column.clone()));
            }
            table.columns.push(Column {
                name: column,
                declared_type: r.get(1)?,
            });
        }
        pk.sort();
        table.primary_key = pk.into_iter().map(|(_, c)| c).collect();
        let indexes: Vec<String> = db
            .prepare(
                "SELECT name FROM pragma_index_list(?1, 'main') WHERE \"unique\" = 1 AND origin = 'u' \
                 ORDER BY seq DESC",
            )?
            .query_map([&name], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for index in indexes {
            let columns: Vec<String> = db
                .prepare("SELECT name FROM pragma_index_info(?1, 'main') ORDER BY seqno")?
                .query_map([&index], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            table.unique.push(columns);
        }
        let mut st = db.prepare(
            "SELECT id, \"table\", \"from\", \"to\" FROM pragma_foreign_key_list(?1, 'main') \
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

/// Whether a virtual table was declared `USING vec1`: the module is the token after the `USING`
/// that follows the table's name, so a quoted name that contains the word does not count.
pub(crate) fn is_vec1(sql: &str) -> bool {
    let mut tokens = Tokens(sql);
    let mut next = || tokens.next();
    // CREATE VIRTUAL TABLE [IF NOT EXISTS] [schema.]name USING module
    let word =
        |t: Option<Token>, w: &str| matches!(t, Some(Token::Word(x)) if x.eq_ignore_ascii_case(w));
    if !(word(next(), "create") && word(next(), "virtual") && word(next(), "table")) {
        return false;
    }
    let mut t = next();
    if word(t.clone(), "if") {
        if !(word(next(), "not") && word(next(), "exists")) {
            return false;
        }
        t = next();
    }
    // the name, with a schema before it
    if !matches!(t, Some(Token::Word(_) | Token::Quoted(_))) {
        return false;
    }
    t = next();
    if matches!(t, Some(Token::Punct('.'))) {
        next();
        t = next();
    }
    if !word(t, "using") {
        return false;
    }
    matches!(next(), Some(Token::Word(m) | Token::Quoted(m)) if m.eq_ignore_ascii_case("vec1"))
}

#[derive(Clone)]
enum Token {
    Word(String),
    Quoted(String),
    Punct(char),
}

/// SQLite's tokens, as far as a `CREATE VIRTUAL TABLE` head needs: blanks and comments skipped,
/// quoted names (`"x"`, `'x'`, `` `x` ``, `[x]`) one token each.
struct Tokens<'a>(&'a str);

impl Iterator for Tokens<'_> {
    type Item = Token;

    fn next(&mut self) -> Option<Token> {
        loop {
            // SQLite's tokenizer skips space, \t, \n, \f and \r only (not \v, not U+00A0)
            let s = self.0.trim_start_matches([' ', '\t', '\n', '\x0c', '\r']);
            if let Some(r) = s.strip_prefix("--") {
                self.0 = r.split_once('\n').map_or("", |(_, tail)| tail);
            } else if let Some(r) = s.strip_prefix("/*") {
                self.0 = r.split_once("*/").map_or("", |(_, tail)| tail);
            } else {
                self.0 = s;
                break;
            }
        }
        let first = self.0.chars().next()?;
        if let Some(close) = match first {
            '"' | '\'' | '`' => Some(first),
            '[' => Some(']'),
            _ => None,
        } {
            let mut text = String::new();
            let mut rest = &self.0[1..];
            loop {
                match rest.find(close) {
                    None => {
                        self.0 = "";
                        return Some(Token::Quoted(text + rest));
                    }
                    Some(i) => {
                        text.push_str(&rest[..i]);
                        rest = &rest[i + close.len_utf8()..];
                        // a doubled quote is one quote inside the name
                        if close != ']' && rest.starts_with(close) {
                            text.push(close);
                            rest = &rest[close.len_utf8()..];
                        } else {
                            break;
                        }
                    }
                }
            }
            self.0 = rest;
            return Some(Token::Quoted(text));
        }
        // SQLite's identifier characters: ASCII letters, digits, `_`, `$`, and every character
        // outside ASCII (`v🚀` is one name)
        let id_char = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii();
        if id_char(first) && first != '$' {
            let end = self.0.find(|c: char| !id_char(c)).unwrap_or(self.0.len());
            let (w, rest) = self.0.split_at(end);
            self.0 = rest;
            return Some(Token::Word(w.to_owned()));
        }
        self.0 = &self.0[first.len_utf8()..];
        Some(Token::Punct(first))
    }
}

/// The record of #112, empty when no schema command has run yet; the property graph rows are
/// not part of it.
pub(crate) fn read_record(db: &Connection) -> Result<Vec<Recorded>> {
    let mut rows = read_record_rows(db)?;
    rows.retain(|r| r.kind != "PROPERTY GRAPH" && r.kind != graph_schema::KIND);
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

/// What the record holds for a property graph (#444): one row, the statement as the caller wrote
/// it, which [`mapping`] applies on top of the inferred mapping. The row is `kind` `GRAPH_KIND`,
/// so that the record of the schema commands skips it.
pub(crate) const GRAPH_DELETE: &str = "DELETE FROM humemdb_objects WHERE kind = 'PROPERTY GRAPH'";
pub(crate) const GRAPH_INSERT: &str = "INSERT INTO humemdb_objects (name, kind, entity, tbl, columns, \
     similarity, dimensions, tokenizer, type, object, sql) \
     VALUES (?1, 'PROPERTY GRAPH', '', '', '[]', NULL, NULL, NULL, 'graph', ?1, ?2)";

/// The stored property graphs: name and statement.
pub(crate) fn read_graphs(db: &Connection) -> Result<Vec<(String, String)>> {
    Ok(read_record_rows(db)?
        .into_iter()
        .filter(|r| r.kind == "PROPERTY GRAPH")
        .map(|r| (r.name, r.sql))
        .collect())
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

/// The mapping with the declared tables on top (#511): their elements, read as `CREATE PROPERTY
/// GRAPH` reads them. A graph that the user stored goes on top of these.
pub(crate) fn with_declared(
    declared: &[Declared],
    catalog: &Catalog,
    mapping: Mapping,
) -> Result<Mapping> {
    if declared.is_empty() {
        return Ok(mapping);
    }
    let list = |node: bool| {
        declared
            .iter()
            .filter(|d| d.node == node)
            .map(|d| d.text.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut text = String::new();
    if declared.iter().any(|d| d.node) {
        text.push_str(&format!("VERTEX TABLES ({}) ", list(true)));
    }
    if declared.iter().any(|d| !d.node) {
        text.push_str(&format!("EDGE TABLES ({})", list(false)));
    }
    let fit = |why: String| {
        crate::Error::Misuse(crate::Message::fix_from(
            format!(
                "the tables declared by CREATE NODE TABLE and CREATE REL TABLE no longer fit the \
             database ({why}): restore what they name, or DROP TABLE the table that is gone"
            ),
            "restore what",
        ))
    };
    let def = graph_ddl::parse_declared(&text).map_err(fit)?;
    graph_ddl::resolve(&def, catalog, &mapping).map_err(fit)
}

/// The mapping before a stored graph is applied: the declared one, or the inferred one.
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
        "SELECT DISTINCT f.\"table\", f.\"to\", f.on_delete FROM pragma_table_list AS t, \
         pragma_foreign_key_list(t.name, t.schema) AS f WHERE t.schema = 'main'",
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
    let mut st =
        db.prepare("SELECT lower(x.name) FROM pragma_table_xinfo(?1, 'main') AS x WHERE x.pk > 0")?;
    for parent in by_key {
        let columns = st
            .query_map([&parent], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        facts
            .referenced
            .extend(columns.into_iter().map(|c| (parent.clone(), c)));
    }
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

/// The labels (nodes) and types (relationships) that a table of the user's carries and that the
/// open graph could hold rows of too, if the table was declared after them (#752): what
/// [`held_of`] looks up. Empty when the open graph is not there.
pub(crate) fn watched(mapping: &Mapping) -> Vec<(bool, String)> {
    let Some(open) = &mapping.open else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for n in mapping
        .nodes
        .iter()
        .filter(|n| !n.table.starts_with(humemdb_cypher::open_graph::PREFIX))
    {
        out.extend(n.labels.iter().map(|l| (false, l.clone())));
    }
    if open.edge.is_some() {
        out.extend(
            mapping
                .relationships
                .iter()
                .map(|r| (true, r.rel_type.clone())),
        );
    }
    out
}

/// Of the `watched` names, those that the open graph holds a row of (one lookup of the index on
/// `kind` for each).
pub(crate) fn held_of(
    db: &Connection,
    watched: &[(bool, String)],
) -> Result<std::collections::BTreeSet<String>> {
    use humemdb_cypher::open_graph::{EDGE_TABLE, KIND, NODE_TABLE};
    let mut held = std::collections::BTreeSet::new();
    for (edge, name) in watched {
        let table = if *edge { EDGE_TABLE } else { NODE_TABLE };
        if db
            .prepare_cached(&format!(
                "SELECT 1 FROM main.{table} WHERE {KIND} = ?1 LIMIT 1"
            ))?
            .exists([name])?
        {
            held.insert(name.clone());
        }
    }
    Ok(held)
}

/// The mapping to compile against: the declared one, or the one inferred from the catalog, with
/// the stored property graph on top, the record and the facts of its node tables added.
pub(crate) fn mapping(
    db: &Connection,
    declared: Option<&Mapping>,
    open_graph: bool,
) -> Result<Mapping> {
    let catalog = read_catalog(db)?;
    let mut mapping = base_mapping(&catalog, declared)?;
    mapping = with_declared(&read_declared(db)?, &catalog, mapping)?;
    for (name, sql) in read_graphs(db)? {
        let fit = |why: String| {
            crate::Error::Misuse(crate::Message::fix_from(
                format!(
                    "the property graph {name} no longer fits the tables ({why}): run DROP PROPERTY \
                 GRAPH {name}, or restore what it names"
                ),
                "run DROP",
            ))
        };
        match graph_ddl::parse(&sql).map_err(fit)? {
            graph_ddl::Statement::Create { graph, .. } => {
                mapping = graph_ddl::resolve(&graph, &catalog, &mapping).map_err(fit)?;
            }
            graph_ddl::Statement::Drop { .. } => {}
        }
    }
    // after the declared tables and graphs, which are checked without it
    mapping.add_open_graph(&catalog, open_graph);
    let held = held_of(db, &watched(&mapping))?;
    if let Some(open) = &mut mapping.open {
        let mut st = db.prepare(&format!(
            "SELECT name FROM pragma_index_list('{}', 'main')",
            humemdb_cypher::open_graph::NODE_TABLE
        ))?;
        open.indexed = st
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<_>>()?;
        // the tables that an open relationship joins have a trigger of the registry
        let proxied: std::collections::BTreeSet<String> = db
            .prepare(
                "SELECT substr(name, 18) FROM main.sqlite_schema \
                 WHERE type = 'trigger' AND name LIKE 'humemdb\\_open\\_del\\_%' ESCAPE '\\'",
            )?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<_>>()?;
        if let Some(open) = &mut mapping.open {
            open.held = held;
            open.proxied = proxied;
        }
    }
    mapping.record(read_record(db)?);
    // a search index whose objects do not fit its table is refused when used (#817)
    if !mapping.search.is_empty() {
        mapping.check_search(&read_search_objects(db)?);
    }
    // the facts that a write needs, of the tables of nodes and of relationships
    let open_edge = mapping
        .open
        .as_ref()
        .and_then(|o| o.edge.as_ref())
        .map(|_| humemdb_cypher::open_graph::EDGE_TABLE.to_owned());
    let tables: BTreeSet<String> = mapping
        .nodes
        .iter()
        .map(|n| n.table.clone())
        .chain(open_edge)
        .chain(mapping.relationships.iter().map(|r| match &r.origin {
            RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
                table.clone()
            }
        }))
        .collect();
    mapping.know_schema(schema_facts(db)?);
    for table in tables {
        if let Some(rows) = if_there(facts(db, &table))? {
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
            "SELECT il.name, il.\"unique\", ix.name, ix.coll FROM pragma_index_list(?1, 'main') AS il, \
             pragma_index_xinfo(il.name, 'main') AS ix WHERE il.partial = 0 AND ix.key \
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

/// The notice of an inferred mapping (#510), or `None` when a graph is stored (it made the
/// indexes) or nothing is lacking. A mapping that the caller declared is not inferred.
pub(crate) fn traversal_notice(
    db: &Connection,
    mapping: &Mapping,
    declared: Option<&Mapping>,
) -> Result<Option<String>> {
    if declared.is_some() || !read_graphs(db)?.is_empty() {
        return Ok(None);
    }
    let catalog = read_catalog(db)?;
    Ok(traversal::notice(&traversal_gap(db, &catalog, mapping)?))
}

/// What dropping a graph removes (#510): the traversal indexes it made, then their rows.
pub(crate) fn traversal_drop(db: &Connection) -> Result<()> {
    let made: Vec<String> = read_record_rows(db)?
        .into_iter()
        .filter(|r| r.kind == traversal::RECORD_KIND)
        .map(|r| r.object)
        .collect();
    for index in made {
        db.execute_batch(&format!(
            "DROP INDEX IF EXISTS main.\"{}\"",
            index.replace('"', "\"\"")
        ))?;
    }
    db.execute(
        "DELETE FROM humemdb_objects WHERE kind = ?1",
        [traversal::RECORD_KIND],
    )?;
    Ok(())
}

#[cfg(test)]
mod vec1_tests {
    use super::is_vec1;

    #[test]
    fn using_may_follow_any_white_space() {
        assert!(is_vec1("CREATE VIRTUAL TABLE v USING vec1(a)"));
        assert!(is_vec1("CREATE VIRTUAL TABLE v\nUSING vec1(a)"));
        assert!(is_vec1("CREATE VIRTUAL TABLE v\tUSING\r\n  vec1 (a)"));
        assert!(!is_vec1("CREATE VIRTUAL TABLE v USING fts5(a)"));
        assert!(!is_vec1("CREATE TABLE reusing_vec1(a)"));
        assert!(!is_vec1("CREATE VIRTUAL TABLE v USING vec10(a)"));
        // the module is read from the declaration, not from inside a quoted name
        assert!(!is_vec1(
            "CREATE VIRTUAL TABLE \"notes\tusing vec1\" USING fts5(a)"
        ));
        assert!(!is_vec1("CREATE TABLE \"notes\tusing vec1_model\" (a)"));
        assert!(is_vec1("CREATE VIRTUAL TABLE \"a using b\" USING vec1(a)"));
        assert!(is_vec1(
            "CREATE VIRTUAL TABLE IF NOT EXISTS main.[v] /* using x */ USING -- c\n vec1(a)"
        ));
        // a name with characters outside ASCII is one name, as SQLite reads it
        assert!(is_vec1("CREATE VIRTUAL TABLE v🚀 USING vec1(vector)"));
        assert!(is_vec1(
            "CREATE VIRTUAL TABLE notizen_für_später USING vec1(a)"
        ));
        // U+00A0 is not white space to SQLite: a table named by one non-breaking space
        assert!(is_vec1("CREATE VIRTUAL TABLE \u{a0} USING vec1(a)"));
        assert!(is_vec1("CREATE VIRTUAL TABLE \u{a0}\u{a0}x USING vec1(a)"));
        assert!(!is_vec1("CREATE VIRTUAL TABLE \u{a0} USING fts5(a)"));
        assert!(!is_vec1("CREATE VIRTUAL TABLE v🚀 USING fts5(a)"));
    }
}
