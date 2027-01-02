//! The graph schema in graph terms (#511): `CREATE NODE TABLE`, `CREATE REL TABLE`, `ALTER TABLE
//! ... ADD | DROP | RENAME`, `DROP TABLE`, and the Neo4j constraints (`IS NODE KEY`, `IS UNIQUE`,
//! `IS NOT NULL`, `IS :: TYPE`) on a node label, so that a graph user never writes SQL.
//!
//! Each statement compiles to one [`Program`] of `Execute` and `Check` steps, which the runner
//! runs in the transaction of the caller (its own, in autocommit): the SQLite table, its foreign
//! keys, the traversal indexes of #510, and a row of `humemdb_objects` of the kind [`KIND`] that
//! holds the element of the table ([`crate::element`]), so that the mapping includes the label
//! or the type. The crate does no I/O: the runner passes what it read.
//!
//! The type names are LadybugDB's. The SQL types follow SQLite's affinity, and the dates and
//! datetimes are text that the element casts (`docs/dates.md`):
//!
//! | declared | SQLite column | property |
//! |---|---|---|
//! | `INT64`, `INT32`, `INT16`, `INT8`, `INT`, `INTEGER`, `SERIAL` | `INTEGER` | integer |
//! | `DOUBLE`, `FLOAT`, `REAL` | `REAL` | float |
//! | `STRING`, `TEXT`, `VARCHAR` | `TEXT` | string |
//! | `BOOL`, `BOOLEAN` | `BOOLEAN` | boolean |
//! | `BLOB` | `BLOB` | bytes |
//! | `DATE` | `TEXT` | date |
//! | `TIMESTAMP` | `TEXT` | local datetime |
//! | `TIMESTAMPTZ` | `TEXT` | datetime |

use crate::element::{self, Element, EndRef, PropertyDef};
use crate::mapping::{
    Catalog, Collation, ListItem, Mapping, Recorded, RelationshipOrigin, Table, ValueType,
    parse_json_strings,
};
use crate::render::quote;
use crate::schema;
use crate::syntax::ast::{Schema, SchemaKind, SchemaTarget};
use crate::syntax::{self, Span};
use crate::temporal;
use crate::traversal::{Traversal, both_ends, ident};
use crate::{Access, Error, Program, Step};

/// The kind of the rows of `humemdb_objects` that hold a declared table.
pub const KIND: &str = "GRAPH TABLE";
/// The column of a node table that a key HumemDB makes, and of every relationship table (the
/// identity of an edge). Names that start with `humemdb_` are HumemDB's.
pub const MADE_KEY: &str = "humemdb_id";
const FEATURE: &str = "schema.graph.table";
/// The kind of the record of a unique index that enforces a multiplicity (#1365).
const RULE_KIND: &str = "MULTIPLICITY";

/// A table that a graph schema statement declared, as the runner reads it from the record.
#[derive(Debug, Clone, PartialEq)]
pub struct Declared {
    pub table: String,
    pub node: bool,
    /// Made by a constraint: the table is open, so a later constraint may add a column to it.
    pub by_constraint: bool,
    /// The element, as [`Element::text`] writes it.
    pub text: String,
}

/// What a statement is compiled against.
pub struct World<'a> {
    pub mapping: &'a Mapping,
    pub catalog: &'a Catalog,
    pub declared: &'a [Declared],
    /// The mapping given when the database was opened, whose table names no statement changes.
    pub given: Option<&'a Mapping>,
}

// ---- tokens ----------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum T {
    Word(String),
    Quoted(String),
    Text(String),
    Num(String),
    Sym(char),
}

fn lex(sql: &str) -> Result<Vec<T>, String> {
    let c: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        if ch.is_whitespace() {
            i += 1;
        } else if ch == '-' && c.get(i + 1) == Some(&'-') {
            while i < c.len() && c[i] != '\n' {
                i += 1;
            }
        } else if ch == '/' && c.get(i + 1) == Some(&'*') {
            i += 2;
            while i < c.len() && !(c[i] == '*' && c.get(i + 1) == Some(&'/')) {
                i += 1;
            }
            i += 2;
        } else if ch == '"' || ch == '`' || ch == '\'' {
            let mut text = String::new();
            i += 1;
            loop {
                match c.get(i) {
                    None => return Err("a quoted name or text is not closed".into()),
                    Some(q) if *q == ch && c.get(i + 1) == Some(&ch) => {
                        text.push(ch);
                        i += 2;
                    }
                    Some(q) if *q == ch => {
                        i += 1;
                        break;
                    }
                    Some(x) => {
                        text.push(*x);
                        i += 1;
                    }
                }
            }
            out.push(if ch == '\'' {
                T::Text(text)
            } else {
                T::Quoted(text)
            });
        } else if ch.is_ascii_digit()
            || (ch == '-' && c.get(i + 1).is_some_and(|d| d.is_ascii_digit()))
        {
            let start = i;
            i += 1;
            while i < c.len() && (c[i].is_ascii_alphanumeric() || c[i] == '.') {
                i += 1;
            }
            out.push(T::Num(c[start..i].iter().collect()));
        } else if ch.is_alphanumeric() || ch == '_' {
            let start = i;
            while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_') {
                i += 1;
            }
            out.push(T::Word(c[start..i].iter().collect()));
        } else {
            out.push(T::Sym(ch));
            i += 1;
        }
    }
    Ok(out)
}

// ---- types -----------------------------------------------------------------------------------

/// A property type of the declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ty {
    Int,
    Serial,
    Double,
    Text,
    Bool,
    Blob,
    Date,
    Timestamp,
    TimestampTz,
    /// `STRING[]`: a column declared `JSON`, and a property of one type of item.
    List(ListItem),
}

impl Ty {
    const LIST: &'static str = "INT64, INT32, INT16, INT8, DOUBLE, FLOAT, STRING, BOOL, DATE, \
        TIMESTAMP, TIMESTAMPTZ, BLOB, SERIAL, and the lists STRING[], INT64[], DOUBLE[], BOOL[]";

    fn from_ddl(word: &str) -> Option<Ty> {
        Some(match word.to_ascii_uppercase().as_str() {
            "INT64" | "INT32" | "INT16" | "INT8" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" => {
                Ty::Int
            }
            "SERIAL" => Ty::Serial,
            "DOUBLE" | "FLOAT" | "REAL" => Ty::Double,
            "STRING" | "TEXT" | "VARCHAR" => Ty::Text,
            "BOOL" | "BOOLEAN" => Ty::Bool,
            "BLOB" => Ty::Blob,
            "DATE" => Ty::Date,
            "TIMESTAMP" => Ty::Timestamp,
            "TIMESTAMPTZ" => Ty::TimestampTz,
            _ => return None,
        })
    }

    /// A type of `IS :: TYPE`, as the parser normalises it.
    fn from_cypher(name: &str) -> Option<Ty> {
        Some(match name.trim().to_ascii_uppercase().as_str() {
            "INTEGER" | "INT" => Ty::Int,
            "FLOAT" => Ty::Double,
            "STRING" => Ty::Text,
            "BOOLEAN" => Ty::Bool,
            "DATE" => Ty::Date,
            "LOCAL DATETIME" | "TIMESTAMP WITHOUT TIME ZONE" => Ty::Timestamp,
            "ZONED DATETIME" | "TIMESTAMP WITH TIME ZONE" => Ty::TimestampTz,
            _ => return None,
        })
    }

    /// The name that the refusals write.
    fn name(self) -> &'static str {
        match self {
            Ty::Int => "INT64",
            Ty::Serial => "SERIAL",
            Ty::Double => "DOUBLE",
            Ty::Text => "STRING",
            Ty::Bool => "BOOL",
            Ty::Blob => "BLOB",
            Ty::Date => "DATE",
            Ty::Timestamp => "TIMESTAMP",
            Ty::TimestampTz => "TIMESTAMPTZ",
            Ty::List(ListItem::Integer) => "INT64[]",
            Ty::List(ListItem::Float) => "DOUBLE[]",
            Ty::List(ListItem::String) => "STRING[]",
            Ty::List(ListItem::Boolean) => "BOOL[]",
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Ty::Int | Ty::Serial => "INTEGER",
            Ty::Double => "REAL",
            Ty::Text | Ty::Date | Ty::Timestamp | Ty::TimestampTz => "TEXT",
            Ty::Bool => "BOOLEAN",
            Ty::Blob => "BLOB",
            Ty::List(_) => "JSON",
        }
    }

    fn value_type(self) -> ValueType {
        match self {
            Ty::Int | Ty::Serial => ValueType::Integer,
            Ty::Double => ValueType::Float,
            Ty::Text => ValueType::String,
            Ty::Bool => ValueType::Boolean,
            Ty::Blob => ValueType::Bytes,
            Ty::Date => ValueType::Date,
            Ty::Timestamp => ValueType::LocalDateTime,
            Ty::TimestampTz => ValueType::DateTime,
            Ty::List(item) => ValueType::List(item),
        }
    }

    /// The cast that the element needs: only a type that the SQLite type cannot say.
    fn cast(self) -> Option<ValueType> {
        matches!(
            self,
            Ty::Date | Ty::Timestamp | Ty::TimestampTz | Ty::List(_)
        )
        .then(|| self.value_type())
    }
}

fn type_fix(word: &str) -> String {
    format!(
        "the type {word} is not built: the types are {} (INT64 for any integer, STRING for text \
         such as a UUID, and a map as a STRING of JSON)",
        Ty::LIST
    )
}

// ---- the statements --------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct Col {
    pub name: String,
    pub ty: Ty,
    /// A SQL literal, or the expression of `current_timestamp()`.
    pub default: Option<String>,
    pub not_null: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    CreateNode {
        name: String,
        if_not_exists: bool,
        cols: Vec<Col>,
        key: Vec<String>,
    },
    CreateRel {
        name: String,
        if_not_exists: bool,
        from: Vec<String>,
        to: Vec<String>,
        cols: Vec<Col>,
        /// `MANY_ONE`, `ONE_MANY`, or `ONE_ONE`; `MANY_MANY` restricts nothing.
        multiplicity: Option<&'static str>,
    },
    AddColumn {
        table: String,
        col: Col,
        if_not_exists: bool,
    },
    DropColumn {
        table: String,
        column: String,
        if_exists: bool,
    },
    RenameColumn {
        table: String,
        from: String,
        to: String,
    },
    RenameTable {
        table: String,
        to: String,
    },
    DropTable {
        name: String,
        if_exists: bool,
    },
}

/// What a statement is, by its first words.
#[derive(Debug, Clone, PartialEq)]
pub enum Route {
    /// `CREATE NODE TABLE` and `CREATE REL TABLE`: not SQL, not Cypher.
    Create,
    /// `ALTER TABLE t ...` and `DROP TABLE t`: SQL as well, so a SQL entry point runs it here
    /// only for a table that this module declared.
    OnTable(String),
    /// `CREATE CONSTRAINT`.
    Constraint,
}

pub fn route(sql: &str) -> Option<Route> {
    let toks = lex_names(sql)?;
    let w = |i: usize, want: &str| matches!(toks.get(i), Some(T::Word(x)) if x.eq_ignore_ascii_case(want));
    // a table name, with the schema `main`; any other schema is not a declared table's
    let name = |i: usize| {
        let i = match (toks.get(i), toks.get(i + 1)) {
            (Some(T::Word(x) | T::Quoted(x)), Some(T::Sym('.')))
                if x.eq_ignore_ascii_case("main") =>
            {
                i + 2
            }
            _ => i,
        };
        match (toks.get(i), toks.get(i + 1)) {
            (_, Some(T::Sym('.'))) => None,
            (Some(T::Word(x) | T::Quoted(x)), _) => Some(x.clone()),
            _ => None,
        }
    };
    if w(0, "create") && (w(1, "node") || w(1, "rel") || w(1, "relationship")) && w(2, "table") {
        return Some(Route::Create);
    }
    if w(0, "create") && w(1, "constraint") {
        return Some(Route::Constraint);
    }
    if w(0, "alter") && w(1, "table") {
        return name(2).map(Route::OnTable);
    }
    if w(0, "drop") && w(1, "table") {
        let at = if w(2, "if") && w(3, "exists") { 4 } else { 2 };
        return name(at).map(Route::OnTable);
    }
    None
}

/// A change of a table that a search index belongs to (#817): the SQL statement `DROP TABLE`,
/// `ALTER TABLE ... RENAME TO`, or `ALTER TABLE ... RENAME COLUMN`, which a SQL entry point carries
/// out together with the index.
#[derive(Debug, Clone, PartialEq)]
pub enum TableChange {
    Drop {
        table: String,
        if_exists: bool,
    },
    Rename {
        table: String,
        to: String,
    },
    RenameColumn {
        table: String,
        from: String,
        to: String,
    },
}

impl TableChange {
    pub fn table(&self) -> &str {
        match self {
            TableChange::Drop { table, .. }
            | TableChange::Rename { table, .. }
            | TableChange::RenameColumn { table, .. } => table,
        }
    }
}

/// The [`TableChange`] that `sql` is, if it is one of these statements on a table of the main
/// schema (`main.t` is the table `t`; any other schema is not).
pub fn table_change(sql: &str) -> Option<TableChange> {
    let toks = lex_names(sql)?;
    let w = |i: usize, want: &str| matches!(toks.get(i), Some(T::Word(x)) if x.eq_ignore_ascii_case(want));
    // the name at `i` and the position after it
    let name = |i: usize| -> Option<(String, usize)> {
        let i = match (toks.get(i), toks.get(i + 1)) {
            (Some(T::Word(x) | T::Quoted(x)), Some(T::Sym('.')))
                if x.eq_ignore_ascii_case("main") =>
            {
                i + 2
            }
            _ => i,
        };
        match (toks.get(i), toks.get(i + 1)) {
            (_, Some(T::Sym('.'))) => None,
            (Some(T::Word(x) | T::Quoted(x)), _) => Some((x.clone(), i + 1)),
            _ => None,
        }
    };
    let ended = |i: usize| match toks.get(i) {
        None => true,
        Some(T::Sym(';')) => toks.get(i + 1).is_none(),
        _ => false,
    };
    if w(0, "drop") && w(1, "table") {
        let at = if w(2, "if") && w(3, "exists") { 4 } else { 2 };
        let (table, end) = name(at)?;
        return ended(end).then_some(TableChange::Drop {
            table,
            if_exists: at == 4,
        });
    }
    if w(0, "alter") && w(1, "table") {
        let (table, at) = name(2)?;
        if w(at, "rename") && w(at + 1, "to") {
            // the new name is one name of the main schema, with no schema of its own
            let to = match (toks.get(at + 2), toks.get(at + 3)) {
                (_, Some(T::Sym('.'))) => return None,
                (Some(T::Word(x) | T::Quoted(x)), _) => x.clone(),
                _ => return None,
            };
            return ended(at + 3).then_some(TableChange::Rename { table, to });
        }
        if w(at, "rename") {
            let word = |i: usize| match toks.get(i) {
                Some(T::Word(x) | T::Quoted(x)) => Some(x.clone()),
                _ => None,
            };
            // COLUMN may be left out; a column may have that name too
            let at = if w(at + 1, "column") && !w(at + 2, "to") {
                at + 2
            } else {
                at + 1
            };
            let (from, to) = (word(at)?, word(at + 2)?);
            return (w(at + 1, "to") && ended(at + 3)).then_some(TableChange::RenameColumn {
                table,
                from,
                to,
            });
        }
    }
    None
}

/// The words of a statement on a table, where SQLite takes a name in single quotes too.
fn lex_names(sql: &str) -> Option<Vec<T>> {
    let toks = lex(sql).ok()?.into_iter();
    Some(
        toks.map(|t| match t {
            T::Text(x) => T::Quoted(x),
            t => t,
        })
        .collect(),
    )
}

/// Whether a [`TableChange`] names the schema of its table, which can only be `main`.
pub fn names_main(sql: &str) -> bool {
    let Some(toks) = lex_names(sql) else {
        return false;
    };
    let word = |i: usize, want: &str| matches!(toks.get(i), Some(T::Word(x)) if x.eq_ignore_ascii_case(want));
    // after `ALTER TABLE` or `DROP TABLE [IF EXISTS]`
    let at = if word(2, "if") && word(3, "exists") {
        4
    } else {
        2
    };
    toks.get(at + 1) == Some(&T::Sym('.'))
}

struct P {
    toks: Vec<T>,
    at: usize,
}

type Parsed<T> = Result<T, String>;

impl P {
    fn is_kw(&self, kw: &str) -> bool {
        matches!(self.toks.get(self.at), Some(T::Word(x)) if x.eq_ignore_ascii_case(kw))
    }

    fn kw(&mut self, kw: &str) -> bool {
        let hit = self.is_kw(kw);
        if hit {
            self.at += 1;
        }
        hit
    }

    fn sym(&mut self, c: char) -> bool {
        let hit = self.toks.get(self.at) == Some(&T::Sym(c));
        if hit {
            self.at += 1;
        }
        hit
    }

    fn near(&self) -> String {
        match self.toks.get(self.at) {
            None => "the end of the statement".into(),
            Some(T::Word(x) | T::Quoted(x) | T::Text(x) | T::Num(x)) => format!("`{x}`"),
            Some(T::Sym(c)) => format!("`{c}`"),
        }
    }

    fn fail<X>(&self, want: &str, form: &str) -> Parsed<X> {
        Err(format!(
            "expected {want} near {}; the form is {form}",
            self.near()
        ))
    }

    fn name(&mut self, what: &str, form: &str) -> Parsed<String> {
        match self.toks.get(self.at) {
            Some(T::Word(x) | T::Quoted(x)) => {
                self.at += 1;
                Ok(x.clone())
            }
            _ => self.fail(what, form),
        }
    }

    /// A table name, with the schema `main` that SQL lets it carry.
    fn table(&mut self, what: &str, form: &str) -> Parsed<String> {
        self.main_prefix();
        self.name(what, form)
    }

    fn main_prefix(&mut self) {
        if matches!(self.toks.get(self.at), Some(T::Word(x) | T::Quoted(x)) if x.eq_ignore_ascii_case("main"))
            && matches!(self.toks.get(self.at + 1), Some(T::Sym('.')))
        {
            self.at += 2;
        }
    }

    fn end(&mut self, form: &str) -> Parsed<()> {
        while self.sym(';') {}
        if self.at < self.toks.len() {
            return self.fail("the end of the statement", form);
        }
        Ok(())
    }

    fn if_not_exists(&mut self) -> bool {
        if self.is_kw("if") {
            self.at += 1;
            self.kw("not");
            self.kw("exists");
            return true;
        }
        false
    }

    fn if_exists(&mut self) -> bool {
        if self.is_kw("if") {
            self.at += 1;
            self.kw("exists");
            return true;
        }
        false
    }

    /// LadybugDB's `ADD | DROP FROM <label> TO <label>`, which changes the pairs of a
    /// relationship table. A column that is named from has no TO after the next word.
    fn no_pair_change(&self, table: &str) -> Parsed<()> {
        let to =
            matches!(self.toks.get(self.at + 2), Some(T::Word(x)) if x.eq_ignore_ascii_case("to"));
        if self.is_kw("from") && to {
            return Err(format!(
                "a FROM ... TO pair is not added to {table} or dropped from it in place: declare \
                 a relationship type with every pair it joins, as in CREATE REL TABLE <type>(FROM \
                 <label> TO <label>, FROM <label> TO <label>)"
            ));
        }
        Ok(())
    }

    fn names(&mut self, form: &str) -> Parsed<Vec<String>> {
        if !self.sym('(') {
            return self.fail("`(`", form);
        }
        let mut out = vec![self.name("a column name", form)?];
        while self.sym(',') {
            out.push(self.name("a column name", form)?);
        }
        if !self.sym(')') {
            return self.fail("`)` or `,`", form);
        }
        Ok(out)
    }

    fn ty(&mut self, form: &str) -> Parsed<Ty> {
        let word = match self.toks.get(self.at) {
            Some(T::Word(x)) => x.clone(),
            _ => return self.fail("a type", form),
        };
        self.at += 1;
        let unbuilt = || {
            format!(
                "{}: a type with parameters, a fixed-size or nested list, a list of another type, \
                 or a struct is not built",
                type_fix(&word)
            )
        };
        if self.sym('(') {
            return Err(unbuilt());
        }
        if !self.sym('[') {
            return Ty::from_ddl(&word).ok_or_else(|| type_fix(&word));
        }
        let item = match Ty::from_ddl(&word) {
            Some(Ty::Int) => ListItem::Integer,
            Some(Ty::Double) => ListItem::Float,
            Some(Ty::Text) => ListItem::String,
            Some(Ty::Bool) => ListItem::Boolean,
            _ => return Err(unbuilt()),
        };
        if !self.sym(']') || matches!(self.toks.get(self.at), Some(T::Sym('['))) {
            return Err(unbuilt());
        }
        Ok(Ty::List(item))
    }

    fn literal(&mut self, form: &str) -> Parsed<String> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        match t {
            Some(T::Num(n)) => Ok(n),
            Some(T::Text(s)) => Ok(format!("'{}'", s.replace('\'', "''"))),
            Some(T::Word(w)) if w.eq_ignore_ascii_case("true") => Ok("1".into()),
            Some(T::Word(w)) if w.eq_ignore_ascii_case("false") => Ok("0".into()),
            Some(T::Word(w)) if w.eq_ignore_ascii_case("null") => Ok("NULL".into()),
            _ => {
                self.at -= 1;
                self.fail(
                    "a number, a string, TRUE, FALSE or NULL after DEFAULT",
                    form,
                )
            }
        }
    }

    /// What follows `DEFAULT` for a column of type `ty`: a literal, or `current_timestamp()`,
    /// the one function that is taken, as LadybugDB writes it.
    fn default_value(&mut self, ty: Ty, form: &str) -> Parsed<String> {
        let word = match self.toks.get(self.at) {
            Some(T::Word(w)) => w.clone(),
            _ => return self.literal(form),
        };
        let now = word.eq_ignore_ascii_case("current_timestamp");
        let call = self.toks.get(self.at + 1) == Some(&T::Sym('('));
        if !now && !call {
            return self.literal(form);
        }
        if !now || !call || self.toks.get(self.at + 2) != Some(&T::Sym(')')) {
            return Err(format!(
                "DEFAULT {word} is not built: the one function after DEFAULT is \
                 current_timestamp(), with its parentheses and no argument; otherwise write a \
                 number, a string, TRUE, FALSE or NULL"
            ));
        }
        let default = match ty {
            Ty::TimestampTz => temporal::DEFAULT_DATETIME,
            Ty::Timestamp => temporal::DEFAULT_LOCALDATETIME,
            _ => {
                return Err(format!(
                    "DEFAULT current_timestamp() is for a TIMESTAMP or TIMESTAMPTZ property, \
                     not {}",
                    ty.name()
                ));
            }
        };
        self.at += 3;
        Ok(default.to_owned())
    }

    /// `name TYPE [DEFAULT literal | current_timestamp()] [PRIMARY KEY] [NOT NULL]`.
    fn column(&mut self, name: String, form: &str) -> Parsed<(Col, bool)> {
        let ty = self.ty(form)?;
        let (mut default, mut not_null, mut primary) = (None, false, false);
        loop {
            if self.kw("default") {
                if matches!(ty, Ty::List(_)) {
                    return Err(format!(
                        "a list column takes no DEFAULT: write the list when the row is created, \
                         and leave out DEFAULT after {}",
                        ty.name()
                    ));
                }
                default = Some(self.default_value(ty, form)?);
            } else if self.kw("primary") {
                if !self.kw("key") {
                    return self.fail("`KEY` after PRIMARY", form);
                }
                primary = true;
            } else if self.kw("not") {
                if !self.kw("null") {
                    return self.fail("`NULL` after NOT", form);
                }
                not_null = true;
            } else {
                break;
            }
        }
        Ok((
            Col {
                name,
                ty,
                default,
                not_null,
            },
            primary,
        ))
    }
}

const NODE_FORM: &str = "CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id))";
const REL_FORM: &str = "CREATE REL TABLE knows(FROM person TO person, since DATE)";
const ALTER_FORM: &str =
    "ALTER TABLE person ADD age INT64 | DROP age | RENAME age TO years | RENAME TO human";

/// Parse a statement of [`route`] other than a constraint. The error names what is wrong and the
/// fix.
pub fn parse(sql: &str) -> Parsed<Command> {
    let mut p = P {
        toks: lex(sql)?,
        at: 0,
    };
    if p.kw("create") {
        let rel = if p.kw("node") {
            false
        } else if p.kw("rel") || p.kw("relationship") {
            true
        } else {
            return p.fail("NODE or REL", NODE_FORM);
        };
        let form = if rel { REL_FORM } else { NODE_FORM };
        p.kw("table");
        let if_not_exists = p.if_not_exists();
        let name = p.table("a table name", form)?;
        if !p.sym('(') {
            return p.fail("`(`", form);
        }
        let mut cols: Vec<Col> = Vec::new();
        let (mut key, mut pairs): (Vec<String>, Vec<(String, String)>) = (Vec::new(), Vec::new());
        let mut multiplicity: Option<&str> = None;
        loop {
            if p.kw("primary") {
                if rel {
                    return Err(format!(
                        "a relationship table has no primary key: HumemDB identifies an edge by \
                         its own {MADE_KEY}, and parallel edges are allowed; leave PRIMARY KEY \
                         out. A property that is named primary is written in quotes: \"primary\""
                    ));
                }
                if !p.kw("key") {
                    return Err(format!(
                        "expected `KEY` after PRIMARY near {}; the form is {form}. A column that is \
                         named primary is written in quotes: \"primary\" STRING",
                        p.near()
                    ));
                }
                key = p.names(form)?;
            } else if rel && p.kw("from") {
                let a = p.name("a node label", form)?;
                if !p.kw("to") {
                    return Err(format!(
                        "expected `TO` near {}; the form is {form}. A property that is named from \
                         is written in quotes: \"from\" STRING",
                        p.near()
                    ));
                }
                pairs.push((a, p.name("a node label", form)?));
            } else if let Some(m) = ["ONE_ONE", "ONE_MANY", "MANY_ONE", "MANY_MANY"]
                .into_iter()
                .find(|m| rel && p.is_kw(m))
            {
                p.kw(m);
                if multiplicity.replace(m).is_some() {
                    return Err(
                        "a relationship table has one multiplicity: write one of ONE_ONE, \
                         ONE_MANY, MANY_ONE, and MANY_MANY"
                            .into(),
                    );
                }
            } else {
                let n = p.name("a column name", form)?;
                let (col, primary) = p.column(n, form)?;
                if rel && primary {
                    return Err(
                        "a relationship table has no primary key: leave PRIMARY KEY out".into(),
                    );
                }
                if primary {
                    key.push(col.name.clone());
                }
                cols.push(col);
            }
            if p.sym(',') {
                continue;
            }
            break;
        }
        if !p.sym(')') {
            return p.fail("`)` or `,`", form);
        }
        p.end(form)?;
        if !rel {
            return Ok(Command::CreateNode {
                name,
                if_not_exists,
                cols,
                key,
            });
        }
        if pairs.is_empty() {
            return Err(format!(
                "a relationship table names its two ends: CREATE REL TABLE {name}(FROM <label> TO \
                 <label>)"
            ));
        }
        let (from, to) = pairs.into_iter().unzip();
        return Ok(Command::CreateRel {
            name,
            if_not_exists,
            from,
            to,
            cols,
            multiplicity: multiplicity.filter(|m| *m != "MANY_MANY"),
        });
    }
    if p.kw("alter") {
        p.kw("table");
        let table = p.table("a table name", ALTER_FORM)?;
        let cmd = if p.kw("add") {
            p.kw("column");
            let if_not_exists = p.if_not_exists();
            p.no_pair_change(&table)?;
            let n = p.name("a column name", ALTER_FORM)?;
            let (col, primary) = p.column(n, ALTER_FORM)?;
            if primary {
                return Err(
                    "a key cannot be added to a table: declare the key in CREATE NODE TABLE, or \
                     run CREATE CONSTRAINT FOR (n:label) REQUIRE n.property IS UNIQUE"
                        .into(),
                );
            }
            Command::AddColumn {
                table,
                col,
                if_not_exists,
            }
        } else if p.kw("drop") {
            p.kw("column");
            let if_exists = p.if_exists();
            p.no_pair_change(&table)?;
            Command::DropColumn {
                table,
                column: p.name("a column name", ALTER_FORM)?,
                if_exists,
            }
        } else if p.kw("rename") {
            // `RENAME TO new` is the table; `RENAME to TO new` is a column that is named to
            let word = |i: usize, want: &str| matches!(p.toks.get(i), Some(T::Word(x)) if x.eq_ignore_ascii_case(want));
            let column_to = word(p.at + 1, "to")
                && matches!(p.toks.get(p.at + 2), Some(T::Word(_) | T::Quoted(_)));
            if word(p.at, "to") && !column_to {
                p.at += 1;
                Command::RenameTable {
                    table,
                    to: p.name("the new table name", ALTER_FORM)?,
                }
            } else {
                p.kw("column");
                let from = p.name("a column name", ALTER_FORM)?;
                if !p.kw("to") {
                    return p.fail("`TO`", ALTER_FORM);
                }
                Command::RenameColumn {
                    table,
                    from,
                    to: p.name("a column name", ALTER_FORM)?,
                }
            }
        } else {
            return p.fail("ADD, DROP or RENAME", ALTER_FORM);
        };
        p.end(ALTER_FORM)?;
        return Ok(cmd);
    }
    if p.kw("drop") {
        p.kw("table");
        let if_exists = p.if_exists();
        let name = p.table("a table name", "DROP TABLE person")?;
        p.end("DROP TABLE person")?;
        return Ok(Command::DropTable { name, if_exists });
    }
    Err("not a graph schema statement".into())
}

// ---- compiling -------------------------------------------------------------------------------

fn fail(query: &str, why: String) -> Error {
    syntax::refuse_with(query, FEATURE, Span::new(0, query.len()), why).into()
}

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn exec(sql: String) -> Step {
    Step::Execute {
        sql,
        binds: Vec::new(),
    }
}

/// A table of the main schema, named so: a temporary table of the same name shadows an
/// unqualified one, and a statement of a declared table must never reach it.
fn main_table(name: &str) -> String {
    format!("main.{}", quote(name))
}

fn check(sql: String) -> Step {
    Step::Check {
        sql,
        binds: Vec::new(),
    }
}

fn eq(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn reserved(name: &str) -> bool {
    let l = name.to_ascii_lowercase();
    l.starts_with("humemdb_") || l.starts_with("sqlite_")
}

/// The one table of the world with this name.
fn table_of<'a>(w: &'a World, name: &str) -> Option<&'a Table> {
    w.catalog.tables.iter().find(|t| eq(&t.name, name))
}

fn declared_of<'a>(w: &'a World, table: &str) -> Option<&'a Declared> {
    w.declared.iter().find(|d| eq(&d.table, table))
}

fn labels_of(w: &World) -> String {
    let mut v: Vec<&str> = w
        .mapping
        .nodes
        .iter()
        .flat_map(|n| n.labels.iter().map(String::as_str))
        .collect();
    v.sort_unstable();
    v.dedup();
    if v.is_empty() {
        "none".into()
    } else {
        v.join(", ")
    }
}

/// A table of the model: what a statement changes, as the SQL of the changes and the element
/// that the record keeps.
struct Model {
    name: String,
    node: bool,
    /// The table exists; otherwise the statement creates it.
    exists: bool,
    /// The columns, in order, with the SQL type as declared.
    cols: Vec<MCol>,
    key: Vec<String>,
    element: Element,
    /// A table that a constraint made: a later constraint may add a column to it.
    open: bool,
    /// Changes that SQLite does in place.
    alters: Vec<String>,
    /// A column added with `current_timestamp()`, which SQLite does in place only while the table
    /// holds no rows.
    added_now: Option<String>,
    /// A change that needs the table made again, which is done only when it holds no rows.
    remake: Option<String>,
    /// The remake drops the key HumemDB made, which the foreign keys of the relationship tables
    /// name; any other remake keeps every column a foreign key names.
    rekey: bool,
}

struct MCol {
    name: String,
    decl: String,
    not_null: bool,
    default: Option<String>,
}

impl Model {
    fn prop(&self, column: &str) -> Option<&PropertyDef> {
        self.element
            .properties
            .iter()
            .find(|p| eq(&p.column, column))
    }

    fn col(&self, name: &str) -> Option<&MCol> {
        self.cols.iter().find(|c| eq(&c.name, name))
    }

    fn made_key(&self) -> bool {
        self.key == [MADE_KEY]
    }

    /// The type of a property of the table.
    fn value_type(&self, column: &str) -> ValueType {
        match self.prop(column) {
            Some(p) => p.cast.unwrap_or_else(|| {
                ValueType::from_declared(self.col(column).map_or("", |c| &c.decl))
            }),
            None => ValueType::Any,
        }
    }

    fn add_property(&mut self, column: &str, ty: Option<Ty>) {
        let cast = ty.and_then(Ty::cast);
        self.element.properties.push(PropertyDef {
            column: column.to_owned(),
            cast,
        });
    }

    fn column_sql(c: &MCol) -> String {
        let mut s = quote(&c.name);
        if !c.decl.is_empty() {
            s.push(' ');
            s.push_str(&c.decl);
        }
        if c.not_null {
            s.push_str(" NOT NULL");
        }
        if let Some(d) = &c.default {
            // SQLite gives an expression without the parentheses that it must be written in
            if d.ends_with(')') {
                s.push_str(&format!(" DEFAULT ({d})"));
            } else {
                s.push_str(&format!(" DEFAULT {d}"));
            }
        }
        s
    }

    fn create_sql(&self) -> String {
        let mut items: Vec<String> = self.cols.iter().map(Model::column_sql).collect();
        let list = |v: &[String]| v.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
        if self.node {
            items.push(format!("PRIMARY KEY ({})", list(&self.key)));
        } else {
            // a relationship table: the identity of an edge, then the two ends
            for item in &mut items {
                if item.starts_with(&quote(MADE_KEY)) {
                    item.push_str(" PRIMARY KEY");
                }
            }
            for (cols, node, referenced) in self.ends() {
                items.push(format!(
                    "FOREIGN KEY ({}) REFERENCES {} ({})",
                    list(&cols),
                    quote(&node),
                    list(&referenced)
                ));
            }
        }
        format!(
            "CREATE TABLE {} ({})",
            main_table(&self.name),
            items.join(", ")
        )
    }

    /// The two ends of a relationship table: the columns, the node table, its key.
    fn ends(&self) -> Vec<(Vec<String>, String, Vec<String>)> {
        [&self.element.source, &self.element.destination]
            .into_iter()
            .flatten()
            .map(|e| (e.key.clone(), e.table.clone(), e.referenced.clone()))
            .collect()
    }
}

/// The model of an existing table, from the catalog and the element that the record holds.
fn model_of(q: &str, w: &World, d: &Declared) -> Result<Model, Error> {
    let t = table_of(w, &d.table).ok_or_else(|| {
        fail(
            q,
            format!(
                "the table {} is gone: run DROP TABLE {} to forget it, or restore it",
                d.table, d.table
            ),
        )
    })?;
    let facts = w.mapping.tables.get(&t.name);
    let cols = t
        .columns
        .iter()
        .map(|c| {
            let f = facts.and_then(|f| f.columns.iter().find(|x| x.name == c.name));
            MCol {
                name: c.name.clone(),
                decl: c.declared_type.clone(),
                not_null: f.is_some_and(|f| f.not_null) || t.primary_key.contains(&c.name),
                default: f.and_then(|f| f.default.clone()),
            }
        })
        .collect();
    let element = element::parse(&d.text)
        .map_err(|e| fail(q, format!("the record of {} does not parse ({e})", d.table)))?;
    Ok(Model {
        name: t.name.clone(),
        node: d.node,
        exists: true,
        cols,
        key: t.primary_key.clone(),
        element,
        open: d.by_constraint,
        alters: Vec::new(),
        added_now: None,
        remake: None,
        rekey: false,
    })
}

fn new_element(name: &str, key: Vec<String>) -> Element {
    Element {
        table: name.to_owned(),
        key,
        rel_type: None,
        source: None,
        destination: None,
        properties: Vec::new(),
    }
}

/// The model of a node table that a statement is about to create, with the key HumemDB makes.
fn fresh_node(name: &str) -> Model {
    Model {
        name: name.to_owned(),
        node: true,
        exists: false,
        cols: vec![MCol {
            name: MADE_KEY.into(),
            decl: "INTEGER".into(),
            not_null: false,
            default: None,
        }],
        key: vec![MADE_KEY.into()],
        element: new_element(name, vec![MADE_KEY.into()]),
        open: true,
        alters: Vec::new(),
        added_now: None,
        remake: None,
        rekey: false,
    }
}

impl Model {
    fn declare_column(&mut self, c: &Col) {
        self.cols.push(MCol {
            name: c.name.clone(),
            decl: c.ty.sql().into(),
            not_null: c.not_null,
            default: c.default.clone(),
        });
        self.add_property(&c.name, Some(c.ty));
    }

    /// Add a column. SQLite adds a column with `ALTER TABLE ... ADD COLUMN` unless it is `NOT
    /// NULL` with no default, which no table that holds rows can take: the table is then made
    /// again, when it holds no rows.
    fn add_column(&mut self, c: &Col) {
        let needs_remake = c.not_null && c.default.is_none();
        if self.exists && !needs_remake {
            self.alters.push(format!(
                "ALTER TABLE {} ADD COLUMN {}",
                main_table(&self.name),
                Model::column_sql(&MCol {
                    name: c.name.clone(),
                    decl: c.ty.sql().into(),
                    not_null: c.not_null,
                    default: c.default.clone(),
                })
            ));
        } else if self.exists {
            self.remake = Some(format!("add the column {} NOT NULL", c.name));
        }
        if self.exists
            && c.default
                .as_deref()
                .is_some_and(temporal::is_current_timestamp)
        {
            self.added_now = Some(c.name.clone());
        }
        self.declare_column(c);
    }

    /// A column with no type: a key or a uniqueness constraint says none, and a type constraint
    /// that follows states it in the element (SQLite cannot change a declared type in place).
    fn add_untyped(&mut self, column: &str) {
        if self.exists {
            self.alters.push(format!(
                "ALTER TABLE {} ADD COLUMN {}",
                main_table(&self.name),
                quote(column)
            ));
        }
        self.cols.push(MCol {
            name: column.to_owned(),
            decl: String::new(),
            not_null: false,
            default: None,
        });
        self.add_property(column, None);
    }

    fn set_not_null(&mut self, column: &str) {
        let already = self.col(column).is_some_and(|c| c.not_null);
        if already {
            return;
        }
        if let Some(c) = self.cols.iter_mut().find(|c| eq(&c.name, column)) {
            c.not_null = true;
        }
        if self.exists {
            self.remake = Some(format!("make {column} NOT NULL"));
        }
    }

    /// The column gets the default: SQLite keeps no default of a column it has, so the table is
    /// made again.
    fn set_default(&mut self, column: &str, default: &str) {
        let same = self.col(column).is_some_and(|c| {
            c.default
                .as_deref()
                .is_some_and(|d| d.trim() == default.trim())
        });
        if same {
            return;
        }
        if let Some(c) = self.cols.iter_mut().find(|c| eq(&c.name, column)) {
            c.default = Some(default.to_owned());
        }
        if self.exists {
            self.remake = Some(format!("give {column} the default {default}"));
        }
    }

    /// The key becomes `key`: the table made again (or created so), without the key HumemDB made.
    fn set_key(&mut self, key: &[String]) {
        for k in key {
            self.set_not_null(k);
        }
        let was_made = self.made_key();
        if was_made {
            self.cols.retain(|c| c.name != MADE_KEY);
        }
        self.key = key.to_vec();
        self.element.key = key.to_vec();
        if was_made && self.exists {
            self.remake = Some(format!("make {} the key", key.join(", ")));
            self.rekey = true;
        }
    }
}

/// The steps that write the record of a declared table.
fn put(m: &Model, by_constraint: bool) -> Vec<Step> {
    let entity = match (m.node, by_constraint) {
        (true, false) => "NODE",
        (true, true) => "NODE BY CONSTRAINT",
        (false, _) => "REL",
    };
    vec![
        exec(crate::mapping::RECORD_DDL.to_owned()),
        exec(format!(
            "INSERT OR REPLACE INTO {} (name, kind, entity, tbl, columns, similarity, dimensions, \
             tokenizer, type, object, sql) VALUES ({}, {}, {}, {}, '[]', NULL, NULL, NULL, \
             'graph', {}, {})",
            crate::mapping::RECORD_TABLE,
            lit(&m.name),
            lit(KIND),
            lit(entity),
            lit(&m.name),
            // the kind and the table name: the row's object, as database files hold it
            lit(&format!("{KIND} {}", m.name)),
            lit(&m.element.text()),
        )),
    ]
}

/// What the record holds for a table: its indexes (the constraints and the traversal indexes).
fn recorded<'a>(w: &'a World, table: &str) -> Vec<&'a Recorded> {
    w.mapping
        .record
        .iter()
        .filter(|r| eq(&r.table, table) && r.kind != KIND)
        .collect()
}

/// The steps that carry out the model's changes on an existing table, then write its record.
fn finish(q: &str, w: &World, m: Model) -> Result<Vec<Step>, Error> {
    let mut steps = Vec::new();
    if !m.exists {
        steps.push(exec(m.create_sql()));
    } else if let Some(why) = &m.remake {
        let rows = recorded(w, &m.name);
        if let Some(r) = rows.iter().find(|r| r.object_type != "index") {
            return Err(fail(
                q,
                format!(
                    "to {why} the table {} is made again, and {} is a search index on it: drop \
                     it first (DROP INDEX {})",
                    m.name, r.name, r.name
                ),
            ));
        }
        let referenced = m.rekey
            && w.declared.iter().filter(|d| !d.node).any(|d| {
                d.text
                    .contains(&format!("REFERENCES {}", element::ident(&m.name)))
            });
        if referenced {
            return Err(fail(
                q,
                format!(
                    "to {why} the table {} is made again, and a REL TABLE ends at it: declare \
                     the key and the constraints before the relationship tables, or DROP TABLE \
                     the relationship table first",
                    m.name
                ),
            ));
        }
        // an index or trigger that the user made is not in the record, and the new table would
        // not have it
        let known = rows
            .iter()
            .map(|r| lit(&r.object))
            .collect::<Vec<_>>()
            .join(", ");
        steps.push(check(format!(
            "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message FROM sqlite_schema \
             WHERE tbl_name = {} AND type IN ('index', 'trigger') AND sql IS NOT NULL \
             AND name NOT IN ({}) LIMIT 1",
            lit(&format!(
                "to {why} the table {} is made again, and an index or trigger of yours is on it \
                 (SQLite would drop it): DROP it, make the change, and create it again",
                m.name
            )),
            lit(&m.name),
            if known.is_empty() {
                "''".to_owned()
            } else {
                known
            }
        )));
        steps.push(check(format!(
            "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message FROM {} LIMIT 1",
            lit(&format!(
                "to {why} the table {} is made again, and it holds rows, so nothing is changed: \
                 declare it before the data, or create the table you want with CREATE NODE \
                 TABLE under another name, copy the rows with INSERT ... SELECT, and DROP TABLE \
                 this one",
                m.name
            )),
            main_table(&m.name)
        )));
        steps.push(exec(format!("DROP TABLE {}", main_table(&m.name))));
        steps.push(exec(m.create_sql()));
        for r in rows {
            steps.push(exec(r.sql.clone()));
        }
    } else {
        if let Some(column) = &m.added_now {
            steps.push(check(format!(
                "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message FROM {} LIMIT 1",
                lit(&format!(
                    "the table {} holds rows, and SQLite adds no column with DEFAULT \
                     current_timestamp() to such a table, so nothing is changed: add {column} \
                     without DEFAULT and give it in each write, or create a table that has it with \
                     CREATE NODE TABLE or CREATE REL TABLE under another name, copy the rows with \
                     INSERT ... SELECT, and DROP TABLE this one",
                    m.name
                )),
                main_table(&m.name)
            )));
        }
        for a in &m.alters {
            steps.push(exec(a.clone()));
        }
    }
    steps.extend(put(&m, m.open));
    Ok(steps)
}

fn program(mut steps: Vec<Step>) -> Program {
    // a program is compiled against SQLite's schema version, and a change of the record alone
    // leaves it: a table made and dropped moves it
    if !steps.is_empty() {
        steps.push(exec("CREATE TABLE humemdb_graph_bump(x)".into()));
        steps.push(exec("DROP TABLE humemdb_graph_bump".into()));
    }
    Program::new(steps, Vec::new(), Vec::new(), Access::Schema, Vec::new())
}

fn check_names(q: &str, what: &str, names: &[&str]) -> Result<(), Error> {
    for n in names {
        if n.is_empty() || reserved(n) {
            return Err(fail(
                q,
                format!(
                    "the {what} name {n} is not allowed: names that start with humemdb_ or \
                     sqlite_ are HumemDB's and SQLite's own"
                ),
            ));
        }
    }
    Ok(())
}

/// Compile a statement of [`route`]; `None` for a statement that this module leaves to others (a
/// constraint that is not one of its kinds).
pub fn compile(query: &str, w: &World) -> Result<Option<Program>, Error> {
    let route = route(query);
    match route {
        None => Ok(None),
        Some(Route::Constraint) => {
            let syntax::ast::Statement::Schema(s) = syntax::parse_statement(query)? else {
                return Ok(None);
            };
            if !matches!(
                s.kind,
                SchemaKind::Unique | SchemaKind::Key | SchemaKind::NotNull | SchemaKind::Type
            ) {
                return Ok(None);
            }
            constraint(query, &s, w).map(Some)
        }
        Some(_) => {
            let cmd = parse(query).map_err(|e| fail(query, e))?;
            command(query, &cmd, w).map(Some)
        }
    }
}

fn command(q: &str, cmd: &Command, w: &World) -> Result<Program, Error> {
    match cmd {
        Command::CreateNode {
            name,
            if_not_exists,
            cols,
            key,
        } => create_node(q, w, name, *if_not_exists, cols, key),
        Command::CreateRel {
            name,
            if_not_exists,
            from,
            to,
            cols,
            multiplicity,
        } => create_rel(q, w, name, *if_not_exists, from, to, cols, *multiplicity),
        Command::AddColumn {
            table,
            col,
            if_not_exists,
        } => alter(q, w, table, |m| {
            if m.col(&col.name).is_some() {
                if *if_not_exists {
                    return Ok(());
                }
                return Err(format!(
                    "{table} has the column {} already: write ADD IF NOT EXISTS, or another name",
                    col.name
                ));
            }
            guard_name(m, &col.name)?;
            m.add_column(col);
            Ok(())
        }),
        Command::DropColumn {
            table,
            column,
            if_exists,
        } => alter(q, w, table, |m| {
            let Some(real) = m.col(column).map(|c| c.name.clone()) else {
                return if *if_exists {
                    Ok(())
                } else {
                    Err(format!("{table} has no column {column}"))
                };
            };
            guard_column(m, &real, "dropped")?;
            m.alters.push(format!(
                "ALTER TABLE {} DROP COLUMN {}",
                main_table(&m.name),
                quote(&real)
            ));
            m.cols.retain(|c| c.name != real);
            m.element.properties.retain(|p| p.column != real);
            Ok(())
        }),
        Command::RenameColumn { table, from, to } => alter(q, w, table, |m| {
            let Some(real) = m.col(from).map(|c| c.name.clone()) else {
                return Err(format!("{table} has no column {from}"));
            };
            guard_column(m, &real, "renamed")?;
            guard_name(m, to)?;
            if m.col(to).is_some() {
                return Err(format!("{table} has the column {to} already"));
            }
            m.alters.push(format!(
                "ALTER TABLE {} RENAME COLUMN {} TO {}",
                main_table(&m.name),
                quote(&real),
                quote(to)
            ));
            if let Some(c) = m.cols.iter_mut().find(|c| c.name == real) {
                c.name = to.clone();
            }
            for p in &mut m.element.properties {
                if p.column == real {
                    p.column = to.clone();
                }
            }
            Ok(())
        }),
        Command::RenameTable { table, to } => rename_table(q, w, table, to),
        Command::DropTable { name, if_exists } => drop_table(q, w, name, *if_exists),
    }
}

fn guard_name(m: &Model, name: &str) -> Result<(), String> {
    if reserved(name)
        || (!m.node
            && (name == "src"
                || name == "dst"
                || name.starts_with("src_")
                || name.starts_with("dst_")))
    {
        return Err(format!(
            "the property name {name} is not allowed on {}: humemdb_ names are HumemDB's{}",
            m.name,
            if m.node {
                ""
            } else {
                ", and src and dst name the two ends of a relationship table"
            }
        ));
    }
    Ok(())
}

/// A column that a statement may not drop or rename: the key, an end of a relationship, a column
/// that an index of the record covers.
fn guard_column(m: &Model, column: &str, what: &str) -> Result<(), String> {
    let end = m
        .ends()
        .iter()
        .any(|(c, _, _)| c.iter().any(|x| eq(x, column)));
    if m.key.iter().any(|k| eq(k, column)) || end || column == MADE_KEY {
        return Err(format!(
            "{column} is the key or an end of {} and cannot be {what}: declare the table again \
             under another name, copy the rows, and DROP TABLE this one",
            m.name
        ));
    }
    Ok(())
}

/// The declared table that an `ALTER TABLE` changes.
fn altered<'a>(q: &str, w: &'a World, table: &str) -> Result<&'a Declared, Error> {
    declared_of(w, table).ok_or_else(|| {
        fail(
            q,
            format!(
                "{table} is not a table that CREATE NODE TABLE or CREATE REL TABLE declared: \
                 ALTER TABLE of any other table is SQL, so run it with conn.execute"
            ),
        )
    })
}

/// The name that a table has while a change of the case of its name is made: SQLite takes the two
/// names as one.
const RENAMING: &str = "humemdb_renaming";

/// `ALTER TABLE ... RENAME TO`: SQLite renames the table, with the foreign keys, triggers, views,
/// and indexes that name it. What is left is what holds the name as text: the record, the
/// elements of the relationship tables that end at a node table, the names that HumemDB made from
/// the table name for its indexes, and what a search index keeps of its table.
fn rename_table(q: &str, w: &World, table: &str, to: &str) -> Result<Program, Error> {
    let pair = declared_of(w, table).and_then(pair_type);
    if pair.is_some() || !pairs_of(w, table).is_empty() {
        let name = pair.as_deref().unwrap_or(table);
        return Err(fail(
            q,
            format!(
                "renaming is not built for {name}, a relationship type that joins several pairs, \
                 or for the table of one of its pairs: declare the type under the new name, copy \
                 the rows with INSERT ... SELECT, and DROP TABLE {name}"
            ),
        ));
    }
    let d = altered(q, w, table)?;
    let old = model_of(q, w, d)?.name;
    if old == to {
        return Err(fail(q, format!("the table is named {to} already")));
    }
    if !eq(&old, to) {
        check_names(q, "table", &[to])?;
        let label = w
            .mapping
            .nodes
            .iter()
            .any(|n| n.labels.iter().any(|l| eq(l, to)));
        let rel_type = w.mapping.relationships.iter().any(|r| eq(&r.rel_type, to));
        if table_of(w, to).is_some() || declared_of(w, to).is_some() || label || rel_type {
            return Err(fail(
                q,
                format!(
                    "a table, a label, or a relationship type named {to} exists already: use \
                     another name"
                ),
            ));
        }
    }
    if w.given.is_some_and(|m| names_table(m, &old)) {
        return Err(fail(
            q,
            format!(
                "the mapping given when the database was opened names the table {old}, and HumemDB \
                 cannot change it: open the database with a mapping that does not name {old} (or \
                 with none), rename the table, and then give a mapping with the new name"
            ),
        ));
    }
    let rows = recorded(w, &old);
    if let Some(r) = rows.iter().find(|r| w.mapping.broken.contains_key(&r.name)) {
        return Err(fail(
            q,
            format!(
                "the search index {} on {old} is broken: run DROP INDEX {} first, and create it \
                 again after the rename",
                r.name, r.name
            ),
        ));
    }
    let mut steps = vec![Step::CheckLegacyAlter {
        code: format!("HumemDB.Unsupported.{FEATURE}"),
        message: "with PRAGMA legacy_alter_table on, SQLite leaves foreign keys and triggers on \
                  the old name: run PRAGMA legacy_alter_table = OFF first"
            .to_owned(),
    }];
    let names = if eq(&old, to) {
        // a temp view that reads the table would be left on the temp table of the name
        steps.push(check(format!(
            "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message \
             FROM temp.sqlite_schema WHERE name = {} COLLATE NOCASE",
            lit(&format!(
                "a change of case goes through the name {RENAMING}, which temp.{RENAMING} has: \
                 drop it first"
            )),
            lit(RENAMING),
        )));
        vec![(old.as_str(), RENAMING), (RENAMING, to)]
    } else {
        // queries read the table without `main.`, and so do the temp views and triggers that
        // SQLite rewrites: a temp table of the new name would take their place
        steps.push(check(format!(
            "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message FROM temp.sqlite_schema \
             WHERE type IN ('table', 'view') AND name = {} COLLATE NOCASE",
            lit(&format!(
                "temp.{to} exists, and would be read in place of the renamed table: drop it \
                 first, or use another name"
            )),
            lit(to),
        )));
        vec![(old.as_str(), to)]
    };
    for (from, into) in names {
        steps.push(exec(format!(
            "ALTER TABLE {} RENAME TO {}",
            main_table(from),
            quote(into)
        )));
    }
    for other in w.declared {
        let mut e = element::parse(&other.text).map_err(|e| {
            fail(
                q,
                format!("the record of {} does not parse ({e})", other.table),
            )
        })?;
        let renamed = eq(&other.table, &old);
        let mut changed = renamed;
        if renamed {
            e.table = to.to_owned();
        }
        for end in [&mut e.source, &mut e.destination].into_iter().flatten() {
            if eq(&end.table, &old) {
                end.table = to.to_owned();
                changed = true;
            }
        }
        if !changed {
            continue;
        }
        let name = if renamed { to } else { &other.table };
        steps.push(exec(format!(
            "UPDATE {} SET name = {}, tbl = {}, object = {}, sql = {} WHERE kind = {} AND tbl = {}",
            crate::mapping::RECORD_TABLE,
            lit(name),
            lit(name),
            lit(&format!("{KIND} {name}")),
            lit(&e.text()),
            lit(KIND),
            lit(&other.table),
        )));
    }
    for r in &rows {
        rename_index(&mut steps, w.mapping, r, &old, to);
    }
    Ok(program(steps))
}

/// The steps that make the search indexes of `old`, a table of SQL that was renamed to `to`,
/// follow it: the same that a rename of a declared table takes for them.
pub fn rename_search_indexes(mapping: &Mapping, old: &str, to: &str) -> Program {
    let mut steps = Vec::new();
    for r in mapping
        .record
        .iter()
        .filter(|r| eq(&r.table, old) && matches!(r.kind.as_str(), "FULLTEXT" | "VECTOR"))
    {
        rename_index(&mut steps, mapping, r, old, to);
    }
    program(steps)
}

/// The records of the full-text indexes of `table`, a table of SQL, that a rename of its column
/// `from` to `to` makes again, with the columns that they have after it: an FTS5 table names the
/// columns it indexes, and the key it reads them by, and SQLite leaves those names alone. A broken
/// index is not among them.
pub fn fulltext_indexes_of_column(
    mapping: &Mapping,
    table: &str,
    from: &str,
    to: &str,
) -> Vec<Recorded> {
    let key = format!("content_rowid={}", lit(from));
    mapping
        .record
        .iter()
        .filter(|r| {
            eq(&r.table, table)
                && r.kind == "FULLTEXT"
                && r.object_type == "table"
                && !r.object.starts_with(crate::schema::KEY_PREFIX)
                && !mapping.broken.contains_key(&r.name)
        })
        .filter_map(|r| {
            let mut columns = parse_json_strings(&r.columns)?;
            // SQLite names compare without regard to case
            let mut named =
                content_option(&r.sql.to_ascii_lowercase(), &key.to_ascii_lowercase()).is_some();
            for c in columns.iter_mut().filter(|c| eq(c, from)) {
                *c = to.to_owned();
                named = true;
            }
            named.then(|| Recorded {
                columns: crate::mapping::json_strings(&columns),
                ..r.clone()
            })
        })
        .collect()
}

fn names_table(m: &Mapping, table: &str) -> bool {
    m.nodes.iter().any(|n| eq(&n.table, table))
        || m.relationships.iter().any(|r| {
            let (RelationshipOrigin::Table { table: holder, .. }
            | RelationshipOrigin::ForeignKey { table: holder }) = &r.origin;
            [holder, &r.from.table, &r.to.table]
                .iter()
                .any(|t| eq(t, table))
        })
        || m.search.iter().any(|s| eq(&s.table, table))
}

/// Where the statement of an FTS5 table names `table` as its content: the option itself, not the
/// same text inside the quotes of a column name.
fn content_option(sql: &str, option: &str) -> Option<usize> {
    let mut quoted = None;
    for (i, c) in sql.char_indices() {
        match quoted {
            // a doubled quote closes and opens again
            Some(q) => {
                if c == q {
                    quoted = None;
                }
            }
            None if c == '"' || c == '\'' => quoted = Some(c),
            None if sql[i..].starts_with(option) => return Some(i),
            None => {}
        }
    }
    None
}

/// The steps that make the record of an index, and the index, follow its table from `old` to
/// `to`. The index of a constraint or a lookup that the user named, and a search index, keep
/// their names, which statements use. An index that HumemDB named after the table is made again
/// under the new name: a new table of the old name would otherwise find the name taken.
fn rename_index(steps: &mut Vec<Step>, mapping: &Mapping, r: &Recorded, old: &str, to: &str) {
    // a broken search index is refused when used: only its record follows the table
    let fits = !mapping.broken.contains_key(&r.name);
    let entity = if eq(&r.entity, old) { to } else { &r.entity };
    let on = |sql: &str| {
        sql.replacen(
            &format!(" ON {} (", quote(&r.table)),
            &format!(" ON {} (", quote(to)),
            1,
        )
    };
    let (mut name, mut object, mut sql) = (r.name.clone(), r.object.clone(), r.sql.clone());
    let mut after = Vec::new();
    if r.object_type == "index" {
        let columns = parse_json_strings(&r.columns).unwrap_or_default();
        let default = format!("humemdb_{}_{}", r.table, columns.join("_"));
        let made = if r.kind == crate::traversal::RECORD_KIND {
            let t = Traversal {
                table: to.to_owned(),
                columns,
                rel_types: vec![entity.to_owned()],
            };
            Some((t.name(), t.create_sql()))
        } else {
            let stem = if r.kind == RULE_KIND {
                // the name of a multiplicity's index goes on with the rule and the end
                r.name
                    .strip_prefix(&format!("humemdb_{}", r.table))
                    .map(|s| format!("humemdb_{to}{s}"))
            } else {
                match r.name.strip_prefix(&default) {
                    Some(s @ ("" | "_unique")) => {
                        Some(format!("humemdb_{to}_{}{s}", columns.join("_")))
                    }
                    _ => None,
                }
            };
            stem.map(|new| {
                let sql = on(&r.sql).replacen(
                    &format!("main.{}", quote(&r.object)),
                    &format!("main.{}", quote(&new)),
                    1,
                );
                (new, sql)
            })
        };
        match made {
            Some((new, create)) => {
                // `IF NOT EXISTS` would skip a name that is taken, and the old index would be gone
                let fix = if r.kind == RULE_KIND {
                    "drop what has that name, or give the table another name".to_owned()
                } else {
                    let drop = if r.kind == "UNIQUENESS" {
                        "CONSTRAINT"
                    } else {
                        "INDEX"
                    };
                    format!(
                        "run DROP {drop} {} first, rename the table, and create it again with a \
                         name of your own",
                        r.name
                    )
                };
                steps.push(check(format!(
                    "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message FROM \
                     (SELECT name, {old_object} AS own FROM main.sqlite_schema \
                      WHERE type <> 'trigger' UNION ALL SELECT name, {old_name} FROM {record}) \
                     WHERE name = {} COLLATE NOCASE AND name <> own COLLATE NOCASE",
                    lit(&format!(
                        "the index of {} would be named {new} after the rename, and that name \
                         is taken, so nothing is changed: {fix}",
                        r.name
                    )),
                    lit(&new),
                    old_object = lit(&r.object),
                    // a search index has its name in the record only
                    old_name = lit(&r.name),
                    record = crate::mapping::RECORD_TABLE,
                )));
                steps.push(exec(format!(
                    "DROP INDEX IF EXISTS main.{}",
                    quote(&r.object)
                )));
                after.push(exec(create.clone()));
                (name, object, sql) = (new.clone(), new, create);
            }
            None => sql = on(&r.sql),
        }
    } else if fits && r.kind == "FULLTEXT" && r.object_type == "table" {
        // an FTS5 table over the table itself names it, and SQLite leaves that text alone
        let content = format!("content={}", lit(&r.table));
        if let Some(at) = content_option(&r.sql, &content) {
            sql.replace_range(at..at + content.len(), &format!("content={}", lit(to)));
            let search = quote(&r.object);
            steps.push(exec(format!("DROP TABLE main.{search}")));
            after.push(exec(sql.clone()));
            after.push(exec(format!(
                "INSERT INTO main.{search}({search}) VALUES ('rebuild')"
            )));
        }
    }
    steps.push(exec(format!(
        "UPDATE {} SET name = {}, object = {}, tbl = {}, entity = {}, sql = {} \
         WHERE name = {} AND object = {}",
        crate::mapping::RECORD_TABLE,
        lit(&name),
        lit(&object),
        lit(to),
        lit(entity),
        lit(&sql),
        lit(&r.name),
        lit(&r.object),
    )));
    steps.append(&mut after);
    let index = crate::schema::vector_index_name(&r.name);
    if fits
        && r.kind == "VECTOR"
        && r.object == format!("{}{index}_meta", crate::schema::VECTOR_PREFIX)
    {
        steps.push(Step::RenameVectorIndex {
            index,
            to: to.to_owned(),
        });
    }
}

/// The relationship type of a declared table that is one pair of several (#1324).
fn pair_type(d: &Declared) -> Option<String> {
    element::parse(&d.text).ok()?.rel_type
}

/// The tables of the pairs of the relationship type `name`, where it joins several and no table
/// has its name.
fn pairs_of<'a>(w: &'a World, name: &str) -> Vec<&'a Declared> {
    if table_of(w, name).is_some() {
        return Vec::new();
    }
    w.declared
        .iter()
        .filter(|d| !d.node && pair_type(d).is_some_and(|t| eq(&t, name)))
        .collect()
}

/// The table of the pair `from` to `to` of the relationship type `name`, where the type joins
/// several pairs: the ends are named by their node tables.
pub fn pair_table<'a>(
    declared: &'a [Declared],
    name: &str,
    from: &str,
    to: &str,
) -> Option<&'a str> {
    declared.iter().filter(|d| !d.node).find_map(|d| {
        let e = element::parse(&d.text).ok()?;
        (eq(e.rel_type.as_deref()?, name)
            && eq(&e.source?.table, from)
            && eq(&e.destination?.table, to))
        .then_some(d.table.as_str())
    })
}

/// The relationship type that joins several pairs and is `name` but for the case of its letters,
/// as it is declared.
pub fn declared_spelling(declared: &[Declared], name: &str) -> Option<String> {
    declared
        .iter()
        .filter(|d| !d.node)
        .find_map(|d| pair_type(d).filter(|t| eq(t, name)))
}

/// Whether `name` is a relationship type that joins several pairs of labels.
pub fn joins_several(declared: &[Declared], name: &str) -> bool {
    declared
        .iter()
        .any(|d| !d.node && pair_type(d).is_some_and(|t| eq(&t, name)))
}

/// Whether `ALTER TABLE name` and `DROP TABLE name` are statements of the graph schema: `name`
/// is a declared table, or (with no table of that name) a relationship type that joins several
/// pairs.
pub fn declares(declared: &[Declared], name: &str, table_exists: bool) -> bool {
    declared.iter().any(|d| eq(&d.table, name)) || (!table_exists && joins_several(declared, name))
}

fn alter(
    q: &str,
    w: &World,
    table: &str,
    f: impl Fn(&mut Model) -> Result<(), String>,
) -> Result<Program, Error> {
    // a property of a relationship type is on the table of every pair it joins
    let mut tables = pairs_of(w, table);
    if tables.is_empty() {
        let d = altered(q, w, table)?;
        if let Some(t) = pair_type(d) {
            return Err(fail(
                q,
                format!(
                    "{table} is the table of one pair of {t}, and the pairs of a type have the \
                     same properties: ALTER TABLE {t} changes all of them"
                ),
            ));
        }
        tables.push(d);
    }
    let mut steps = Vec::new();
    for d in tables {
        let mut m = model_of(q, w, d)?;
        f(&mut m).map_err(|e| fail(q, e))?;
        // a column that an index of the record covers (a search index too: its virtual table
        // names the column) is not dropped or renamed in place
        for r in recorded(w, &m.name) {
            for c in parse_json_strings(&r.columns).unwrap_or_default() {
                if !m.cols.iter().any(|x| x.name == c) {
                    let fix = if r.object_type == "index" {
                        format!(
                            "run DROP CONSTRAINT {} (or DROP INDEX {}) first",
                            r.name, r.name
                        )
                    } else {
                        format!("run DROP INDEX {} first", r.name)
                    };
                    return Err(fail(
                        q,
                        format!("the column {c} is covered by {}: {fix}", r.name),
                    ));
                }
            }
        }
        steps.extend(finish(q, w, m)?);
    }
    Ok(program(steps))
}

fn drop_table(q: &str, w: &World, name: &str, if_exists: bool) -> Result<Program, Error> {
    // a type that joins several pairs is dropped with the tables of all of them
    let mut tables = pairs_of(w, name);
    if tables.is_empty() {
        let Some(d) = declared_of(w, name) else {
            if if_exists && table_of(w, name).is_none() {
                return Ok(program(Vec::new()));
            }
            return Err(fail(
                q,
                format!(
                    "{name} is not a table that CREATE NODE TABLE or CREATE REL TABLE declared: \
                     DROP TABLE of any other table is SQL, so run it with conn.execute"
                ),
            ));
        };
        tables.push(d);
    }
    let mut steps = Vec::new();
    for d in tables {
        if d.node {
            let at_node = |r: &Declared| {
                element::parse(&r.text).ok().is_some_and(|e| {
                    [e.source, e.destination]
                        .into_iter()
                        .flatten()
                        .any(|end| eq(&end.table, &d.table))
                })
            };
            // a type is named where all its pairs end at the node table, and else the tables of
            // the pairs that do, so that the other pairs stay
            let mut ends: Vec<String> = w
                .declared
                .iter()
                .filter(|r| !r.node && at_node(r))
                .map(|r| match pair_type(r) {
                    // not where a table of SQL has the type's name, which `DROP TABLE` means
                    Some(t)
                        if table_of(w, &t).is_none()
                            && pairs_of(w, &t).into_iter().all(at_node) =>
                    {
                        t
                    }
                    _ => r.table.clone(),
                })
                .collect();
            ends.sort_unstable();
            ends.dedup();
            if !ends.is_empty() {
                return Err(fail(
                    q,
                    format!(
                        "the node table {name} is an end of {}: DROP TABLE {} first",
                        ends.join(", "),
                        ends.join(", DROP TABLE ")
                    ),
                ));
            }
        }
        if let Some(r) = recorded(w, &d.table)
            .into_iter()
            .find(|r| r.object_type != "index")
        {
            return Err(fail(
                q,
                format!(
                    "{} is a search index on {name}: DROP INDEX {} first",
                    r.name, r.name
                ),
            ));
        }
        steps.push(exec(format!(
            "DROP TABLE IF EXISTS {}",
            main_table(&d.table)
        )));
        steps.push(exec(format!(
            "DELETE FROM {} WHERE tbl = {}",
            crate::mapping::RECORD_TABLE,
            lit(&d.table)
        )));
    }
    Ok(program(steps))
}

/// The table name must not be taken by another table, label or type; `Ok(true)` when it is a
/// declared table that the statement may leave as it is.
fn name_free(
    q: &str,
    w: &World,
    name: &str,
    node: bool,
    if_not_exists: bool,
) -> Result<bool, Error> {
    check_names(q, "table", &[name])?;
    // whatever else has the name by now
    if !node && if_not_exists && joins_several(w.declared, name) {
        return Ok(true);
    }
    if !pairs_of(w, name).is_empty() {
        return Err(fail(
            q,
            format!(
                "{name} is declared already, a relationship type that joins several pairs: DROP \
                 TABLE {name} and declare it again"
            ),
        ));
    }
    if let Some(d) = declared_of(w, name) {
        if d.node == node && d.by_constraint && node {
            return Ok(false);
        }
        if d.node == node && if_not_exists {
            return Ok(true);
        }
        let pairs = if node || d.node {
            ""
        } else {
            ". A type that joins several pairs of labels names them all in one statement, as in \
             CREATE REL TABLE <type>(FROM <label> TO <label>, FROM <label> TO <label>)"
        };
        return Err(fail(
            q,
            format!(
                "{name} is declared already: change it with ALTER TABLE {name} ADD | DROP | \
                 RENAME, or DROP TABLE {name} and declare it again{pairs}"
            ),
        ));
    }
    if table_of(w, name).is_some() {
        return Err(fail(
            q,
            format!(
                "a table named {name} exists and HumemDB did not declare it: a table with a \
                 primary key is in the graph already, so use another name"
            ),
        ));
    }
    if w.mapping
        .nodes
        .iter()
        .any(|n| n.labels.iter().any(|l| eq(l, name)))
        || w.mapping
            .relationships
            .iter()
            .any(|r| eq(&r.rel_type, name))
    {
        return Err(fail(
            q,
            format!(
                "the mapping has a label or a relationship type {name} already: use another name"
            ),
        ));
    }
    Ok(false)
}

fn create_node(
    q: &str,
    w: &World,
    name: &str,
    if_not_exists: bool,
    cols: &[Col],
    key: &[String],
) -> Result<Program, Error> {
    if name_free(q, w, name, true, if_not_exists)? {
        return Ok(program(Vec::new()));
    }
    if key.is_empty() {
        return Err(fail(
            q,
            format!(
                "a node table needs a primary key, as in LadybugDB: add PRIMARY KEY (<column>), \
                 for example CREATE NODE TABLE {name}(id INT64, ..., PRIMARY KEY (id))"
            ),
        ));
    }
    for (i, c) in cols.iter().enumerate() {
        check_names(q, "column", &[&c.name])?;
        if cols[..i].iter().any(|x| eq(&x.name, &c.name)) {
            return Err(fail(q, format!("the column {} is written twice", c.name)));
        }
    }
    for k in key {
        if cols
            .iter()
            .any(|c| eq(&c.name, k) && matches!(c.ty, Ty::List(_)))
        {
            return Err(fail(
                q,
                format!("the key column {k} is a list, which is not a key: use a STRING or INT64"),
            ));
        }
        if !cols.iter().any(|c| eq(&c.name, k)) {
            return Err(fail(
                q,
                format!("the key column {k} is not a column of {name}"),
            ));
        }
    }
    let key: Vec<String> = key
        .iter()
        .map(|k| {
            cols.iter()
                .find(|c| eq(&c.name, k))
                .map_or(k.clone(), |c| c.name.clone())
        })
        .collect();
    if let Some(d) = declared_of(w, name) {
        // a table that constraints made: the declaration completes it
        let mut m = model_of(q, w, d)?;
        for c in cols {
            match m.col(&c.name).map(|x| x.name.clone()) {
                None => m.add_column(c),
                Some(real) => {
                    retype(&mut m, &real, c.ty).map_err(|e| fail(q, e))?;
                    if let Some(d) = &c.default {
                        m.set_default(&real, d);
                    }
                    if c.not_null {
                        m.set_not_null(&real);
                    }
                }
            }
        }
        if m.key != key {
            if !m.made_key() {
                return Err(fail(
                    q,
                    format!(
                        "{name} has the key ({}) already and the statement says ({}): declare it \
                         under another name, copy the rows, and DROP TABLE this one",
                        m.key.join(", "),
                        key.join(", ")
                    ),
                ));
            }
            m.set_key(&key);
        }
        m.open = false;
        return Ok(program(finish(q, w, m)?));
    }
    let mut m = fresh_node(name);
    m.cols.clear();
    m.element = new_element(name, key.clone());
    for c in cols {
        let mut c = c.clone();
        if key.iter().any(|k| eq(k, &c.name)) {
            c.not_null = true;
        }
        m.declare_column(&c);
    }
    m.key = key;
    m.open = false;
    m.exists = false;
    let steps = finish(q, w, m)?;
    Ok(program(steps))
}

/// State the type of a column that exists: untyped, it is typed in the element; typed, it must be
/// the same.
fn retype(m: &mut Model, column: &str, ty: Ty) -> Result<(), String> {
    let have = m.value_type(column);
    retype_from(m, column, have, ty)
}

/// [`retype`], with the type the mapping gives the property: a column that the element casts
/// is checked at the cast.
fn retype_from(m: &mut Model, column: &str, have: ValueType, ty: Ty) -> Result<(), String> {
    if have == ty.value_type() {
        return Ok(());
    }
    if have == ValueType::Any {
        if let Some(p) = m
            .element
            .properties
            .iter_mut()
            .find(|p| eq(&p.column, column))
        {
            p.cast = Some(ty.value_type());
        }
        return Ok(());
    }
    Err(format!(
        "{} has {column} as {have:?} and the statement says {}: nothing is changed. A type is not \
         changed in place: ALTER TABLE {} ADD <new name> {}, copy the values with SET, then \
         ALTER TABLE {} DROP {column}",
        m.name,
        ty.name(),
        m.name,
        ty.name(),
        m.name
    ))
}

#[allow(clippy::too_many_arguments)]
fn create_rel(
    q: &str,
    w: &World,
    name: &str,
    if_not_exists: bool,
    from: &[String],
    to: &[String],
    cols: &[Col],
    multiplicity: Option<&str>,
) -> Result<Program, Error> {
    if name_free(q, w, name, false, if_not_exists)? {
        return Ok(program(Vec::new()));
    }
    // a table of the user's that its keys map by themselves is an end too: the declarations
    // reload on top of that mapping, and its key is a primary key. A table that a mapping
    // declared in code maps in another way is not.
    let base = Mapping::infer(w.catalog).ok().map(|i| i.mapping);
    let inferred = |n: &crate::mapping::NodeSource| {
        base.as_ref().is_some_and(|b| {
            b.nodes
                .iter()
                .any(|x| x.table == n.table && x.key == n.key && x.labels == n.labels)
        })
    };
    let end = |label: &str| -> Result<&crate::mapping::NodeSource, Error> {
        let found: Vec<_> = w
            .mapping
            .nodes
            .iter()
            .filter(|n| n.labels.iter().any(|l| eq(l, label)))
            .collect();
        match found.as_slice() {
            // a table that this module declared has a key that a foreign key may name, and the
            // declarations reload on top of the inferred mapping; another table has neither
            [one] if declared_of(w, &one.table).is_some_and(|d| d.node) || inferred(one) => Ok(one),
            [one] => Err(fail(
                q,
                format!(
                    "the label {label} maps the table {}, which CREATE NODE TABLE did not \
                     declare and its keys do not map by themselves, and a relationship table \
                     ends at declared node tables or at tables mapped by their keys: declare \
                     the node table with CREATE NODE TABLE",
                    one.table
                ),
            )),
            [] => Err(fail(
                q,
                format!(
                    "the node label {label} has no table, and a relationship ends at node \
                     tables: declare it first with CREATE NODE TABLE {label}(<columns>, PRIMARY \
                     KEY (<key>)) (labels now: {})",
                    labels_of(w)
                ),
            )),
            _ => Err(fail(
                q,
                format!(
                    "the label {label} is on several tables, and a relationship ends at one: use a label of one table"
                ),
            )),
        }
    };
    let mut pairs: Vec<(&crate::mapping::NodeSource, &crate::mapping::NodeSource)> = Vec::new();
    for (from, to) in from.iter().zip(to) {
        let (a, b) = (end(from)?, end(to)?);
        if pairs
            .iter()
            .any(|(x, y)| x.table == a.table && y.table == b.table)
        {
            return Err(fail(q, format!("FROM {from} TO {to} is written twice")));
        }
        pairs.push((a, b));
    }
    // the ends that may appear only once: the columns, and the place in a pair
    let once: Vec<(&str, usize)> = match multiplicity {
        Some("MANY_ONE") => vec![("src", 0)],
        Some("ONE_MANY") => vec![("dst", 1)],
        Some(_) => vec![("src", 0), ("dst", 1)],
        None => Vec::new(),
    };
    // a unique index is on one table, so no two pairs may share a label at such an end
    for &(_, end) in &once {
        let mut seen: Vec<&str> = Vec::new();
        for &(a, b) in &pairs {
            let table = if end == 0 { &a.table } else { &b.table };
            if seen.iter().any(|t| eq(t, table)) {
                let rule = multiplicity.unwrap_or_default();
                return Err(fail(
                    q,
                    format!(
                        "{rule} is not built for {name}, whose pairs share the label {table} \
                         {}: each pair is a table of its own, and no unique index covers two \
                         tables, so declare a relationship type for each pair, or leave {rule} out",
                        if end == 0 { "after FROM" } else { "after TO" }
                    ),
                ));
            }
            seen.push(table);
        }
    }
    for (i, c) in cols.iter().enumerate() {
        check_names(q, "column", &[&c.name])?;
        if c.name == "src"
            || c.name == "dst"
            || c.name.starts_with("src_")
            || c.name.starts_with("dst_")
        {
            return Err(fail(
                q,
                format!(
                    "the property name {} is not allowed on a relationship table: src and dst \
                     name its two ends",
                    c.name
                ),
            ));
        }
        if cols[..i].iter().any(|x| eq(&x.name, &c.name)) {
            return Err(fail(q, format!("the column {} is written twice", c.name)));
        }
    }
    // one table for each pair; where there are several, each is named for its type and ends
    let mut tables: Vec<String> = Vec::new();
    for (a, b) in &pairs {
        if pairs.len() == 1 {
            tables.push(name.to_owned());
            continue;
        }
        let table = format!("{name}_{}_{}", a.table, b.table);
        let label = w
            .mapping
            .nodes
            .iter()
            .any(|n| n.labels.iter().any(|l| eq(l, &table)));
        let rel_type = w
            .mapping
            .relationships
            .iter()
            .any(|r| eq(&r.rel_type, &table));
        if label
            || rel_type
            || table_of(w, &table).is_some()
            || tables.iter().any(|t| eq(t, &table))
        {
            return Err(fail(
                q,
                format!(
                    "the pair FROM {} TO {} of {name} needs a table named {table}, and that name \
                     is taken: use another name for the type",
                    a.table, b.table
                ),
            ));
        }
        tables.push(table);
    }
    let mut steps = Vec::new();
    // queries read a table without `main.`, so a temp table of the name would take its place
    for table in tables.iter().filter(|_| pairs.len() > 1) {
        steps.push(check(format!(
            "SELECT 'HumemDB.Unsupported.{FEATURE}' AS code, {} AS message FROM temp.sqlite_schema \
             WHERE type IN ('table', 'view') AND name = {} COLLATE NOCASE",
            lit(&format!(
                "temp.{table} exists, and would be read in place of the table of a pair: drop \
                 it first, or use another name for the type"
            )),
            lit(table),
        )));
    }
    for (&(a, b), table) in pairs.iter().zip(tables) {
        let mut m = Model {
            name: table.clone(),
            node: false,
            exists: false,
            cols: vec![MCol {
                name: MADE_KEY.into(),
                decl: "INTEGER".into(),
                not_null: false,
                default: None,
            }],
            key: vec![MADE_KEY.into()],
            element: new_element(&table, vec![MADE_KEY.into()]),
            open: false,
            alters: Vec::new(),
            added_now: None,
            remake: None,
            rekey: false,
        };
        let mut ends = Vec::new();
        for (node, prefix) in [(a, "src"), (b, "dst")] {
            let target = table_of(w, &node.table)
                .ok_or_else(|| fail(q, format!("the table {} of the label is gone", node.table)))?;
            let mut own = Vec::new();
            for k in &node.key {
                let column = if node.key.len() == 1 {
                    prefix.to_owned()
                } else {
                    format!("{prefix}_{k}")
                };
                let decl = target
                    .columns
                    .iter()
                    .find(|c| &c.name == k)
                    .map_or(String::new(), |c| c.declared_type.clone());
                m.cols.push(MCol {
                    name: column.clone(),
                    decl,
                    not_null: true,
                    default: None,
                });
                own.push(column);
            }
            ends.push(EndRef {
                key: own,
                table: node.table.clone(),
                referenced: node.key.clone(),
            });
        }
        let mut ends = ends.into_iter();
        m.element.rel_type = (pairs.len() > 1).then(|| name.to_owned());
        m.element.source = ends.next();
        m.element.destination = ends.next();
        for c in cols {
            m.declare_column(c);
        }
        let ends: Vec<Vec<String>> = [&m.element.source, &m.element.destination]
            .into_iter()
            .flatten()
            .map(|e| e.key.clone())
            .collect();
        steps.extend(finish(q, w, m)?);
        // the traversal indexes of #510, both ways, each with both ends: the identity of an edge
        // leads neither end
        for (i, near) in ends.iter().enumerate() {
            let columns = both_ends(near, &ends[1 - i]);
            let t = Traversal {
                table: table.clone(),
                columns,
                rel_types: vec![name.to_owned()],
            };
            steps.push(exec(t.record_sql()));
            steps.push(exec(t.create_sql()));
        }
        if let Some(rule) = multiplicity {
            for &(end, at) in &once {
                let node = if at == 0 { a } else { b };
                // the foreign key compares as the key that it names does, and so must the index
                let on: Vec<String> = ends[at]
                    .iter()
                    .zip(&node.key)
                    .map(|(column, key)| {
                        let collation = match w.mapping.collation(&node.table, key) {
                            Collation::NoCase => " COLLATE NOCASE".to_owned(),
                            Collation::RTrim => " COLLATE RTRIM".to_owned(),
                            Collation::Other(other) => format!(" COLLATE {}", quote(&other)),
                            Collation::Binary | Collation::Unknown => String::new(),
                        };
                        format!("+{}{collation}", quote(column))
                    })
                    .collect();
                steps.extend(rule_index(name, &table, rule, end, &ends[at], &on));
            }
        }
    }
    Ok(program(steps))
}

/// The unique index that lets an end of a relationship table appear once, and its record. The
/// `+` makes it an index on expressions, so that SQLite names the index, and with it the rule and
/// the end, in the error of a write that breaks it. `DROP CONSTRAINT` drops it.
fn rule_index(
    ty: &str,
    table: &str,
    rule: &str,
    end: &str,
    columns: &[String],
    on: &[String],
) -> [Step; 2] {
    let name = format!("humemdb_{table}_{rule}_{end}");
    let sql = format!(
        "CREATE UNIQUE INDEX main.{} ON {} ({})",
        quote(&name),
        quote(table),
        on.join(", ")
    );
    [
        exec(sql.clone()),
        exec(format!(
            "INSERT INTO {} (name, kind, entity, tbl, columns, similarity, dimensions, \
             tokenizer, type, object, sql) VALUES ({}, {}, {}, {}, {}, NULL, NULL, NULL, \
             'index', {}, {})",
            crate::mapping::RECORD_TABLE,
            lit(&name),
            lit(RULE_KIND),
            lit(ty),
            lit(table),
            lit(&crate::mapping::json_strings(columns)),
            lit(&name),
            lit(&sql),
        )),
    ]
}

// ---- constraints -----------------------------------------------------------------------------

fn statement_text(q: &str) -> String {
    q.trim().trim_end_matches(';').trim().to_owned()
}

fn constraint(q: &str, s: &Schema, w: &World) -> Result<Program, Error> {
    schema::refuse_our_name(q, s)?;
    match &s.target {
        SchemaTarget::RelationshipType(t) => rel_constraint(q, s, w, &t.text),
        SchemaTarget::Label(l) => node_constraint(q, s, w, &l.text),
    }
}

fn rel_constraint(q: &str, s: &Schema, w: &World, ty: &str) -> Result<Program, Error> {
    let rels: Vec<_> = w
        .mapping
        .relationships
        .iter()
        .filter(|r| r.rel_type == ty)
        .collect();
    let property = s
        .properties
        .first()
        .map_or("<property>", |p| p.text.as_str());
    if rels.is_empty() {
        let kind = match (&s.kind, s.type_name.as_deref().and_then(Ty::from_cypher)) {
            (SchemaKind::Type, Some(t)) => t.name().to_owned(),
            _ => "<type>".to_owned(),
        };
        return Err(fail(
            q,
            format!(
                "Refused: `{}`. The relationship type {ty} has no declaration, and a constraint \
                 cannot name the node tables at its two ends. Declare it with them: `CREATE REL \
                 TABLE {ty}(FROM <source label> TO <target label>, {property} {kind});` I cannot \
                 tell from this statement alone: the two node labels and the relationship's \
                 other properties. Node labels now: {}. Then run the constraint again if you \
                 still want it.",
                statement_text(q),
                labels_of(w)
            ),
        ));
    }
    if s.kind == SchemaKind::Type
        && let Some(want) = s.type_name.as_deref().and_then(Ty::from_cypher)
    {
        let ok = rels.iter().all(|r| {
            r.properties
                .iter()
                .find(|p| p.name == property)
                .is_some_and(|p| p.value_type == want.value_type())
        });
        if ok {
            return Ok(program(Vec::new()));
        }
        return Err(fail(
            q,
            format!(
                "the relationship type {ty} has no property {property} of the type {}: nothing is \
                 changed. Add it with ALTER TABLE {ty} ADD {property} {}",
                want.name(),
                want.name()
            ),
        ));
    }
    Err(fail(
        q,
        format!(
            "a constraint on the relationship type {ty} is not built: the properties of a \
             relationship are declared in CREATE REL TABLE {ty}(FROM ... TO ..., <property> \
             <type>), and ALTER TABLE {ty} ADD <property> <type> adds one"
        ),
    ))
}

fn node_constraint(q: &str, s: &Schema, w: &World, label: &str) -> Result<Program, Error> {
    let nodes: Vec<_> = w
        .mapping
        .nodes
        .iter()
        .filter(|n| n.labels.iter().any(|l| l == label))
        .collect();
    let props: Vec<String> = s.properties.iter().map(|p| p.text.clone()).collect();
    if props.is_empty() {
        return Err(fail(q, "the constraint names no property".into()));
    }
    if matches!(s.kind, SchemaKind::NotNull | SchemaKind::Type) && props.len() != 1 {
        return Err(fail(
            q,
            "a NOT NULL or type constraint takes one property: write one constraint per property"
                .into(),
        ));
    }
    let ty = match (&s.kind, &s.type_name) {
        (SchemaKind::Type, Some(n)) => Some(Ty::from_cypher(n).ok_or_else(|| {
            fail(
                q,
                format!(
                    "the type {n} is not built: use INTEGER, FLOAT, STRING, BOOLEAN, DATE, LOCAL \
                     DATETIME, or ZONED DATETIME (a list is declared with CREATE NODE TABLE or ALTER TABLE \
                     ADD, as STRING[], and a map is a STRING of JSON)"
                ),
            )
        })?),
        _ => None,
    };
    let mut m = match nodes.as_slice() {
        [] => {
            check_names(q, "label", &[label])?;
            if table_of(w, label).is_some() {
                return Err(fail(
                    q,
                    format!(
                        "a table named {label} exists and is not mapped to the label {label}: \
                         a label is a table's name as written, so use that, or a name that no table has"
                    ),
                ));
            }
            if !pairs_of(w, label).is_empty() {
                return Err(fail(
                    q,
                    format!(
                        "the mapping has a label or a relationship type {label} already: use \
                         another name"
                    ),
                ));
            }
            fresh_node(label)
        }
        [one] => match declared_of(w, &one.table) {
            Some(d) if d.node => model_of(q, w, d)?,
            _ => {
                return user_node_constraint(q, s, w, label, one, &props, ty);
            }
        },
        _ => {
            return Err(fail(
                q,
                format!(
                    "the label {label} is on several tables: a constraint holds for one table, so use the key in SQL"
                ),
            ));
        }
    };
    // every property goes through the mapping in use: a property that a graph renames
    // (`PROPERTIES (email AS handle)`) is the column its mapping says, not the column of the same
    // name. A property that the mapping lacks is added when the table is open (made by
    // constraints), and refused otherwise.
    let node = match nodes.as_slice() {
        [one] => Some(*one),
        _ => None,
    };
    let mapped = |p: &str| {
        node.and_then(|n| n.properties.iter().find(|x| x.name == p))
            .map(|x| x.column.clone())
    };
    let mut real: Vec<String> = Vec::new();
    // the properties this constraint makes as columns with no type (a key or a uniqueness
    // constraint says none)
    let mut untyped: Vec<&String> = Vec::new();
    for p in &props {
        if let Some(column) = mapped(p) {
            let Some(c) = m.col(&column) else {
                return Err(fail(
                    q,
                    format!(
                        "the property {p} of {label} maps the column {column}, which the table \
                         {} does not have: restore the column",
                        m.name
                    ),
                ));
            };
            real.push(c.name.clone());
            continue;
        }
        // the mapping lacks the property; a column of that name is another property's
        if !m.open || (node.is_some() && m.col(p).is_some()) {
            let known = node.map_or(String::new(), |n| {
                n.properties
                    .iter()
                    .map(|x| x.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            });
            let fix = if m.col(p).is_some() {
                format!(
                    "the column {p} exists but is not a property (a column added in SQL is \
                     none): copy its values to another table, ALTER TABLE {label} DROP {p}, and \
                     add it again with ALTER TABLE {label} ADD {p} <type>"
                )
            } else {
                format!(
                    "add it first with ALTER TABLE {label} ADD {p} {}",
                    ty.map_or("<type>", Ty::name)
                )
            };
            return Err(fail(
                q,
                format!(
                    "{label} has no property {p} in its mapping (properties now: {known}): {fix}"
                ),
            ));
        }
        if m.col(p).is_none() {
            guard_name(&m, p).map_err(|e| fail(q, e))?;
            match ty {
                Some(t) => m.add_column(&Col {
                    name: p.clone(),
                    ty: t,
                    default: None,
                    not_null: false,
                }),
                None => {
                    m.add_untyped(p);
                    untyped.push(p);
                }
            }
        }
        real.push(m.col(p).map_or(p.clone(), |c| c.name.clone()));
    }
    if matches!(s.kind, SchemaKind::Key | SchemaKind::Unique)
        && let Some(c) = real
            .iter()
            .find(|c| matches!(m.value_type(c), ValueType::List(_)))
    {
        return Err(fail(
            q,
            format!("{label}.{c} is a list, which is not a key: constrain a STRING or INT64"),
        ));
    }
    let mut unique: Option<Vec<String>> = None;
    match s.kind {
        SchemaKind::Key => {
            if m.key.len() == real.len() && m.key.iter().all(|k| real.iter().any(|r| eq(r, k))) {
                // the key already
            } else if m.made_key() && m.open {
                m.set_key(&real);
            } else {
                // a node key holds no NULL: the columns are NOT NULL as well as unique
                for r in &real {
                    m.set_not_null(r);
                }
                unique = Some(real.clone());
            }
        }
        SchemaKind::Unique => unique = Some(real.clone()),
        SchemaKind::NotNull => m.set_not_null(&real[0]),
        SchemaKind::Type => {
            let want = ty.expect("a type constraint has its type");
            // a property that the mapping has is checked at the type the mapping gives it
            // (a CAST in the element), not at the type of the column
            let have = node
                .and_then(|n| n.properties.iter().find(|x| x.name == props[0]))
                .map_or_else(|| m.value_type(&real[0]), |x| x.value_type);
            retype_from(&mut m, &real[0], have, want).map_err(|e| fail(q, e))?;
        }
        _ => unreachable!("compile passes four kinds"),
    }
    let table = m.name.clone();
    let mut steps = finish(q, w, m)?;
    for p in untyped {
        let (p, label) = (ident(p), ident(label));
        steps.push(Step::Notice {
            sql: format!(
                "SELECT {}",
                lit(&format!(
                    "the property {p} of {label} has no type: the constraint made its column \
                     without one, so nothing checks its values; give it one with CREATE \
                     CONSTRAINT FOR (n:{label}) REQUIRE n.{p} IS :: <TYPE> (INTEGER, FLOAT, \
                     STRING, BOOLEAN, DATE, LOCAL DATETIME, or ZONED DATETIME)"
                ))
            ),
        });
    }
    if let Some(cols) = unique {
        steps.extend(schema::unique_steps(
            s.name.as_ref().map(|n| n.text.as_str()),
            label,
            &table,
            &cols,
            w.mapping,
        ));
    }
    Ok(program(steps))
}

fn not_null(w: &World, node: &crate::mapping::NodeSource, column: &str) -> bool {
    w.mapping
        .tables
        .get(&node.table)
        .and_then(|f| f.columns.iter().find(|c| c.name == column))
        .is_some_and(|c| c.not_null)
        || node.key.iter().any(|k| k == column)
}

/// A constraint on a label whose table the user made, which inference or a mapping in code maps.
fn user_node_constraint(
    q: &str,
    s: &Schema,
    w: &World,
    label: &str,
    node: &crate::mapping::NodeSource,
    props: &[String],
    ty: Option<Ty>,
) -> Result<Program, Error> {
    let columns: Option<Vec<String>> = props
        .iter()
        .map(|p| {
            node.properties
                .iter()
                .find(|x| &x.name == p)
                .map(|x| x.column.clone())
        })
        .collect();
    let Some(columns) = columns else {
        return Err(fail(
            q,
            format!(
                "{label} has no property {}: its table {} is yours, so add the column in SQL \
                 (ALTER TABLE {} ADD COLUMN ...)",
                props.join(", "),
                node.table,
                node.table
            ),
        ));
    };
    match s.kind {
        SchemaKind::Key | SchemaKind::Unique => {
            if s.kind == SchemaKind::Key && node.key == columns {
                return Ok(program(Vec::new()));
            }
            if s.kind == SchemaKind::Key
                && let Some(c) = columns.iter().find(|c| !not_null(w, node, c))
            {
                return Err(fail(
                    q,
                    format!(
                        "{label}.{c} may hold NULL, and a node key holds none, and SQLite cannot \
                         add NOT NULL to a column: the table {} is yours, so make a table with \
                         the column NOT NULL, copy the rows with INSERT ... SELECT, and drop this \
                         one (or use IS UNIQUE, which allows NULL)",
                        node.table
                    ),
                ));
            }
            Ok(program(schema::unique_steps(
                s.name.as_ref().map(|n| n.text.as_str()),
                label,
                &node.table,
                &columns,
                w.mapping,
            )))
        }
        SchemaKind::Type => {
            let want = ty.expect("a type constraint has its type");
            let have = node
                .properties
                .iter()
                .find(|x| x.name == props[0])
                .map(|x| x.value_type);
            if have == Some(want.value_type()) {
                return Ok(program(Vec::new()));
            }
            Err(fail(
                q,
                format!(
                    "{label}.{} is {have:?} in the mapping and the constraint says {}: nothing is \
                     changed. The table is yours, and the type of a property follows the SQL type \
                     of its column: change the constraint",
                    props[0],
                    want.name()
                ),
            ))
        }
        SchemaKind::NotNull => {
            if not_null(w, node, &columns[0]) {
                return Ok(program(Vec::new()));
            }
            Err(fail(
                q,
                format!(
                    "{label}.{} may hold NULL and SQLite cannot add NOT NULL to a column: the \
                     table {} is yours, so make a table with the column NOT NULL, copy the rows \
                     with INSERT ... SELECT, and drop this one",
                    props[0], node.table
                ),
            ))
        }
        _ => unreachable!("compile passes four kinds"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_table_parses_with_both_key_forms() {
        let a =
            parse("CREATE NODE TABLE person(id INT64, name STRING DEFAULT 'x', PRIMARY KEY (id));")
                .unwrap();
        let b = parse("create node table if not exists person(id SERIAL PRIMARY KEY, name STRING)")
            .unwrap();
        let Command::CreateNode { key, cols, .. } = a else {
            panic!()
        };
        assert_eq!(key, ["id"]);
        assert_eq!(cols[1].default.as_deref(), Some("'x'"));
        let Command::CreateNode {
            key, if_not_exists, ..
        } = b
        else {
            panic!()
        };
        assert_eq!((key, if_not_exists), (vec!["id".to_owned()], true));
    }

    #[test]
    fn a_relationship_table_names_its_ends_and_refuses_what_it_does_not_build() {
        let c = parse("CREATE REL TABLE knows(FROM person TO person, since DATE)").unwrap();
        assert!(matches!(c, Command::CreateRel { .. }));
        let c = parse("CREATE REL TABLE r(FROM a TO b, FROM c TO d)").unwrap();
        let Command::CreateRel { from, to, .. } = c else {
            panic!()
        };
        assert_eq!(
            (from, to),
            (vec!["a".into(), "c".into()], vec!["b".into(), "d".into()])
        );
        let e = parse("CREATE REL TABLE r(FROM a TO b, MANY_ONE, ONE_ONE)").unwrap_err();
        assert!(e.contains("one multiplicity"), "{e}");
        let e = parse("CREATE NODE TABLE p(id UUID, PRIMARY KEY (id))").unwrap_err();
        assert!(e.contains("INT64"), "{e}");
        let e = parse("CREATE NODE TABLE p(tags DATE[], id INT64, PRIMARY KEY (id))").unwrap_err();
        assert!(e.contains("not built"), "{e}");
    }

    #[test]
    fn the_routes() {
        assert_eq!(
            route("CREATE NODE TABLE p(id INT64, PRIMARY KEY (id))"),
            Some(Route::Create)
        );
        assert_eq!(
            route("ALTER TABLE p ADD x INT64"),
            Some(Route::OnTable("p".into()))
        );
        assert_eq!(
            route("DROP TABLE IF EXISTS p"),
            Some(Route::OnTable("p".into()))
        );
        assert_eq!(route("CREATE TABLE p(x)"), None);
        assert_eq!(route("MATCH (n) RETURN n"), None);
    }
}
