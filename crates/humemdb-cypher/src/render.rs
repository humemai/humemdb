//! Plan to SQL text, one dialect at a time. Identifiers go through one function, [`quote`].

use std::collections::BTreeSet;

use crate::functions;
use crate::mapping::{Collation, Similarity};
use crate::plan::{
    KeyTable, Plan, REACH, SExpr, SearchMethod, SearchPlan, Selection, SqlAgg, SqlFn, SqlOp,
};
use crate::syntax::ast::Length;

/// The SQL dialect to render.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dialect {
    /// SQLite 3.44 or later, with its JSON functions and the functions of [`crate::functions`]
    /// registered.
    #[default]
    Sqlite,
    /// DuckDB over the analytical copy (#49): the SQL of `Sqlite` where the two mean the same, a
    /// join with no condition written `CROSS JOIN` (DuckDB has no bare `JOIN`), and nothing that
    /// only SQLite's dynamic types need: it is rendered from a plan that reads each column as
    /// the copy holds it ([`crate::plan::plan_for_copy`]). Reads only.
    DuckDb,
}

/// The characters that Neo4j's `trim()`, `ltrim()`, and `rtrim()` remove, Java's
/// `Character.isWhitespace`: tab to carriage return, the file to unit separators, and Unicode's
/// space, line, and paragraph separators but the non-breaking spaces U+00A0, U+2007, and U+202F.
const WHITESPACE: &str = "char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8200, 8201, 8202, 8232, 8233, 8287, 12288)";

/// The column of an exact comparison and its own collation, when that is `NOCASE` or `RTRIM`:
/// each is built into SQLite and equates every pair of strings that `BINARY` does, and more.
fn coarse(e: &SExpr) -> Option<(&SExpr, &'static str)> {
    match e {
        SExpr::Exact(column, Collation::NoCase) => Some((column, "NOCASE")),
        SExpr::Exact(column, Collation::RTrim) => Some((column, "RTRIM")),
        _ => None,
    }
}

/// The one quoting function for identifiers: double quotes, a double quote inside doubled.
pub fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn string(s: &str) -> String {
    let quoted = |s: &str| format!("'{}'", s.replace('\'', "''"));
    // SQLite ends a literal at a NUL character: the parts are joined around `char(0)`
    if s.contains('\0') {
        let parts: Vec<String> = s.split('\0').map(quoted).collect();
        return format!("({})", parts.join(" || char(0) || "));
    }
    quoted(s)
}

/// The SQL of a plan whose top is a projection, or a relation (rendered as `SELECT *`).
pub fn render(plan: &Plan, dialect: Dialect) -> String {
    Renderer { dialect }.select(plan)
}

/// The SQL of a probe: one row, the number of rows that its filter selects, counted up to
/// `at_most + 1`.
pub fn probe(p: &crate::plan::Probe, at_most: i64, dialect: Dialect) -> String {
    let r = Renderer { dialect };
    format!(
        "SELECT count(*) FROM (SELECT 1 FROM {} AS {} WHERE ({}) LIMIT {})",
        quote(&p.node),
        quote(&p.alias),
        r.expr(&p.filter),
        at_most.saturating_add(1)
    )
}

struct Renderer {
    dialect: Dialect,
}

impl Renderer {
    fn select(&self, p: &Plan) -> String {
        match p {
            Plan::With { rows, body } => {
                let rows: Vec<String> = rows
                    .iter()
                    .map(|(n, p)| format!("{} AS MATERIALIZED ({})", quote(n), self.select(p)))
                    .collect();
                format!("WITH {} {}", rows.join(", "), self.select(body))
            }
            Plan::Union { inputs, distinct } => self.union(inputs, distinct.as_deref()),
            Plan::Limit { input, skip, limit } => {
                let (core, keys) = match input.as_ref() {
                    Plan::Sort { input, keys } => (input.as_ref(), keys.as_slice()),
                    other => (other, &[][..]),
                };
                self.block(core, keys, skip.as_ref(), limit.as_ref())
            }
            Plan::Sort { input, keys } => self.block(input, keys, None, None),
            Plan::Project { .. } | Plan::Aggregate { .. } => self.block(p, &[], None, None),
            other => {
                let mut w = Vec::new();
                let f = self.from(other, &mut w);
                format!("SELECT *{}", self.tail(&f, &w))
            }
        }
    }

    /// `a UNION ALL b`, or `a UNION b`. A column of JSON text of any value writes an integer and
    /// an equal real, and a null and no value, in two ways: with one, the rows of `UNION ALL` are
    /// grouped by the value instead, as `DISTINCT` compares it.
    fn union(&self, inputs: &[Plan], distinct: Option<&[bool]>) -> String {
        let json = distinct.is_some_and(|d| d.contains(&true));
        let how = if distinct.is_some() && !json {
            " UNION "
        } else {
            " UNION ALL "
        };
        let parts: Vec<String> = inputs
            .iter()
            .map(|i| match i {
                // a part with its own ORDER BY or LIMIT keeps them inside a table of its own
                Plan::Sort { .. } | Plan::Limit { .. } => {
                    format!("SELECT * FROM ({}) AS {}", self.select(i), quote("p"))
                }
                _ => self.select(i),
            })
            .collect();
        let all = parts.join(how);
        let (true, Some(distinct)) = (json, distinct) else {
            return all;
        };
        let names = inputs
            .first()
            .and_then(crate::prune::top_names)
            .expect("a part of a UNION is a projection");
        let keys: Vec<String> = names
            .iter()
            .zip(distinct)
            .map(|(name, json)| {
                let c = quote(name);
                if *json {
                    format!(
                        "CASE WHEN json_valid({c}) THEN CASE json_type({c}) WHEN 'integer' THEN {c} ->> '$' WHEN 'real' THEN {c} ->> '$' WHEN 'null' THEN NULL ELSE {c} END ELSE {c} END"
                    )
                } else {
                    c
                }
            })
            .collect();
        format!(
            "SELECT * FROM ({all}) AS {} GROUP BY {}",
            quote("u"),
            keys.join(", ")
        )
    }

    fn tail(&self, from: &str, wheres: &[String]) -> String {
        let mut s = String::new();
        if !from.is_empty() {
            s.push_str(" FROM ");
            s.push_str(from);
        }
        if !wheres.is_empty() {
            s.push_str(" WHERE ");
            s.push_str(&wheres.join(" AND "));
        }
        s
    }

    fn block(
        &self,
        p: &Plan,
        keys: &[(SExpr, bool)],
        skip: Option<&SExpr>,
        limit: Option<&SExpr>,
    ) -> String {
        let (input, items, group_by, distinct) = match p {
            Plan::Project {
                input,
                items,
                distinct,
            } => (input.as_ref(), items, &[][..], *distinct),
            Plan::Aggregate {
                input,
                items,
                group_by,
                distinct,
            } => (input.as_ref(), items, group_by.as_slice(), *distinct),
            other => {
                return format!("SELECT * FROM ({}) AS {}", self.select(other), quote("s"));
            }
        };
        if group_by.is_empty()
            && !distinct
            && keys.is_empty()
            && skip.is_none()
            && limit.is_none()
            && let Some(s) = self.count_over_union(input, items)
        {
            return s;
        }
        let grouped = match p {
            Plan::Project { distinct: true, .. } if !keys.is_empty() => {
                self.distinct_as_group(items, keys)
            }
            _ => None,
        };
        let mut w = Vec::new();
        let f = self.from(input, &mut w);
        let mut s = String::from("SELECT ");
        if distinct && grouped.is_none() {
            s.push_str("DISTINCT ");
        }
        if items.is_empty() {
            s.push('1');
        } else {
            let list: Vec<String> = items
                .iter()
                .map(|(e, n)| format!("{} AS {}", self.expr(e), quote(n)))
                .collect();
            s.push_str(&list.join(", "));
        }
        s.push_str(&self.tail(&f, &w));
        if !group_by.is_empty() {
            let g: Vec<String> = group_by.iter().map(|e| self.key(e)).collect();
            s.push_str(" GROUP BY ");
            s.push_str(&g.join(", "));
        }
        if let Some((group, order)) = grouped {
            s.push_str(" GROUP BY ");
            s.push_str(&group.join(", "));
            s.push_str(" ORDER BY ");
            s.push_str(&order.join(", "));
        } else if !keys.is_empty() {
            let k: Vec<String> = keys
                .iter()
                .map(|(e, desc)| match self.dialect {
                    // Cypher sorts null last in ascending order and first in descending order
                    Dialect::Sqlite | Dialect::DuckDb if *desc => {
                        format!("{} DESC NULLS FIRST", self.key(e))
                    }
                    Dialect::Sqlite | Dialect::DuckDb => format!("{} ASC NULLS LAST", self.key(e)),
                })
                .collect();
            s.push_str(" ORDER BY ");
            s.push_str(&k.join(", "));
        }
        match (limit, skip) {
            (None, None) => {}
            (Some(l), None) => s.push_str(&format!(" LIMIT {}", self.expr(l))),
            (l, Some(o)) => s.push_str(&format!(
                " LIMIT {} OFFSET {}",
                l.map_or("-1".into(), |l| self.expr(l)),
                self.expr(o)
            )),
        }
        s
    }

    /// `DISTINCT` under `ORDER BY` as a `GROUP BY` of the same terms as the `ORDER BY`: each
    /// sort key after a test for null, so that nulls go where Cypher puts them, then the other
    /// columns. Grouping by every column keeps the rows of `DISTINCT`, and one sort serves both.
    /// SQLite turns `SELECT DISTINCT x ... ORDER BY x` into such a `GROUP BY` itself, but not
    /// under `NULLS LAST`: then it keeps the rows in a temporary B-tree and sorts them again.
    /// `None` when a key is not a column of the projection, or when a column is a literal,
    /// which `GROUP BY` would read as a column number.
    fn distinct_as_group(
        &self,
        items: &[(SExpr, String)],
        keys: &[(SExpr, bool)],
    ) -> Option<(Vec<String>, Vec<String>)> {
        let literal = |e: &SExpr| {
            matches!(
                e,
                SExpr::Null
                    | SExpr::Int(_)
                    | SExpr::Float(_)
                    | SExpr::Str(_)
                    | SExpr::Bool(_)
                    | SExpr::Neg(_)
            )
        };
        if items.iter().any(|(e, _)| literal(e)) {
            return None;
        }
        let mut used = vec![false; items.len()];
        let (mut group, mut order) = (Vec::new(), Vec::new());
        for (k, desc) in keys {
            let i = items.iter().position(|(e, n)| match k {
                SExpr::Out(o) => o == n,
                k => k == e,
            })?;
            if used[i] {
                // a key sorted on already decides nothing more
                continue;
            }
            used[i] = true;
            let e = self.expr(&items[i].0);
            let dir = if *desc { " DESC" } else { "" };
            group.push(format!("({e} IS NULL)"));
            order.push(format!("({e} IS NULL){dir}"));
            order.push(format!("{e}{dir}"));
            group.push(e);
        }
        for (i, (e, _)) in items.iter().enumerate() {
            if !used[i] {
                group.push(self.expr(e));
            }
        }
        Some((group, order))
    }

    /// `count(DISTINCT x)` alone over a `UNION ALL` (the lengths of a variable-length path) as
    /// `count(x)` over a `UNION` of the same branches, the form written by hand: SQLite merges
    /// the sorted branches instead of keeping every row in a temporary B-tree. The same count
    /// when the branches carry `x` and only the columns that the filters fix to one value (an
    /// equality with a parameter or a literal): the filtered rows then differ only in `x`, a
    /// `UNION` keeps each value of `x` once, and `count` leaves out null as `count(DISTINCT)`
    /// does.
    fn count_over_union(&self, input: &Plan, items: &[(SExpr, String)]) -> Option<String> {
        let [(item, name)] = items else {
            return None;
        };
        let SExpr::Agg {
            func: SqlAgg::Count,
            distinct: true,
            arg: Some(arg),
            filter: None,
        } = item
        else {
            return None;
        };
        let SExpr::Column { alias, name: x } = arg.as_ref() else {
            return None;
        };
        let mut preds = Vec::new();
        let mut at = input;
        while let Plan::Filter { input, predicate } = at {
            preds.push(predicate);
            at = input;
        }
        let Plan::Derived { input: u, alias: m } = at else {
            return None;
        };
        let Plan::Union { inputs, .. } = u.as_ref() else {
            return None;
        };
        if m != alias {
            return None;
        }
        let mut fixed = BTreeSet::from([x.as_str()]);
        let mut stack: Vec<&SExpr> = preds.clone();
        while let Some(e) = stack.pop() {
            match e {
                SExpr::Binary(SqlOp::And, a, b) => stack.extend([a.as_ref(), b.as_ref()]),
                SExpr::Binary(SqlOp::Eq, a, b) => {
                    let constant = |e: &SExpr| {
                        matches!(
                            e,
                            SExpr::Param(_) | SExpr::Int(_) | SExpr::Str(_) | SExpr::Float(_)
                        )
                    };
                    let c = match (a.as_ref(), b.as_ref()) {
                        (SExpr::Column { alias: a, name }, v) if a == m && constant(v) => name,
                        (v, SExpr::Column { alias: a, name }) if a == m && constant(v) => name,
                        _ => return None,
                    };
                    fixed.insert(c.as_str());
                }
                _ => return None,
            }
        }
        let carries_only_fixed = inputs.iter().all(|b| match b {
            Plan::Project {
                items,
                distinct: false,
                ..
            } => {
                items.len() == fixed.len() && items.iter().all(|(_, n)| fixed.contains(n.as_str()))
            }
            _ => false,
        });
        if !carries_only_fixed || inputs.len() < 2 {
            return None;
        }
        let branches: Vec<String> = inputs.iter().map(|b| self.select(b)).collect();
        let wheres: Vec<String> = preds.iter().map(|e| self.expr(e)).collect();
        Some(format!(
            "SELECT count({}) AS {} FROM ({}) AS {}{}",
            self.expr(arg),
            quote(name),
            branches.join(" UNION "),
            quote(m),
            if wheres.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", wheres.join(" AND "))
            }
        ))
    }

    /// The keyword of an inner join: DuckDB takes a join with no `ON` only as `CROSS JOIN`.
    fn join(&self, cond: &SExpr) -> &'static str {
        if self.dialect == Dialect::DuckDb && *cond == SExpr::Bool(true) {
            "CROSS JOIN"
        } else {
            "JOIN"
        }
    }

    /// The `FROM` part of a relation; filters are pushed into `wheres`.
    fn from(&self, p: &Plan, wheres: &mut Vec<String>) -> String {
        let on = |e: &SExpr| -> String {
            if *e == SExpr::Bool(true) {
                String::new()
            } else {
                format!(" ON {}", self.expr(e))
            }
        };
        match p {
            Plan::Unit => String::new(),
            Plan::Scan { table, alias } => format!("{} AS {}", quote(table), quote(alias)),
            Plan::Expand {
                input,
                table,
                alias,
                on: cond,
            } => {
                let left = self.from(input, wheres);
                let t = format!("{} AS {}", quote(table), quote(alias));
                if left.is_empty() {
                    if *cond != SExpr::Bool(true) {
                        wheres.push(self.expr(cond));
                    }
                    t
                } else {
                    format!("{left} {} {t}{}", self.join(cond), on(cond))
                }
            }
            Plan::Join {
                left,
                right,
                outer,
                on: cond,
                in_order,
            } => {
                let l = self.from(left, wheres);
                let mut inner = Vec::new();
                let r = self.from(right, &mut inner);
                let r = if inner.is_empty() {
                    r
                } else {
                    format!("(SELECT *{}) AS {}", self.tail(&r, &inner), quote("j"))
                };
                match (l.is_empty(), outer) {
                    (true, true) => format!(
                        "(SELECT 1) AS {} LEFT JOIN {r}{}",
                        quote("unit"),
                        if *cond == SExpr::Bool(true) {
                            " ON 1".to_string()
                        } else {
                            on(cond)
                        }
                    ),
                    (true, false) => {
                        if *cond != SExpr::Bool(true) {
                            wheres.push(self.expr(cond));
                        }
                        r
                    }
                    (false, true) => format!(
                        "{l} LEFT JOIN {r}{}",
                        if *cond == SExpr::Bool(true) {
                            " ON 1".to_string()
                        } else {
                            on(cond)
                        }
                    ),
                    (false, false) => {
                        let join = if *in_order {
                            "CROSS JOIN"
                        } else {
                            self.join(cond)
                        };
                        format!("{l} {join} {r}{}", on(cond))
                    }
                }
            }
            Plan::Unwind { input, list, alias } => {
                let l = self.from(input, wheres);
                let t = format!("json_each({}) AS {}", self.expr(list), quote(alias));
                if l.is_empty() {
                    t
                } else {
                    format!("{l} JOIN {t}")
                }
            }
            Plan::Filter { input, predicate } => {
                let f = self.from(input, wheres);
                let over_union = crate::plan::over_union(input);
                let unions = crate::plan::union_aliases(input);
                wheres.push(self.expr(&crate::plan::for_where(predicate, over_union, &unions)));
                f
            }
            Plan::Derived { input, alias } => {
                format!("({}) AS {}", self.select(input), quote(alias))
            }
            Plan::Search { search, alias } => {
                format!("({}) AS {}", self.search(search), quote(alias))
            }
            Plan::Reach { reach, alias } => {
                format!("({}) AS {}", self.reach(reach), quote(alias))
            }
            Plan::Walk { walk, alias } => {
                format!("({}) AS {}", self.walk(walk), quote(alias))
            }
            other => format!("({}) AS {}", self.select(other), quote("s")),
        }
    }

    /// The paths of a pattern without an upper bound as one recursive statement (see
    /// [`crate::plan::WalkPlan`]). The longest state leaves the queue first, so the queue holds
    /// the branches still to follow of the paths in hand, and not all the paths of one length.
    fn walk(&self, w: &crate::plan::WalkPlan) -> String {
        let m = w.width;
        let list = |prefix: &str| -> Vec<String> {
            (1..=m).map(|j| quote(&format!("{prefix}{j}"))).collect()
        };
        let (starts, keys) = (list("s"), list("k"));
        let (t, d, u) = (quote("t"), quote("d"), quote("u"));
        let cte = quote(&w.cte);
        let state = [
            starts.clone(),
            vec![t.clone()],
            keys.clone(),
            vec![d.clone(), u.clone()],
        ]
        .concat();
        let mut text = format!(
            "WITH RECURSIVE {cte}({}) AS ({}",
            state.join(", "),
            self.select(&w.seed)
        );
        for step in &w.steps {
            text.push_str(" UNION ALL ");
            text.push_str(&self.select(step));
        }
        if !w.steps.is_empty() {
            text.push_str(&format!(" ORDER BY {} DESC", 2 * m + 2));
        }
        let mut out = [starts, keys, vec![d.clone()]].concat();
        if w.used {
            out.push(u);
        }
        // `t` holds one value here: an index by it would give the whole walk to each search
        let t = if w.by_start { format!("+{t}") } else { t };
        format!(
            "{text}) SELECT {} FROM {cte} WHERE {t} = {} AND {d} >= {}",
            out.join(", "),
            w.end,
            w.lo
        )
    }

    /// A breadth-first search as one recursive statement (see [`crate::plan::ReachPlan`]). The
    /// order in which SQLite takes rows from the queue is not defined without an `ORDER BY`, so
    /// the recursive select is ordered by the depth: the rows leave the queue level by level,
    /// the first row of a node, which `UNION` keeps, is on a shortest way, and a `LIMIT 1` over
    /// them stops the search there. `NOT MATERIALIZED` keeps it so: SQLite otherwise builds the
    /// whole table of a search inside a correlated subquery before it reads the first row.
    ///
    /// The depth `d` is text of one width, so that the collation of `UNION` (which finds every
    /// depth equal) applies to it, and `ORDER BY ... COLLATE BINARY` sorts it as a number. `f` is
    /// 0 for a start and `lo` after a step, so that with a lower bound of 1 a start that a cycle
    /// reaches again is kept once more.
    fn reach(&self, r: &crate::plan::ReachPlan) -> String {
        let m = r.width;
        let list = |prefix: &str, n: usize| -> Vec<String> {
            (1..=n).map(|j| format!("{prefix}{j}")).collect()
        };
        let state: Vec<String> = list("s", m)
            .into_iter()
            .chain(["t".to_string()])
            .chain(list("k", m))
            .chain(["d".to_string(), "f".to_string()])
            .collect();
        let q = |c: &str| quote(c);
        let cte = quote(REACH);
        let depth = |n: &str| format!("printf('%012d', {n})");
        let mut text = format!(
            "WITH RECURSIVE {cte}({}) AS NOT MATERIALIZED (SELECT {}.*, {} COLLATE {}, 0 FROM ({}) AS {}",
            state.iter().map(|c| q(c)).collect::<Vec<_>>().join(", "),
            q("z"),
            depth("0"),
            quote(functions::ANY_DEPTH),
            self.select(&r.seed),
            q("z"),
        );
        let at = format!("CAST({cte}.{} AS INTEGER)", q("d"));
        for e in &r.edges {
            let carried: Vec<String> = list("s", m)
                .iter()
                .map(|c| format!("{cte}.{}", q(c)))
                .collect();
            let mut on = vec![format!("{cte}.{} = {}", q("t"), e.from_label)];
            for (j, c) in e.from.iter().enumerate() {
                on.push(format!(
                    "{cte}.{} = {}.{}",
                    q(&format!("k{}", j + 1)),
                    q("e"),
                    q(c)
                ));
            }
            let to: Vec<String> = (0..m)
                .map(|j| {
                    e.to.get(j)
                        .map_or("NULL".to_string(), |c| format!("{}.{}", q("e"), q(c)))
                })
                .collect();
            let mut present: Vec<String> =
                e.to.iter()
                    .map(|c| format!("{}.{} IS NOT NULL", q("e"), q(c)))
                    .collect();
            if r.hi != Length::UNBOUNDED {
                present.push(format!("{at} < {}", r.hi));
            }
            text.push_str(&format!(
                " UNION SELECT {}, {}, {}, {}, {} FROM {cte} JOIN {} AS {} ON {} WHERE {}",
                carried.join(", "),
                e.to_label,
                to.join(", "),
                depth(&format!("{at} + 1")),
                r.lo,
                quote(&e.table),
                q("e"),
                on.join(" AND "),
                present.join(" AND "),
            ));
        }
        text.push_str(&format!(" ORDER BY {} COLLATE BINARY)", 2 * m + 2));
        let ends = format!("{cte}.{} = {} AND {at} >= {}", q("t"), r.end, r.lo);
        let keys: Vec<String> = list("s", m)
            .into_iter()
            .chain(list("k", m))
            .map(|c| format!("{cte}.{}", q(&c)))
            .collect();
        let select = format!(
            "{text} SELECT {}, {at} AS {} FROM {cte} WHERE {ends}",
            keys.join(", "),
            q("d"),
        );
        match &r.stop {
            Some(stop) => format!("{select} AND {} LIMIT 1", self.expr(stop)),
            None => select,
        }
    }

    /// The query vector of a vector search as vec1 takes it: a list is parsed from its JSON, and a
    /// blob of 32-bit floats (a float32 array from Python, #487) is the vector as it is, checked
    /// as a write checks it (whole, finite floats), since the filtered scan has no vec1 to refuse
    /// it. Every search plan builds its query vector here.
    fn query_vector(&self, query: &SExpr) -> String {
        let q = self.expr(query);
        let blob = functions::VECTOR_BLOB;
        format!("{blob}({q}, NULL)")
    }

    /// One search as a `SELECT` of `key` and `score`. A full-text search on a `trigram` table
    /// reads the columns with `LIKE` when the query is shorter than three characters, which the
    /// tokenizer cannot match; the table's own SQL tells whether it is one.
    fn search(&self, s: &SearchPlan) -> String {
        match s {
            SearchPlan::FullText {
                table,
                columns,
                query,
                limit,
                keys,
            } => {
                let t = quote(table);
                let q = self.expr(query);
                let lim = limit.as_ref().map_or("-1".into(), |l| self.expr(l));
                let trigram = format!(
                    "EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = {} AND sql LIKE '%trigram%')",
                    string(table)
                );
                // the words that a short query is read by: a query that is one quoted piece, as
                // `fts_text` makes of one word, by the text inside its quotes (#1007)
                let words = format!(
                    "CASE WHEN length({q}) > 2 AND substr({q}, 1, 1) = '\"' AND substr({q}, -1) = '\"' AND instr(replace(substr({q}, 2, length({q}) - 2), '\"\"', ''), '\"') = 0 THEN replace(substr({q}, 2, length({q}) - 2), '\"\"', '\"') ELSE {q} END"
                );
                // FTS5 parses the query even where it matches nothing, so a short query on a
                // trigram table goes in as one quoted phrase, which matches no row
                let matched = format!(
                    "CASE WHEN length({words}) < 3 AND {trigram} THEN '\"' || replace({words}, '\"', '\"\"') || '\"' ELSE {q} END"
                );
                let pattern = format!(
                    "'%' || replace(replace(replace({words}, '\\', '\\\\'), '%', '\\%'), '_', '\\_') || '%'"
                );
                let like = columns
                    .iter()
                    .map(|c| format!("{t}.{} LIKE {pattern} ESCAPE '\\'", quote(c)))
                    .collect::<Vec<_>>()
                    .join(" OR ");
                // a text key goes through its key table, and an entry whose row is gone is no
                // hit, so it takes no place of the limit
                let (key, from, live) = match keys {
                    None => (format!("{t}.rowid"), t.clone(), String::new()),
                    Some(k) => {
                        let kt = quote(&k.table);
                        (
                            format!("{kt}.\"key\""),
                            format!("{t} JOIN {kt} ON {kt}.\"rid\" = {t}.rowid"),
                            format!(
                                " AND EXISTS (SELECT 1 FROM {n} WHERE {n}.{c} = {kt}.\"key\")",
                                n = quote(&k.node),
                                c = quote(&k.column)
                            ),
                        )
                    }
                };
                format!(
                    "SELECT \"key\", \"score\" FROM (SELECT {key} AS \"key\", -bm25({t}) AS \"score\" FROM {from} WHERE {t} MATCH {matched}{live} ORDER BY bm25({t}), {t}.rowid LIMIT {lim}) UNION ALL SELECT \"key\", \"score\" FROM (SELECT {key} AS \"key\", 0.0 AS \"score\" FROM {from} WHERE length({words}) < 3 AND {trigram} AND ({like}){live} ORDER BY {t}.rowid LIMIT {lim})"
                )
            }
            SearchPlan::Vector {
                table,
                column,
                similarity,
                query,
                k,
                keys,
                selection,
            } => {
                let v = quote("v");
                let qv = self.query_vector(query);
                let c = format!("{v}.{}", quote(column));
                let score = match similarity {
                    Similarity::Cosine => format!("1.0 - vec1_cos_distance({c}, {qv}) / 2.0"),
                    Similarity::Euclidean => {
                        format!("1.0 / (1.0 + vec1_l2_distance({c}, {qv}))")
                    }
                };
                let hits = format!(
                    "{}({qv}, '{{K:' || CAST({} AS INTEGER) || '}}') AS {v}",
                    quote(table),
                    self.expr(k)
                );
                let plain = match keys {
                    None => {
                        format!("SELECT {v}.rowid AS \"key\", {score} AS \"score\" FROM {hits}")
                    }
                    Some(k) => {
                        let kt = quote(&k.table);
                        format!(
                            "SELECT {kt}.\"key\" AS \"key\", \"h\".\"score\" AS \"score\" FROM (SELECT {v}.rowid AS \"rid\", {score} AS \"score\" FROM {hits}) AS \"h\" JOIN {kt} ON {kt}.\"rid\" = \"h\".\"rid\""
                        )
                    }
                };
                match selection {
                    None => plain,
                    Some(sel) if !sel.endpoints_only => {
                        self.filtered_vector(table, similarity, (query, k), keys, sel, None)
                    }
                    // The CTEs are named with the prefix `sqlite_`, which SQLite keeps for itself: no
                    // table can carry it, so a CTE never shadows a table of the mapping.
                    // The `k` nearest rows answer when every one passes the endpoint check: they
                    // are then the `k` nearest of the rows that pass. When one fails, the plan
                    // that checks first runs instead; SQLite skips a branch whose guard is false.
                    Some(sel) => {
                        let (f, node) = (quote(&sel.alias), quote(&sel.node));
                        let passing = format!(
                            "SELECT count(*) FROM \"sqlite_humemdb_hits\" JOIN {node} AS {f} ON {f}.{} = \"sqlite_humemdb_hits\".\"key\" WHERE ({})",
                            quote(&sel.key),
                            self.expr(&sel.filter)
                        );
                        let ok = "(SELECT \"ok\" FROM \"sqlite_humemdb_ok\")";
                        let filtered = self.filtered_vector(
                            table,
                            similarity,
                            (query, k),
                            keys,
                            sel,
                            Some(ok),
                        );
                        format!(
                            "WITH \"sqlite_humemdb_hits\" AS MATERIALIZED ({plain}), \"sqlite_humemdb_ok\" AS (SELECT (SELECT count(*) FROM \"sqlite_humemdb_hits\") = ({passing}) AS \"ok\") SELECT \"key\", \"score\" FROM \"sqlite_humemdb_hits\" WHERE (SELECT \"ok\" FROM \"sqlite_humemdb_ok\") UNION ALL SELECT \"key\", \"score\" FROM ({filtered}) WHERE NOT (SELECT \"ok\" FROM \"sqlite_humemdb_ok\")"
                        )
                    }
                }
            }
        }
    }

    /// A vector search whose rows a filter inside it selects: the `k` nearest of the rows that
    /// pass, as a `SELECT` of `key` and `score`, ordered by the score and then the key.
    fn filtered_vector(
        &self,
        table: &str,
        similarity: &Similarity,
        (query, k): (&SExpr, &SExpr),
        keys: &Option<KeyTable>,
        sel: &Selection,
        skip_when: Option<&str>,
    ) -> String {
        let (f, node, vtab) = (quote(&sel.alias), quote(&sel.node), quote(table));
        let node_key = format!("{f}.{}", quote(&sel.key));
        let filter = self.expr(&sel.filter);
        // `LIMIT 0` makes SQLite skip the whole query
        let limit = match skip_when {
            None => format!("CAST({} AS INTEGER)", self.expr(k)),
            Some(g) => format!(
                "CASE WHEN {g} THEN 0 ELSE CAST({} AS INTEGER) END",
                self.expr(k)
            ),
        };
        let qv = self.query_vector(query);
        // the score is read from the node row, which holds the same blob as the `vec1` table:
        // reading the vector from `vec1` by rowid walks its chunk index, linear in the table (#525)
        let (v, vector) = (quote("v"), format!("{f}.{}", quote(&sel.column)));
        let eligible = crate::schema::vector_valid(&vector, sel.dimensions);
        let score = match similarity {
            Similarity::Cosine => {
                format!("1.0 - vec1_cos_distance({vector}, {qv}) / 2.0")
            }
            Similarity::Euclidean => {
                format!("1.0 / (1.0 + vec1_l2_distance({vector}, {qv}))")
            }
        };
        // a key table maps the key to the rid that the `vec1` table holds
        let join_key = match keys {
            None => String::new(),
            Some(kt) => {
                let ktab = quote(&kt.table);
                format!(" JOIN {ktab} ON {ktab}.\"key\" = {node_key}")
            }
        };
        match sel.method {
            // the rows the filter selects that the `vec1` table holds (a vector of the index's
            // dimensions, as backfill takes them), scored from their own row
            SearchMethod::Scan => format!(
                "SELECT {node_key} AS \"key\", {score} AS \"score\" FROM {node} AS {f}{join_key} WHERE ({filter}) AND {eligible} ORDER BY \"score\" DESC, \"key\" LIMIT {limit}"
            ),
            // every row of the `vec1` table, nearest first, scored from the node row, and the
            // first `k` rows that pass. `CROSS JOIN` keeps the `vec1` table outermost: were the
            // node table read first, its filter or key would have SQLite rank every vector once
            // for each of its rows
            SearchMethod::Index => {
                let every = format!("(SELECT max(1, count(*)) FROM {vtab})");
                format!(
                    "SELECT {node_key} AS \"key\", {score} AS \"score\" FROM (SELECT {v}.rowid AS \"rid\" FROM {vtab}({qv}, '{{K:' || {every} || '}}') AS {v}) AS \"h\" {join}CROSS JOIN {node} AS {f} ON {on} WHERE ({filter}) ORDER BY \"score\" DESC, {node_key} LIMIT {limit}",
                    join = match keys {
                        None => String::new(),
                        Some(kt) => format!(
                            "CROSS JOIN {ktab} ON {ktab}.\"rid\" = \"h\".\"rid\" ",
                            ktab = quote(&kt.table)
                        ),
                    },
                    on = match keys {
                        None => format!("{node_key} = \"h\".\"rid\""),
                        Some(kt) => format!("{node_key} = {}.\"key\"", quote(&kt.table)),
                    }
                )
            }
        }
    }

    /// A key of `GROUP BY` or `ORDER BY`. SQLite reads an integer literal there, signed or not,
    /// as the position of a result column, where Cypher has a constant key; such a key, and a
    /// boolean, which is written as 1 or 0, go in as an expression.
    fn key(&self, e: &SExpr) -> String {
        fn integer(e: &SExpr) -> bool {
            match e {
                SExpr::Int(_) | SExpr::Bool(_) => true,
                SExpr::Neg(x) => integer(x),
                _ => false,
            }
        }
        if integer(e) {
            format!("CAST({} AS INTEGER)", self.expr(e))
        } else {
            self.expr(e)
        }
    }

    fn list(&self, es: &[SExpr]) -> String {
        es.iter()
            .map(|e| self.expr(e))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn expr(&self, e: &SExpr) -> String {
        match e {
            SExpr::Column { alias, name } => format!("{}.{}", quote(alias), quote(name)),
            SExpr::Exact(x, _) => format!("{} COLLATE BINARY", self.expr(x)),
            SExpr::Collate(x, collation) => {
                let name = match collation {
                    Collation::NoCase => "NOCASE".to_owned(),
                    Collation::RTrim => "RTRIM".to_owned(),
                    Collation::Other(name) => quote(name),
                    Collation::Binary | Collation::Unknown => "BINARY".to_owned(),
                };
                format!("{} COLLATE {name}", self.expr(x))
            }
            SExpr::Out(n) => quote(n),
            SExpr::Null => "NULL".into(),
            SExpr::Int(i) => i.to_string(),
            SExpr::Float(f) if f.is_finite() => format!("{f:?}"),
            SExpr::Float(_) => "NULL".into(),
            SExpr::Str(s) => string(s),
            SExpr::Bool(b) => if *b { "1" } else { "0" }.into(),
            SExpr::Param(i) => format!("?{}", i + 1),
            SExpr::Not(x) => format!("(NOT {})", self.expr(x)),
            SExpr::Neg(x) => format!("(- {})", self.expr(x)),
            // the copy has no indexes of ours to keep off, and DuckDB converts by another rule
            SExpr::Unindexed(x) => match self.dialect {
                Dialect::Sqlite => format!("(+ {})", self.expr(x)),
                Dialect::DuckDb => self.expr(x),
            },
            // SQLite's % casts its operands to integers
            SExpr::Binary(SqlOp::Mod, a, b) => {
                format!("{}({}, {})", functions::MOD, self.expr(a), self.expr(b))
            }
            SExpr::Binary(op, a, b) => {
                if *op == SqlOp::Eq
                    && let Some(s) = self.coarse_eq(a, b)
                {
                    return s;
                }
                let o = match op {
                    SqlOp::And => "AND",
                    SqlOp::Or => "OR",
                    SqlOp::Eq => "=",
                    SqlOp::Ne => "<>",
                    SqlOp::Lt => "<",
                    SqlOp::Le => "<=",
                    SqlOp::Gt => ">",
                    SqlOp::Ge => ">=",
                    SqlOp::Add => "+",
                    SqlOp::Sub => "-",
                    SqlOp::Mul => "*",
                    SqlOp::Div => "/",
                    SqlOp::Mod => unreachable!("rendered as a call above"),
                    SqlOp::Concat => "||",
                };
                format!("({} {o} {})", self.expr(a), self.expr(b))
            }
            SExpr::IsNull(neg, x) => {
                format!(
                    "({} IS {}NULL)",
                    self.expr(x),
                    if *neg { "NOT " } else { "" }
                )
            }
            SExpr::Call(f, args) => self.call(*f, args),
            SExpr::Agg {
                func,
                distinct,
                arg,
                filter,
            } => {
                let name = match func {
                    SqlAgg::Count => "count",
                    SqlAgg::Sum => "sum",
                    SqlAgg::Avg => "avg",
                    SqlAgg::Min => "min",
                    SqlAgg::Max => "max",
                    SqlAgg::JsonArray => "json_group_array",
                };
                let mut s = format!(
                    "{name}({}{})",
                    if *distinct { "DISTINCT " } else { "" },
                    arg.as_ref().map_or("*".into(), |a| self.expr(a))
                );
                if let Some(f) = filter {
                    s.push_str(&format!(" FILTER (WHERE {})", self.expr(f)));
                }
                s
            }
            SExpr::Case {
                subject,
                branches,
                otherwise,
            } => {
                let mut s = String::from("CASE");
                if let Some(x) = subject {
                    s.push(' ');
                    s.push_str(&self.expr(x));
                }
                for (w, t) in branches {
                    s.push_str(&format!(" WHEN {} THEN {}", self.expr(w), self.expr(t)));
                }
                if let Some(o) = otherwise {
                    s.push_str(&format!(" ELSE {}", self.expr(o)));
                }
                s.push_str(" END");
                s
            }
            SExpr::NumberGuard(guard, then) => {
                format!(
                    "CASE WHEN {} THEN {} END",
                    self.expr(guard),
                    self.expr(then)
                )
            }
            SExpr::InList(x, list, None) => self.member(x, |x| {
                format!(
                    "({x} IN (SELECT value FROM json_each({})))",
                    self.expr(list)
                )
            }),
            SExpr::InList(x, list, Some(types)) => self.member(x, |x| {
                format!(
                    "({x} IN (SELECT value FROM json_each({}) WHERE type IN ({types})))",
                    self.expr(list)
                )
            }),
            SExpr::InValues(x, items) => {
                self.member(x, |x| format!("({x} IN ({}))", self.list(items)))
            }
            SExpr::Exists(p) => format!("EXISTS ({})", self.select(p)),
            SExpr::InRows(x, p) => format!("({} IN ({}))", self.expr(x), self.select(p)),
            SExpr::Scalar(p) => format!("({})", self.select(p)),
            SExpr::Comprehension {
                list,
                alias,
                pred,
                item,
            } => {
                let l = self.expr(list);
                let item = self.expr(item);
                let pred = pred
                    .as_ref()
                    .map_or(String::new(), |p| format!(" WHERE {}", self.expr(p)));
                // the FILTER, always true, names the element's table: without it SQLite gives an
                // aggregate that reads only outer columns to the outer query
                format!(
                    "CASE WHEN {l} IS NULL THEN NULL ELSE (SELECT json_group_array({item}) FILTER (WHERE {alias}.type IS NOT NULL) FROM json_each({l}) AS {alias}{pred}) END"
                )
            }
            SExpr::Quant {
                kind,
                list,
                alias,
                pred,
            } => {
                use crate::syntax::ast::QuantKind as Q;
                let l = self.expr(list);
                let p = self.expr(pred);
                let some = |cond: String| {
                    format!("EXISTS (SELECT 1 FROM json_each({l}) AS {alias} WHERE {cond})")
                };
                let yes = some(format!("({p})"));
                let unknown = some(format!("({p}) IS NULL"));
                let no = some(format!("NOT ({p})"));
                let (first, second, last) = match kind {
                    Q::Any => (
                        format!("WHEN {yes} THEN 1"),
                        format!("WHEN {unknown} THEN NULL"),
                        0,
                    ),
                    Q::All => (
                        format!("WHEN {no} THEN 0"),
                        format!("WHEN {unknown} THEN NULL"),
                        1,
                    ),
                    Q::None => (
                        format!("WHEN {yes} THEN 0"),
                        format!("WHEN {unknown} THEN NULL"),
                        1,
                    ),
                    Q::Single => {
                        let many = format!(
                            "(SELECT count(*) FROM json_each({l}) AS {alias} WHERE ({p})) > 1"
                        );
                        let one = format!(
                            "(SELECT count(*) FROM json_each({l}) AS {alias} WHERE ({p})) = 1"
                        );
                        (
                            format!("WHEN {many} THEN 0 WHEN {unknown} THEN NULL"),
                            format!("WHEN {one} THEN 1"),
                            0,
                        )
                    }
                };
                format!("CASE WHEN {l} IS NULL THEN NULL {first} {second} ELSE {last} END")
            }
        }
    }

    /// `x IN ...`. For a column under `NOCASE` or `RTRIM`, first by that collation, which an
    /// index of the column serves and which keeps every exact match, and then exactly.
    fn member(&self, x: &SExpr, test: impl Fn(String) -> String) -> String {
        match coarse(x) {
            // written out, since a derived table passes the column on as BINARY
            Some((column, own)) => format!(
                "({} AND {})",
                test(format!("{} COLLATE {own}", self.expr(column))),
                test(self.expr(x))
            ),
            None => test(self.expr(x)),
        }
    }

    /// `a = b` where one side is a column under `NOCASE` or `RTRIM` compared exactly, and the
    /// other a value: the equality under the column's collation, for its index, as well as the
    /// exact one. Both are null, false, or true together as the exact one is.
    fn coarse_eq(&self, a: &SExpr, b: &SExpr) -> Option<String> {
        let value = |e: &SExpr| {
            matches!(
                e,
                SExpr::Column { .. }
                    | SExpr::Exact(..)
                    | SExpr::Param(_)
                    | SExpr::Int(_)
                    | SExpr::Str(_)
            )
        };
        let ((column, own), other) = match (coarse(a), coarse(b)) {
            (Some(c), _) if value(b) => (c, b),
            (_, Some(c)) if value(a) => (c, a),
            _ => return None,
        };
        let other = match other {
            SExpr::Exact(x, _) => x.as_ref(),
            x => x,
        };
        Some(format!(
            "({} COLLATE {own} = {} AND {} = {})",
            self.expr(column),
            self.expr(other),
            self.expr(a),
            self.expr(b)
        ))
    }

    fn call(&self, f: SqlFn, args: &[SExpr]) -> String {
        let a = |i: usize| self.expr(&args[i]);
        let named = |name: &str| format!("{name}({})", self.list(args));
        match f {
            SqlFn::Lower => named(functions::LOWER),
            SqlFn::Upper => named(functions::UPPER),
            SqlFn::Trim => format!("trim({}, {WHITESPACE})", a(0)),
            SqlFn::LTrim => format!("ltrim({}, {WHITESPACE})", a(0)),
            SqlFn::RTrim => format!("rtrim({}, {WHITESPACE})", a(0)),
            SqlFn::Abs => named("abs"),
            SqlFn::Coalesce => named("coalesce"),
            SqlFn::Length => named("length"),
            SqlFn::CastText => named(functions::TEXT),
            SqlFn::CastInteger => format!("CAST({} AS INTEGER)", a(0)),
            SqlFn::CastReal => format!("CAST({} AS REAL)", a(0)),
            SqlFn::CastBlob => format!("CAST({} AS BLOB)", a(0)),
            // case-sensitive, and no LIKE wildcards
            SqlFn::StartsWith => format!("(substr({0}, 1, length({1})) = {1})", a(0), a(1)),
            SqlFn::EndsWith => format!(
                "(length({0}) >= length({1}) AND substr({0}, length({0}) - length({1}) + 1) = {1})",
                a(0),
                a(1)
            ),
            SqlFn::Contains => format!("(instr({}, {}) > 0)", a(0), a(1)),
            SqlFn::BoolText => format!(
                "CASE WHEN {0} THEN 'true' WHEN NOT {0} THEN 'false' END",
                a(0)
            ),
            SqlFn::JsonArray => named("json_array"),
            SqlFn::JsonObject => named("json_object"),
            SqlFn::Json => named("json"),
            SqlFn::JsonBool => format!(
                "json(CASE WHEN {0} THEN 'true' WHEN NOT {0} THEN 'false' END)",
                a(0)
            ),
            SqlFn::JsonGet => named("json_extract"),
            SqlFn::ProxyNid => format!(
                "(SELECT nid FROM humemdb_open_proxy WHERE tbl = {} AND key = +{})",
                a(0),
                a(1)
            ),
            SqlFn::ProxyKey => format!("(SELECT key FROM humemdb_open_proxy WHERE nid = {})", a(0)),
            SqlFn::JsonQuote => named("json_quote"),
            SqlFn::JsonValid => named("json_valid"),
            SqlFn::JsonSub => format!("({} -> {})", a(0), a(1)),
            SqlFn::JsonType => named("json_type"),
            SqlFn::JsonSet => named("json_set"),
            SqlFn::JsonLength => named("json_array_length"),
            SqlFn::JsonPatch => format!("json_patch({}, {})", a(0), a(1)),
            SqlFn::JsonDropNulls => format!("json_patch('{{}}', {})", a(0)),
            // a double of 2^52 or more is whole already, and CAST truncates towards zero; abs of the
            // smallest integer raises in SQLite, so the test reads the number as a double first (#395)
            SqlFn::Floor => format!(
                "CAST(CASE WHEN abs({0} + 0.0) >= 4503599627370496 OR {0} = CAST({0} AS INTEGER) THEN {0} ELSE CAST({0} AS INTEGER) - ({0} < 0) END AS REAL)",
                a(0)
            ),
            // x - floor(x) is exact below 2^52, so a half is seen as a half
            SqlFn::Round => format!(
                "CAST(CASE WHEN abs({0} + 0.0) >= 4503599627370496 OR {0} = CAST({0} AS INTEGER) THEN {0} ELSE CAST({0} AS INTEGER) - ({0} < 0) + ({0} - (CAST({0} AS INTEGER) - ({0} < 0)) >= 0.5) END AS REAL)",
                a(0)
            ),
            SqlFn::Substr => named("substr"),
            SqlFn::Replace => named("replace"),
            // one row per part, in order; the text gets one delimiter more so the last part ends
            SqlFn::Split => format!(
                "CASE WHEN {0} IS NULL OR {1} IS NULL THEN NULL ELSE (SELECT json_group_array(part) FROM (WITH RECURSIVE parts(i, part, rest) AS (SELECT 0, NULL, {0} || {1} UNION ALL SELECT i + 1, substr(rest, 1, instr(rest, {1}) - 1), substr(rest, instr(rest, {1}) + length({1})) FROM parts WHERE rest <> '') SELECT part FROM parts WHERE i > 0 ORDER BY i)) END",
                a(0),
                a(1)
            ),
            SqlFn::Try(name) => named(name),
            // -Infinity is before every number, and text and blobs are after it; an empty blob is
            // after every number and string
            SqlFn::OpenBound(false) => format!("coalesce({}, -9e999)", a(0)),
            SqlFn::OpenBound(true) => format!("coalesce({}, x'')", a(0)),
            SqlFn::CheckedAdd => named(functions::ADD),
            SqlFn::CheckedSub => named(functions::SUB),
            SqlFn::CheckedMul => named(functions::MUL),
            SqlFn::Pow => named(functions::POW),
            SqlFn::CheckedDiv => named(functions::DIV),
            SqlFn::NumberOnly => named(functions::NUMBER_ONLY),
            SqlFn::TypeFail => named(functions::TYPE_FAIL),
            SqlFn::TextLength => named(functions::TEXT_LENGTH),
            SqlFn::ToInteger => named(functions::TO_INTEGER),
            SqlFn::ToFloat => named(functions::TO_FLOAT),
            SqlFn::JsonEqual => named(functions::JSON_EQUAL),
            SqlFn::RefuseScalar => named(functions::REFUSE_SCALAR),
            SqlFn::Shift => named(functions::SHIFT),
            SqlFn::FromEpoch => named(functions::FROM_EPOCH),
            SqlFn::DurationPart => named(functions::DURATION_PART),
            SqlFn::DatePart | SqlFn::DateOfColumn => named(functions::DATE_PART),
            SqlFn::VectorCosine => named(functions::VECTOR_COSINE),
            SqlFn::VectorEuclidean => named(functions::VECTOR_EUCLIDEAN),
            SqlFn::VectorText => named(functions::VECTOR_TEXT),
            SqlFn::VectorList => named(functions::VECTOR_LIST),
            SqlFn::VectorBlob => named(functions::VECTOR_BLOB),
            SqlFn::BytesBlob => named(functions::BYTES_BLOB),
            SqlFn::SumNan => named(functions::SUM_NAN),
            SqlFn::CheckedAvg => named(functions::AVG),
            SqlFn::CheckedNeg => named(functions::NEG),
            SqlFn::SameEnds => named(functions::SAME_ENDS),
            SqlFn::WalkToken(source) => {
                // the type and the bytes of each key column: exact, and free of the commas
                let keys: Vec<String> = (0..args.len())
                    .map(|i| format!("typeof({0}) || hex({0})", a(i)))
                    .collect();
                format!("('{source}:' || {})", keys.join(" || ':' || "))
            }
            SqlFn::WalkUnused => format!("instr({}, ',' || {} || ',') = 0", a(0), a(1)),
            SqlFn::WalkAppend => format!("{} || {} || ','", a(0), a(1)),
            SqlFn::WalkDisjoint => {
                let each = |i: usize| {
                    format!(
                        "json_each('[\"' || replace(trim({}, ','), ',', '\",\"') || '\"]')",
                        a(i)
                    )
                };
                format!(
                    "NOT EXISTS (SELECT 1 FROM {} AS x JOIN {} AS y ON x.value = y.value AND x.value <> '')",
                    each(0),
                    each(1)
                )
            }
            SqlFn::TypeOf => named("typeof"),
            SqlFn::Keys => format!(
                "CASE WHEN {0} IS NULL THEN NULL ELSE (SELECT json_group_array(key) FROM (SELECT key FROM json_each({0}) ORDER BY key)) END",
                a(0)
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql(q: &str) -> String {
        let m = crate::resolve::tests::sample();
        let tree = crate::syntax::parse(q).unwrap();
        let b = crate::resolve::resolve(q, &tree, &m).unwrap();
        render(&crate::plan::plan(q, &b, &m).unwrap().plan, Dialect::Sqlite)
    }

    #[test]
    fn sort_keys_put_nulls_where_cypher_does() {
        let s = sql("MATCH (p:Person) RETURN p.name ORDER BY p.age, p.name DESC");
        assert!(
            s.contains("ASC NULLS LAST") && s.contains("DESC NULLS FIRST"),
            "{s}"
        );
    }

    #[test]
    fn two_relationships_of_one_source_never_bind_the_same_row() {
        let s = sql("MATCH (a:Person)-[:KNOWS]->(b)<-[:KNOWS]-(c) RETURN a.name, c.name");
        assert!(s.contains("(NOT ((\"r"), "{s}");
    }

    #[test]
    fn an_untyped_relationship_is_a_union_over_its_sources() {
        // KNOWS forwards and backwards, and the foreign key `city` forwards
        let s = sql("MATCH (p:Person)-[r]-(x) RETURN type(r)");
        assert_eq!(s.matches(" UNION ALL ").count(), 2, "{s}");
    }

    fn sql_over(q: &str, m: &crate::mapping::Mapping) -> String {
        let tree = crate::syntax::parse(q).unwrap();
        let b = crate::resolve::resolve(q, &tree, m).unwrap();
        render(&crate::plan::plan(q, &b, m).unwrap().plan, Dialect::Sqlite)
    }

    #[test]
    fn a_derived_table_carries_only_the_columns_read_from_it() {
        // the label literal and the age are not read
        let s = sql("MATCH (p:Person) WHERE p.age > 3 RETURN p.name ORDER BY p.name LIMIT 2");
        assert!(!s.contains(r#"'["Person"]'"#), "{s}");
        // the last projection only renamed the one below it, so that one is the statement
        assert!(!s.contains("AS \"w"), "{s}");
        assert_eq!(s.matches("\"age\"").count(), 1, "{s}");
        // a DISTINCT projection keeps its columns, since they decide its rows
        let s = sql("MATCH (a:Person) WITH DISTINCT a.name AS n, a.age AS g RETURN n");
        assert!(s.contains("\"age\""), "{s}");
    }

    #[test]
    fn a_node_whose_key_alone_is_read_is_not_joined_under_an_enforced_reference() {
        let s =
            sql("MATCH (a:Person {id: 1})-[:KNOWS]->(:Person)-[:KNOWS]->(b) RETURN DISTINCT b.id");
        assert!(!s.contains("\"Person\" AS"), "{s}");
        // a property other than the key keeps the join to that node only
        let s = sql("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.name");
        assert_eq!(s.matches("\"Person\" AS").count(), 1, "{s}");
        // a reference the database does not enforce keeps every join
        let mut m = crate::resolve::tests::sample();
        for r in &mut m.relationships {
            r.enforced = false;
        }
        let s = sql_over("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id", &m);
        assert_eq!(s.matches("\"Person\" AS").count(), 2, "{s}");
    }

    #[test]
    fn distinct_under_order_by_is_one_group_by_with_nulls_where_cypher_puts_them() {
        let s = sql("MATCH (p:Person) RETURN DISTINCT p.name AS n, p.age AS a ORDER BY n DESC");
        assert!(!s.contains("DISTINCT"), "{s}");
        let order = s.split(" ORDER BY ").nth(1).unwrap();
        let group = s
            .split(" GROUP BY ")
            .nth(1)
            .unwrap()
            .split(" ORDER BY ")
            .next();
        // the GROUP BY leads with the terms of the ORDER BY, then the other column
        assert!(
            order.contains(" IS NULL) DESC, ") && order.ends_with(" DESC"),
            "{s}"
        );
        let group = group.unwrap();
        assert!(
            group.starts_with("(") && group.matches(", ").count() == 2,
            "{s}"
        );
        // a literal column keeps DISTINCT, since GROUP BY would read it as a column number
        let s = sql("MATCH (p:Person) RETURN DISTINCT 1 AS one, p.name AS n ORDER BY n");
        assert!(s.contains("SELECT DISTINCT"), "{s}");
    }

    #[test]
    fn count_distinct_over_the_lengths_of_a_path_is_a_count_over_a_union() {
        let s =
            sql("MATCH (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) RETURN count(DISTINCT b) AS n");
        assert!(
            s.contains(" UNION SELECT ") && !s.contains("DISTINCT"),
            "{s}"
        );
        // a filter that does not fix a column to one value keeps count(DISTINCT)
        let s = sql(
            "MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) WHERE a.id > 1 RETURN count(DISTINCT b) AS n",
        );
        assert!(s.contains("count(DISTINCT"), "{s}");
    }

    #[test]
    fn a_pattern_predicate_over_a_foreign_key_of_the_node_reads_the_column() {
        // `city` is a foreign key of Person: the row the subquery finds by key is p's own
        let s = sql("MATCH (p:Person) WHERE NOT (p)-[:city]->() RETURN p.name");
        assert!(!s.contains("EXISTS"), "{s}");
        // a property of the end node keeps the subquery
        let s = sql("MATCH (p:Person) WHERE NOT (p)-[:city]->({name: 'x'}) RETURN p.name");
        assert!(s.contains("NOT EXISTS"), "{s}");
    }

    #[test]
    fn identifiers_are_quoted_by_one_function() {
        assert_eq!(quote("a\"b"), "\"a\"\"b\"");
        assert_eq!(string("it's"), "'it''s'");
    }
}
