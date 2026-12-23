//! The cost of HumemDB's own layers on a file of 1,000,000 rows (humemdb#616): Cypher against the SQL it compiles
//! to, a Cypher text seen for the first time, and the engine choice on a large read.
//!
//! The marks (#616, comment 7851434054):
//!   repeat  a Cypher query seen before: at most 10% or at most 1 us slower than the same SQL run directly;
//!   first   a Cypher text seen for the first time: under 10 times a new SQL text;
//!   large   the engine choice on a large read: under 1% of the read's time (with the sync kept apart).
//!
//! Usage: route-cost <work-dir> <rows> <out.jsonl> <reps> <sections> <pending,...> <large-pairs>
//!   sections      a comma list of `repeat`, `first`, `large`, `choice` (the last two need the feature `analytics`)
//!   pending       changes waiting on the copy in the `large` arms (0 means none)
//!   large-pairs   the pairs of calls per statement of the three tiers, as `n10,n100,n1000`
//!
//! The file: `person(id, name, age, grp, amount)` with `rows` rows, `knows(src, dst)` with one edge per person
//! (a permutation, so that every hop has one answer). Each repetition starts from a fresh copy of the files and a
//! freshly opened handle. Lines (`build` says which build ran: `analytics` or `plain`):
//!   repeat  `{shape, arm: sql|cypher, n, p50_ns, p99_ns}`, shapes `node`, `hop1`, `hop2`; the `sql` arm runs the
//!           SQL that `Database::explain` shows for the Cypher text, with the same parameters, per call;
//!   first   `{shape, arm: sql|cypher, n, p50_ns, p99_ns}`, every call a text the handle has not seen;
//!   large   `{stmt, pending, arm: forced|routed|sync, n, p50_ns, p99_ns, picked, diff_p50_ns, diff_p99_ns}`:
//!           `forced` runs on the engine the router picked (`query_on`), `routed` is `query_routed`, `sync` is a
//!           one-row read on the copy after the same changes: the cost of catching up, which the choice does not pay
//!           twice; `read` is the statement again on that engine right after, with nothing left to catch up (the
//!           read's own time, the denominator of the share). Before every timed call the copy is brought up to
//!           date untimed and then exactly `pending` changes are written. `diff_*` is the paired difference routed minus forced over the pairs.
//!           `decision` is what the router timed inside its own choice on the routed calls (`Database::route_decision_ns`): `p50_ns`
//!           and `p99_ns` of the total, `facts_p50_ns`, `estimate_p50_ns`, `gate_p50_ns` of its parts; the catch-up and the read are
//!           not in it. This is the judged number; `diff_*` is an extra.
//!   choice  `{stmt, arm: sqlite|routed, n, p50_ns, p99_ns, diff_p50_ns}` on a 5-row file with the same schema: `query_routed`
//!           against `query_on(Sqlite)` on texts never seen: the whole decision up to the estimate (`forced` in `large` skips
//!           the estimate and has the pending count and the gate); the run fails unless every call ends at the cost rule.
//!           The arm `decision` (same fields as in `large`, without a gate) is the router's own timer on these unseen texts.
//!   mem     `{section, start_rss_kib, peak_rss_kib, end_rss_kib}`: the memory of the whole process over one section of one
//!           repetition, from before the file is opened to the end of the section. The peak is reset before each section, so
//!           it belongs to that section, but `start_rss_kib` holds what earlier sections left with the allocator. `large` uses
//!           both engines, so its peak is the two together; SQLite alone against the choice is in `bench/route-scenario`.
//! Every answer is checked against the other arm's (rows, outside the timed interval) before and while it is timed.

use humemdb::{Database, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[cfg(feature = "analytics")]
const BUILD: &str = "analytics";
#[cfg(not(feature = "analytics"))]
const BUILD: &str = "plain";

/// Calls per arm and run of the repeated Cypher arms.
const CALLS: i64 = 20_000;
/// Distinct texts per shape and arm in the first-time arms.
const FIRSTS: i64 = 3_000;
/// Rows of the small file of the `choice` arm: few enough that the cost rule keeps the three statements on SQLite (the joins
/// are estimated at 20 to 120 rows touched per row of the file, and DuckDB's fixed cost is about 0.5 ms).
#[cfg(feature = "analytics")]
const TINY_ROWS: i64 = 5;
/// Texts per statement in the `choice` arm.
#[cfg(feature = "analytics")]
const CHOICE_TEXTS: usize = 400;

const SHAPES: [(&str, &str, &str); 3] = [
    (
        "node",
        "MATCH (p:person) WHERE p.id = $id RETURN p.name AS name, p.age AS age",
        "SELECT name, age FROM person WHERE id = #",
    ),
    (
        "hop1",
        "MATCH (a:person)-[:knows]->(b:person) WHERE a.id = $id RETURN b.id AS id, b.name AS name",
        "SELECT b.id, b.name FROM knows k JOIN person b ON b.id = k.dst WHERE k.src = #",
    ),
    (
        "hop2",
        "MATCH (a:person)-[:knows]->(:person)-[:knows]->(c:person) WHERE a.id = $id RETURN c.id AS id, c.name AS name",
        "SELECT c.id, c.name FROM knows k1 JOIN knows k2 ON k2.src = k1.dst JOIN person c ON c.id = k2.dst WHERE k1.src = #",
    ),
];

/// The aggregates are written as the router sends them to the copy: `sum` and `avg` take one unqualified column (a qualified
/// name or an expression stays on SQLite), so a join has one `person` and the columns are unambiguous.
/// The three tiers of the large read (about 10 ms, 100 ms and 1 s on the copy; the file says what each took).
/// (name, statement, whether SQLite itself is the reference of the answers: the heaviest tier would take SQLite minutes, so
/// there the reference is the copy, forced once, and the answers of the two lighter tiers are checked against SQLite).
#[cfg(feature = "analytics")]
const LARGE: [(&str, &str, bool); 3] = [
    (
        "g10",
        "SELECT grp, count(*), sum(amount), avg(age), min(amount), max(age) FROM person GROUP BY grp ORDER BY grp",
        true,
    ),
    (
        "g100",
        "SELECT grp, count(*), sum(amount), avg(age), max(amount) FROM knows k1 JOIN knows k2 ON k2.src = k1.dst JOIN person p ON p.id = k2.dst GROUP BY grp ORDER BY grp",
        true,
    ),
    (
        "g1000",
        "SELECT name, count(*), count(DISTINCT k1.src), sum(amount), avg(age), max(amount) FROM knows k1 JOIN knows k2 ON k2.src = k1.dst JOIN knows k3 ON k3.src = k2.dst JOIN person p ON p.id = k3.dst GROUP BY name ORDER BY name",
        false,
    ),
];

fn sidecar(file: &Path) -> PathBuf {
    let mut n = file.as_os_str().to_owned();
    n.push("-duckdb");
    PathBuf::from(n)
}

fn remove_db(file: &Path) {
    let s = sidecar(file);
    for p in [
        file.to_owned(),
        PathBuf::from(format!("{}-wal", file.display())),
        PathBuf::from(format!("{}-shm", file.display())),
        s.clone(),
        PathBuf::from(format!("{}.wal", s.display())),
        PathBuf::from(format!("{}.lock", s.display())),
    ] {
        let _ = std::fs::remove_file(p);
    }
}

fn copy_db(from: &Path, to: &Path) -> R<()> {
    remove_db(to);
    for suffix in ["", "-duckdb", "-duckdb.wal"] {
        let src = format!("{}{suffix}", from.display());
        if Path::new(&src).exists() {
            std::fs::copy(src, format!("{}{suffix}", to.display()))?;
        }
    }
    Ok(())
}

/// The decision rows of a list of `[facts, estimate, gate]` times from `Database::route_decision_ns` (ns): the total's
/// p50 and p99 and the p50 of each part. The router timed these itself, inside the choice.
#[cfg(feature = "analytics")]
fn decision_fields(d: &[[u64; 3]]) -> String {
    let total = sorted(d.iter().map(|x| x.iter().sum::<u64>() as f64).collect());
    let part = |i: usize| pct(&sorted(d.iter().map(|x| x[i] as f64).collect()), 0.5);
    format!(
        "\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"facts_p50_ns\":{:.0},\"estimate_p50_ns\":{:.0},\"gate_p50_ns\":{:.0}",
        d.len(),
        pct(&total, 0.5),
        pct(&total, 0.99),
        part(0),
        part(1),
        part(2)
    )
}

fn pct(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn sorted(mut v: Vec<f64>) -> Vec<f64> {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v
}

/// SQL on SQLite, directly: with `analytics` the engine is named, so that `query` does not route.
fn sql(db: &Database, text: &str, params: &[Value]) -> R<humemdb::Rows> {
    #[cfg(feature = "analytics")]
    {
        Ok(db.query_on(text, params, humemdb::Engine::Sqlite)?.rows)
    }
    #[cfg(not(feature = "analytics"))]
    {
        Ok(db.query(text, params)?)
    }
}

fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Real(x), Value::Real(y)) => (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0),
        (Value::Integer(x), Value::Real(y)) | (Value::Real(y), Value::Integer(x)) => {
            (*x as f64 - y).abs() <= 1e-9 * y.abs().max(1.0)
        }
        _ => a == b,
    }
}

/// The rows of both sides are the same set (order is unspecified without ORDER BY).
fn same_rows(a: &humemdb::Rows, b: &humemdb::Rows, ordered: bool) -> bool {
    let (mut x, mut y) = (a.to_values(), b.to_values());
    if !ordered {
        x.sort_by_key(|r| format!("{r:?}"));
        y.sort_by_key(|r| format!("{r:?}"));
    }
    x.len() == y.len()
        && x.iter()
            .zip(&y)
            .all(|(p, q)| p.len() == q.len() && p.iter().zip(q).all(|(u, v)| same_value(u, v)))
}

#[cfg(feature = "analytics")]
fn same_rows_values(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(p, q)| p.len() == q.len() && p.iter().zip(q).all(|(u, v)| same_value(u, v)))
}

fn fixture(base: &Path, rows: i64) -> R<()> {
    remove_db(base);
    let db = Database::open(base)?;
    db.execute_batch(
        "CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT, age INTEGER, grp INTEGER, amount REAL);
         CREATE TABLE knows (src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), PRIMARY KEY (src, dst));",
    )?;
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
             INSERT INTO person SELECT x, 'n' || x, x % 90, x % 1000, x * 0.5 FROM c"
        ),
        &[],
    )?;
    // one edge per person; 7919 is prime and does not divide the row counts used, so dst is a permutation
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
             INSERT INTO knows SELECT x, (x * 7919) % {rows} + 1 FROM c"
        ),
        &[],
    )?;
    #[cfg(feature = "analytics")]
    {
        // the first read with the copy forced builds it, with the log triggers
        db.query_on("SELECT count(*) FROM person", &[], humemdb::Engine::DuckDb)?;
    }
    Ok(())
}

/// Ids spread over the table, the same sequence for both arms.
fn id_at(i: i64, off: i64, rows: i64) -> i64 {
    1 + ((i * 7919 + off) % rows)
}

/// A `Vm*` field of `/proc/self/status`, in KiB. An error, never a zero, when it cannot be read.
fn vm_kib(field: &str) -> R<u64> {
    std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|l| {
            l.strip_prefix(field)?
                .strip_prefix(':')?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .ok_or_else(|| format!("no {field} in /proc/self/status").into())
}

/// Sets the peak (`VmHWM`) back to the memory in use now (proc(5), `clear_refs`, value 5).
fn reset_peak() -> R<()> {
    Ok(std::fs::write("/proc/self/clear_refs", "5")?)
}

struct Out(std::fs::File);
impl Out {
    fn line(&mut self, kind: &str, rows: i64, rep: usize, fields: &str) -> R<()> {
        writeln!(
            self.0,
            "{{\"kind\":\"{kind}\",\"build\":\"{BUILD}\",\"rows\":{rows},\"rep\":{rep},{fields}}}"
        )?;
        self.0.flush()?;
        Ok(())
    }
}

/// The compiled SQL of a Cypher text and the values for its placeholders, from `explain`.
fn compiled(db: &Database, cypher: &str) -> R<(String, Vec<&'static str>)> {
    let e = db.explain(cypher, &[("id", Value::Integer(1))])?;
    let steps: Vec<_> = e.steps.iter().filter(|s| s.kind == "query").collect();
    if steps.len() != 1 {
        return Err(format!("`{cypher}` has {} query steps, not one", steps.len()).into());
    }
    let s = steps[0];
    let text = s.sql.clone().ok_or("the query step has no SQL")?;
    if s.parameters.iter().any(|p| p != "id") {
        return Err(format!("unexpected parameters {:?}", s.parameters).into());
    }
    Ok((text, vec!["id"; s.parameters.len()]))
}

fn repeat(db: &Database, rows: i64, rep: usize, out: &mut Out) -> R<()> {
    for (shape, cypher, _) in SHAPES {
        let (text, names) = compiled(db, cypher)?;
        let cy = |id: i64| db.cypher(cypher, &[("id", Value::Integer(id))]);
        let sq = |id: i64| sql(db, &text, &vec![Value::Integer(id); names.len()]);
        // the same rows before anything is timed
        let mut nonempty = 0;
        for i in 0..300 {
            let id = id_at(i, 3, rows);
            let (a, b) = (cy(id)?, sq(id)?);
            if !same_rows(&a, &b, false) {
                return Err(format!(
                    "{shape} id {id}: Cypher {:?} and SQL {:?} differ ({text})",
                    a.to_values(),
                    b.to_values()
                )
                .into());
            }
            nonempty += usize::from(!a.is_empty());
        }
        if nonempty == 0 {
            return Err(format!("{shape} returned no rows for 300 ids").into());
        }
        // the two arms of a pass time the same ids in the same order; the second pass uses other ids
        let mut pv = vec![Value::Integer(0); names.len()];
        for (k, arm) in ["sql", "cypher", "cypher", "sql"].iter().enumerate() {
            let mut v = Vec::with_capacity(CALLS as usize);
            for i in 0..CALLS {
                let id = id_at(i, 11 * (k as i64 / 2), rows);
                pv.fill(Value::Integer(id));
                let t = Instant::now();
                let got = if *arm == "sql" {
                    sql(db, &text, &pv)?
                } else {
                    cy(id)?
                };
                v.push(t.elapsed().as_nanos() as f64);
                if got.is_empty() {
                    return Err(format!("{shape} {arm} id {id}: no rows").into());
                }
            }
            let v = sorted(v);
            out.line(
                "repeat",
                rows,
                rep,
                &format!("\"shape\":\"{shape}\",\"arm\":\"{arm}\",\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0}", v.len(), pct(&v, 0.5), pct(&v, 0.99)),
            )?;
        }
    }
    Ok(())
}

fn first(db: &Database, rows: i64, rep: usize, out: &mut Out) -> R<()> {
    for (shape, cypher, sql_text) in SHAPES {
        // the handle's own start (mapping, first connection) is not part of either arm: one text each, never reused
        let warm = rows + 5;
        db.cypher(&cypher.replace("$id", &warm.to_string()), &[])?;
        sql(db, &sql_text.replace('#', &warm.to_string()), &[])?;
        let (mut vs, mut vc) = (Vec::new(), Vec::new());
        for i in 0..FIRSTS {
            let id = id_at(i, 5, rows);
            let (ct, st) = (
                cypher.replace("$id", &id.to_string()),
                sql_text.replace('#', &id.to_string()),
            );
            // alternate which arm goes first, so that neither always runs on the warmer page cache
            let (a, b);
            if i % 2 == 0 {
                let t = Instant::now();
                let s = sql(db, &st, &[])?;
                vs.push(t.elapsed().as_nanos() as f64);
                let t = Instant::now();
                let c = db.cypher(&ct, &[])?;
                vc.push(t.elapsed().as_nanos() as f64);
                (a, b) = (s, c);
            } else {
                let t = Instant::now();
                let c = db.cypher(&ct, &[])?;
                vc.push(t.elapsed().as_nanos() as f64);
                let t = Instant::now();
                let s = sql(db, &st, &[])?;
                vs.push(t.elapsed().as_nanos() as f64);
                (a, b) = (s, c);
            }
            if a.is_empty() || !same_rows(&a, &b, false) {
                return Err(format!(
                    "{shape} first id {id}: SQL {:?} and Cypher {:?}",
                    a.to_values(),
                    b.to_values()
                )
                .into());
            }
        }
        for (arm, v) in [("sql", vs), ("cypher", vc)] {
            let v = sorted(v);
            out.line(
                "first",
                rows,
                rep,
                &format!("\"shape\":\"{shape}\",\"arm\":\"{arm}\",\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0}", v.len(), pct(&v, 0.5), pct(&v, 0.99)),
            )?;
        }
    }
    Ok(())
}

#[cfg(feature = "analytics")]
fn large(
    db: &Database,
    rows: i64,
    rep: usize,
    pending: &[i64],
    pairs: &[usize],
    out: &mut Out,
) -> R<()> {
    use humemdb::Engine;
    let one = "SELECT name FROM person WHERE id = 1";
    for (ti, (stmt, text, sqlite_ref)) in LARGE.iter().enumerate() {
        let want = if *sqlite_ref {
            sql(db, text, &[])?
        } else {
            db.query_on(text, &[], Engine::DuckDb)?.rows
        };
        if want.is_empty() {
            return Err(format!("{stmt}: no rows").into());
        }
        for &k in pending {
            // exactly k changes waiting: the copy is brought up to date first (untimed), so that nothing is left over from
            // an earlier read that stayed on SQLite, and then k entries are written to the log
            let changes = |db: &Database| -> R<()> {
                db.query_on(one, &[], Engine::DuckDb)?;
                if k > 0 {
                    // the values do not change, so that every answer stays the same; the log takes k entries
                    db.execute(
                        &format!("UPDATE person SET amount = amount WHERE id <= {k}"),
                        &[],
                    )?;
                }
                Ok(())
            };
            // no remembered verdict: every routed call walks the whole path (a text that stays on SQLite is remembered for a
            // second, which would make the routed arm a memo lookup)
            db.set_route_window(std::time::Duration::ZERO);
            // warm: which engine the router picks with k changes waiting, and everything it remembers
            changes(db)?;
            let r = db.query_routed(text, &[])?;
            let picked = r.engine;
            if !same_rows(&want, &r.rows, true) {
                return Err(format!("{stmt}: routed rows differ from SQLite's").into());
            }
            let why = r.reason.to_string().replace('"', "'");
            changes(db)?;
            let f = db.query_on(text, &[], picked)?;
            if !same_rows(&want, &f.rows, true) {
                return Err(format!("{stmt}: forced rows differ from SQLite's").into());
            }
            let (mut forced, mut routed, mut sync, mut dd, mut read) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
            let mut decisions: Vec<[u64; 3]> = Vec::new();
            let mut switched = 0usize;
            for i in 0..pairs[ti] {
                if k > 0 {
                    changes(db)?;
                    let t = Instant::now();
                    let s = db.query_on(one, &[], Engine::DuckDb)?;
                    sync.push(t.elapsed().as_nanos() as f64);
                    if s.rows.is_empty() {
                        return Err("sync read: no rows".into());
                    }
                }
                let (mut tf, mut tr) = (0.0, 0.0);
                let mut moved = false;
                let mut decided = [0u64; 3];
                for arm in if i % 2 == 0 {
                    ["forced", "routed"]
                } else {
                    ["routed", "forced"]
                } {
                    changes(db)?;
                    let t = Instant::now();
                    let got = if arm == "forced" {
                        db.query_on(text, &[], picked)?
                    } else {
                        db.query_routed(text, &[])?
                    };
                    let ns = t.elapsed().as_nanos() as f64;
                    if arm == "forced" {
                        tf = ns;
                    } else {
                        tr = ns;
                        moved = got.engine != picked;
                        decided = db.route_decision_ns();
                    }
                    if !same_rows(&want, &got.rows, true) {
                        return Err(format!("{stmt} {arm}: rows differ from SQLite's").into());
                    }
                }
                // the read's own time: the same statement on the engine picked, with nothing to catch up
                let t = Instant::now();
                let own = db.query_on(text, &[], picked)?;
                read.push(t.elapsed().as_nanos() as f64);
                if !same_rows(&want, &own.rows, true) {
                    return Err(format!("{stmt} read: rows differ from SQLite's").into());
                }
                // a pair whose routed call ran on another engine is not a paired difference: counted, not scored
                if moved {
                    switched += 1;
                    continue;
                }
                decisions.push(decided);
                forced.push(tf);
                routed.push(tr);
                dd.push(tr - tf);
            }
            let (forced, routed, dd) = (sorted(forced), sorted(routed), sorted(dd));
            let head = format!(
                "\"stmt\":\"{stmt}\",\"pending\":{k},\"picked\":\"{picked:?}\",\"switched\":{switched}"
            );
            for (arm, v) in [
                ("forced", &forced),
                ("routed", &routed),
                ("sync", &sorted(sync)),
                ("read", &sorted(read)),
            ] {
                if v.is_empty() {
                    continue;
                }
                let diff = if arm == "routed" {
                    format!(
                        ",\"diff_p50_ns\":{:.0},\"diff_p99_ns\":{:.0}",
                        pct(&dd, 0.5),
                        pct(&dd, 0.99)
                    )
                } else {
                    String::new()
                };
                let why = if arm == "routed" {
                    format!(",\"reason\":\"{why}\"")
                } else {
                    String::new()
                };
                out.line(
                    "large",
                    rows,
                    rep,
                    &format!("{head},\"arm\":\"{arm}\",\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0}{diff}{why}", v.len(), pct(v, 0.5), pct(v, 0.99)),
                )?;
            }
            // what the router timed inside the choice on the routed calls (the judged number)
            if !decisions.is_empty() {
                out.line(
                    "large",
                    rows,
                    rep,
                    &format!(
                        "{head},\"arm\":\"decision\",{}",
                        decision_fields(&decisions)
                    ),
                )?;
            }
        }
    }
    Ok(())
}

/// The whole engine decision, on a file so small that the statement stays on SQLite (the cost rule says so):
/// `query_routed` against `query_on(Sqlite)`, in pairs of alternating order, on texts the handle has not seen. Only
/// spaces differ between texts (and between the two arms of a pair), so the remembered verdict never applies and both
/// arms prepare a new text. The routed call reads the facts, the column names, the check that writes the text for
/// DuckDB, and the estimate; the run fails when a call did not end at the cost rule's "SQLite is enough even with no
/// changes waiting" (a refusal or a missing copy is a shorter path).
#[cfg(feature = "analytics")]
fn choice(db: &Database, rows: i64, rep: usize, texts: usize, out: &mut Out) -> R<()> {
    use humemdb::Engine;
    for (stmt, text, _) in LARGE.iter() {
        // one warm-up each, then the timed texts
        db.query_routed(&text.replace("SELECT ", "SELECT  "), &[])?;
        let (mut vs, mut vr, mut dd) = (Vec::new(), Vec::new(), Vec::new());
        let mut decisions: Vec<[u64; 3]> = Vec::new();
        for i in 0..texts {
            // the routed text varies after SELECT, the SQLite one after its first FROM: never the same text
            let rt = text.replacen("SELECT ", &format!("SELECT{}", " ".repeat(i + 3)), 1);
            let st = text.replacen(" FROM ", &format!(" FROM{}", " ".repeat(i + 3)), 1);
            let (mut ts, mut tr) = (0.0, 0.0);
            let mut seen: Vec<Vec<Vec<Value>>> = Vec::new();
            for arm in if i % 2 == 0 {
                ["sqlite", "routed"]
            } else {
                ["routed", "sqlite"]
            } {
                let t = Instant::now();
                let got = if arm == "sqlite" {
                    db.query_on(&st, &[], Engine::Sqlite)?
                } else {
                    db.query_routed(&rt, &[])?
                };
                let ns = t.elapsed().as_nanos() as f64;
                if arm == "sqlite" {
                    ts = ns;
                } else {
                    tr = ns;
                    decisions.push(db.route_decision_ns());
                    if got.engine != Engine::Sqlite
                        || !got
                            .reason
                            .starts_with("SQLite is enough even with no changes waiting")
                    {
                        return Err(format!(
                            "{stmt}: the routed call did not end at the cost rule: {:?} {}",
                            got.engine, got.reason
                        )
                        .into());
                    }
                }
                if got.rows.is_empty() {
                    return Err(format!("{stmt} {arm}: no rows").into());
                }
                seen.push(got.rows.to_values());
            }
            if seen.len() == 2 && !same_rows_values(&seen[0], &seen[1]) {
                return Err(
                    format!("{stmt}: the two arms returned different rows for text {i}").into(),
                );
            }
            vs.push(ts);
            vr.push(tr);
            dd.push(tr - ts);
        }
        // the same rows, once, outside the timed interval
        let a = db.query_on(text, &[], Engine::Sqlite)?;
        let b = db.query_routed(&text.replace("SELECT ", "SELECT   "), &[])?;
        if !same_rows(&a.rows, &b.rows, true) {
            return Err(
                format!("{stmt}: routed rows differ from SQLite's on the small file").into(),
            );
        }
        let (vs, vr, dd) = (sorted(vs), sorted(vr), sorted(dd));
        out.line(
            "choice",
            rows,
            rep,
            &format!(
                "\"stmt\":\"{stmt}\",\"arm\":\"decision\",{}",
                decision_fields(&decisions)
            ),
        )?;
        for (arm, v) in [("sqlite", &vs), ("routed", &vr)] {
            let diff = if arm == "routed" {
                format!(
                    ",\"diff_p50_ns\":{:.0},\"diff_p99_ns\":{:.0}",
                    pct(&dd, 0.5),
                    pct(&dd, 0.99)
                )
            } else {
                String::new()
            };
            out.line(
                "choice",
                rows,
                rep,
                &format!(
                    "\"stmt\":\"{stmt}\",\"arm\":\"{arm}\",\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0}{diff}",
                    v.len(),
                    pct(v, 0.5),
                    pct(v, 0.99)
                ),
            )?;
        }
    }
    Ok(())
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 8 {
        return Err("usage: route-cost <work-dir> <rows> <out.jsonl> <reps> <sections> <pending,...> <n10,n100,n1000>".into());
    }
    let work = PathBuf::from(&a[1]);
    let rows: i64 = a[2].parse()?;
    let mut out = Out(std::fs::File::create(&a[3])?);
    let reps: usize = a[4].parse()?;
    let sections: Vec<&str> = a[5].split(',').collect();
    let pending: Vec<i64> = a[6].split(',').map(str::parse).collect::<Result<_, _>>()?;
    let pairs: Vec<usize> = a[7].split(',').map(str::parse).collect::<Result<_, _>>()?;
    if pairs.len() != 3 {
        return Err("large-pairs needs three numbers".into());
    }
    if (sections.contains(&"large") || sections.contains(&"choice")) && BUILD != "analytics" {
        return Err("the large-read arms need the feature analytics".into());
    }
    if sections.contains(&"large") && pending.iter().any(|&k| k < 0 || k > rows) {
        return Err("every pending count must be between 0 and the number of rows".into());
    }
    std::fs::create_dir_all(&work)?;
    let (base, cell) = (work.join("base.db"), work.join("cell.db"));
    fixture(&base, rows)?;
    // the small file of the `choice` arm: the same schema, TINY_ROWS rows, the copy built
    let (tiny, tiny_cell) = (work.join("tiny.db"), work.join("tiny-cell.db"));
    #[cfg(feature = "analytics")]
    if sections.contains(&"choice") {
        fixture(&tiny, TINY_ROWS)?;
    }
    for rep in 1..=reps {
        for section in &sections {
            let (from, to) = if *section == "choice" {
                (&tiny, &tiny_cell)
            } else {
                (&base, &cell)
            };
            copy_db(from, to)?;
            reset_peak()?;
            let start = vm_kib("VmRSS")?;
            let db = Database::open(to)?;
            match *section {
                "repeat" => repeat(&db, rows, rep, &mut out)?,
                "first" => first(&db, rows, rep, &mut out)?,
                #[cfg(feature = "analytics")]
                "large" => large(&db, rows, rep, &pending, &pairs, &mut out)?,
                #[cfg(feature = "analytics")]
                "choice" => choice(&db, TINY_ROWS, rep, CHOICE_TEXTS, &mut out)?,
                s => return Err(format!("unknown section {s}").into()),
            }
            let (peak, end) = (vm_kib("VmHWM")?, vm_kib("VmRSS")?);
            out.line(
                "mem",
                rows,
                rep,
                &format!(
                    "\"section\":\"{section}\",\"start_rss_kib\":{start},\"peak_rss_kib\":{peak},\"end_rss_kib\":{end}"
                ),
            )?;
            drop(db);
            remove_db(to);
        }
    }
    remove_db(&base);
    remove_db(&tiny);
    #[cfg(not(feature = "analytics"))]
    let _ = (&pending, &pairs);
    out.line("done", rows, 0, "\"ok\":true")?;
    Ok(())
}
