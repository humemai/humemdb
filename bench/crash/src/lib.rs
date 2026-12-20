//! Crash test of HumemDB ([#18](https://github.com/humemai/humemdb/issues/18)), the random-kill
//! layer and the named points of `docs/research/crash-testing.md` that the public API reaches.
//!
//! A worker process ([`worker`]) opens a [`Database`] on a file and runs a seeded workload of
//! write transactions through [`Database::transaction`]. Each one appends its number to a
//! ledger, inserts, updates, or deletes a row of `doc`, whose text has a full-text index (FTS5)
//! and whose vector has a vector index (`vec1`), both created by HumemDB's `CREATE FULLTEXT
//! INDEX` and `CREATE VECTOR INDEX` and kept in sync by their triggers, and moves an amount
//! between two accounts. The worker appends the number to a side log only after `transaction`
//! returned `Ok`, and writes a marker line to its standard output before each phase.
//!
//! The driver ([`run`]) starts the worker again and again on the same file and kills it with
//! `SIGKILL`: at a named point where the worker waits ([`NAMED`]), or at a random time after a
//! marker (`kill.commit`, `kill.checkpoint`, `kill.random`). After each kill it reopens the file
//! and checks the invariants ([`check`]). The workload is a function of the seed, the commit
//! number, and the rows present, so the driver replays it ([`Model`]) and knows the exact state
//! that each prefix of commits must leave.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use humemdb::{Database, Durability, Options, Value};

#[cfg(feature = "analytics")]
pub mod copy;
pub mod cut;

/// The database file in the run's directory.
pub const FILE: &str = "crash.db";
/// The side log of acknowledged commits: one number per line, appended after `Ok`.
pub const ACKS: &str = "acks.log";
/// The standard error of the last worker, kept for a failure.
pub const STDERR: &str = "worker-stderr.log";
/// Dimensions of the vectors.
pub const DIM: usize = 8;
pub const ACCOUNTS: i64 = 8;
pub const START_BALANCE: i64 = 1000;
/// The worker runs `PRAGMA wal_checkpoint(TRUNCATE)` after every this many commits.
pub const CHECKPOINT_EVERY: i64 = 16;
/// The FTS5 and `vec1` tables that HumemDB's schema commands create for the two indexes.
pub const FTS: &str = "humemdb_fts_doc_text";
pub const VEC: &str = "humemdb_vec_doc_vec";

const SCHEMA: &str = "
CREATE TABLE doc(id INTEGER PRIMARY KEY, body TEXT NOT NULL, embedding BLOB NOT NULL);
CREATE TABLE ledger(seq INTEGER PRIMARY KEY, op TEXT NOT NULL, doc INTEGER NOT NULL);
CREATE TABLE acct(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL);
";
const CREATE_FULLTEXT: &str =
    "CREATE FULLTEXT INDEX doc_text IF NOT EXISTS FOR (d:doc) ON EACH [d.body]";
/// The vector column as JSON text, whether it holds a blob or JSON text.
const CANON: &str = "vec1_to_json(embedding)";

/// A vector written as JSON text, as the list that Cypher takes.
fn as_list(text: &str) -> Value {
    Value::List(
        text.trim_matches(|c| c == '[' || c == ']')
            .split(',')
            .map(|n| Value::Real(n.trim().parse().expect("a number")))
            .collect(),
    )
}

const CREATE_VECTOR: &str = "CREATE VECTOR INDEX doc_vec IF NOT EXISTS FOR (d:doc) ON d.embedding \
     OPTIONS {indexConfig: {`vector.dimensions`: 8, `vector.similarity_function`: 'euclidean'}}";

/// The named points the worker can wait at, from the fault points of the plan: after `BEGIN
/// IMMEDIATE`, after the row write and before the transfer, at the end of the block (before
/// `COMMIT`), and after `transaction` returned `Ok`, before the acknowledgement.
pub const NAMED: [&str; 4] = [
    "write.begin",
    "write.rows",
    "write.before_commit",
    "write.after_commit",
];

/// The kill classes the driver rotates through: the named points, then a kill at a random time
/// after the block ended (inside or after `COMMIT`), after a checkpoint started, and after the
/// worker opened the file.
pub const CLASSES: [&str; 7] = [
    "write.begin",
    "write.rows",
    "write.before_commit",
    "write.after_commit",
    "kill.commit",
    "kill.checkpoint",
    "kill.random",
];

/// splitmix64: small, seeded, and the same on every platform.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Insert,
    Update,
    Delete,
}

impl Change {
    pub fn name(self) -> &'static str {
        match self {
            Change::Insert => "insert",
            Change::Update => "update",
            Change::Delete => "delete",
        }
    }
}

/// One commit of the workload.
#[derive(Debug, Clone)]
pub struct Step {
    pub seq: i64,
    pub change: Change,
    pub doc: i64,
    pub body: String,
    pub embedding: String,
    pub from: i64,
    pub to: i64,
    pub amount: i64,
}

/// Whether commit `seq` writes in Cypher (`CREATE`, `SET`, `DELETE` through the mapped tables)
/// and not in SQL: the odd ones, so that one run holds both and the checks do not know which.
pub fn cypher_commit(seq: i64) -> bool {
    seq % 2 == 1
}

/// The word that only the text written by commit `seq` has, fixed width so that no token is a
/// prefix or a substring of another.
pub fn token(seq: i64) -> String {
    format!("tk{seq:010}")
}

/// Commit `seq` of the workload, given the rows of `doc` present before it.
pub fn step(seed: u64, seq: i64, live: &BTreeSet<i64>) -> Step {
    let mut r = Rng::new(seed ^ (seq as u64).wrapping_mul(0xD1B5_4A32_D192_ED03));
    let n = live.len() as u64;
    // keep the table at about 40 to 160 rows
    let insert_pct = if n < 40 {
        85
    } else if n < 160 {
        50
    } else {
        15
    };
    let change = if n == 0 || r.below(100) < insert_pct {
        Change::Insert
    } else if r.below(2) == 0 {
        Change::Update
    } else {
        Change::Delete
    };
    let doc = match change {
        Change::Insert => seq,
        _ => *live
            .iter()
            .nth(r.below(n) as usize)
            .expect("a row to change"),
    };
    let body = format!(
        "w{} w{} w{} {}",
        r.below(64),
        r.below(64),
        r.below(64),
        token(seq)
    );
    let values: Vec<String> = (0..DIM)
        .map(|_| format!("{:.3}", (r.below(2001) as f64 - 1000.0) / 1000.0))
        .collect();
    let embedding = format!("[{}]", values.join(", "));
    let from = 1 + r.below(ACCOUNTS as u64) as i64;
    let to = 1 + (from + r.below(ACCOUNTS as u64 - 1) as i64) % ACCOUNTS;
    let amount = 1 + r.below(50) as i64;
    Step {
        seq,
        change,
        doc,
        body,
        embedding,
        from,
        to,
        amount,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Doc {
    pub body: String,
    pub embedding: String,
    /// The commit whose token the body carries.
    pub token: i64,
}

/// The state after the first `seq` commits, replayed from the seed.
#[derive(Debug, Clone)]
pub struct Model {
    pub seed: u64,
    pub seq: i64,
    pub docs: BTreeMap<i64, Doc>,
    pub balances: Vec<i64>,
}

impl Model {
    pub fn new(seed: u64) -> Model {
        Model {
            seed,
            seq: 0,
            docs: BTreeMap::new(),
            balances: vec![START_BALANCE; ACCOUNTS as usize],
        }
    }

    pub fn live(&self) -> BTreeSet<i64> {
        self.docs.keys().copied().collect()
    }

    /// Apply the next commit; it and the token it took out of the table, if any.
    pub fn advance(&mut self) -> (Step, Option<i64>) {
        let s = step(self.seed, self.seq + 1, &self.live());
        let doc = Doc {
            body: s.body.clone(),
            embedding: s.embedding.clone(),
            token: s.seq,
        };
        let dead = match s.change {
            Change::Insert | Change::Update => self.docs.insert(s.doc, doc).map(|d| d.token),
            Change::Delete => self.docs.remove(&s.doc).map(|d| d.token),
        };
        self.balances[(s.from - 1) as usize] -= s.amount;
        self.balances[(s.to - 1) as usize] += s.amount;
        self.seq = s.seq;
        (s, dead)
    }
}

/// What the worker runs: where, the seed, a named point to wait at (`point`, commit), and the
/// most commits before it exits.
#[derive(Debug, Clone)]
pub struct WorkerArgs {
    pub dir: PathBuf,
    pub seed: u64,
    pub stop: Option<(String, i64)>,
    pub max: i64,
    /// An I/O error that fails a commit (or the checkpoint) does not end the worker: it counts
    /// the failure in [`FAILED`], reads the ledger and the rows again through the same handle,
    /// and goes on with the next commit. For the error-injection run, where the process lives.
    pub keep_going: bool,
    /// Every Nth block of the worker ends in a deliberate rollback (an `Err` from the block), a
    /// write path with no commit; 0 for none. It needs `keep_going`.
    pub rollback_every: i64,
    /// The durability class the worker opens the file with (#434). A process kill loses no
    /// acknowledged commit in either; a power cut loses none only in `Strict`.
    pub durability: Durability,
}

/// Commits and checkpoints that failed in a worker with `keep_going`.
pub static FAILED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Silence the markers: a worker run inside a test process has no driver reading them.
pub static QUIET: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn mark(line: &str) {
    if QUIET.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let mut out = std::io::stdout().lock();
    // the driver gone: nothing is watching, stop
    if writeln!(out, "{line}").and_then(|()| out.flush()).is_err() {
        std::process::exit(3);
    }
}

/// Wait at a named point until the driver kills the process.
fn park(point: &str, seq: i64) -> ! {
    mark(&format!("P {point} {seq}"));
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn int(v: &Value) -> Result<i64, String> {
    match v {
        Value::Integer(i) => Ok(*i),
        other => Err(format!("expected an integer, found {other:?}")),
    }
}

/// The worker: continue the workload from the last commit in the file. Markers on standard
/// output: `R` (opened), `B n` (block of commit n began), `C n` (block ended, `COMMIT` next),
/// `A n` (acknowledged in the side log), `K n` and `k n` (checkpoint started and done), `P point
/// n` (waiting at a named point), `E` (done).
pub fn worker(a: &WorkerArgs) -> Result<(), String> {
    let db = Database::open_with(
        a.dir.join(FILE),
        Options::default().with_durability(a.durability),
    )
    .map_err(|e| format!("open: {e}"))?;
    let mut acks = open_acks(&a.dir)?;
    let q = |sql: &str| db.query(sql, &[]).map_err(|e| format!("{sql}: {e}"));
    let load = || -> Result<(i64, BTreeSet<i64>), String> {
        let last = int(&q("SELECT coalesce(max(seq), 0) FROM ledger")?.to_values()[0][0])?;
        let mut live = BTreeSet::new();
        for row in q("SELECT id FROM doc ORDER BY id")?.to_values() {
            live.insert(int(&row[0])?);
        }
        Ok((last, live))
    };
    let (mut last, mut live) = load()?;
    mark("R");
    let at = |point: &str, seq: i64| matches!(&a.stop, Some((p, s)) if p == point && *s == seq);
    let mut attempts = 0;
    while attempts < a.max {
        attempts += 1;
        let seq = last + 1;
        let s = step(a.seed, seq, &live);
        let committed = db
            .transaction(|tx| {
                mark(&format!("B {seq}"));
                if at("write.begin", seq) {
                    park("write.begin", seq);
                }
                let (body, embedding) = (s.body.as_str(), s.embedding.as_str());
                let changed: u64 = if cypher_commit(seq) {
                    // the same writes in Cypher: CREATE, SET, and DELETE of the mapped tables, with
                    // the full-text and vector indexes that HumemDB's triggers keep
                    let written =
                        |rows: humemdb::Rows| rows.counters.expect("a write has counters");
                    let made = written(tx.cypher(
                        "CREATE (:ledger {seq: $seq, op: $op, doc: $doc})",
                        &[
                            ("seq", seq.into()),
                            ("op", s.change.name().into()),
                            ("doc", s.doc.into()),
                        ],
                    )?);
                    assert_eq!(made.nodes_created, 1, "commit {seq}: the ledger row");
                    let id = [("id", Value::from(s.doc))];
                    let both = [
                        ("id", Value::from(s.doc)),
                        ("body", body.into()),
                        ("embedding", as_list(embedding)),
                    ];
                    match s.change {
                        Change::Insert => {
                            written(tx.cypher(
                                "CREATE (:doc {id: $id, body: $body, embedding: $embedding})",
                                &both,
                            )?)
                            .nodes_created
                        }
                        Change::Update => written(tx.cypher(
                            "MATCH (d:doc {id: $id}) SET d.body = $body, d.embedding = $embedding",
                            &both,
                        )?)
                        .properties_set
                            / 2,
                        Change::Delete => {
                            written(tx.cypher("MATCH (d:doc {id: $id}) DELETE d", &id)?)
                                .nodes_deleted
                        }
                    }
                } else {
                    tx.execute(
                        "INSERT INTO ledger(seq, op, doc) VALUES (?1, ?2, ?3)",
                        &[seq.into(), s.change.name().into(), s.doc.into()],
                    )?;
                    (match s.change {
                        Change::Insert => tx.execute(
                            "INSERT INTO doc(id, body, embedding) VALUES (?1, ?2, vec1_from_json(?3))",
                            &[s.doc.into(), body.into(), embedding.into()],
                        )?,
                        Change::Update => tx.execute(
                            "UPDATE doc SET body = ?2, embedding = vec1_from_json(?3) WHERE id = ?1",
                            &[s.doc.into(), body.into(), embedding.into()],
                        )?,
                        Change::Delete => {
                            tx.execute("DELETE FROM doc WHERE id = ?1", &[s.doc.into()])?
                        }
                    }) as u64
                };
                assert_eq!(
                    changed,
                    1,
                    "commit {seq}: {} of row {}",
                    s.change.name(),
                    s.doc
                );
                if at("write.rows", seq) {
                    park("write.rows", seq);
                }
                if cypher_commit(seq) {
                    let moved = tx
                        .cypher(
                            "MATCH (f:acct {id: $from}), (t:acct {id: $to}) \
                         SET f.balance = f.balance - $amount, t.balance = t.balance + $amount",
                            &[
                                ("from", s.from.into()),
                                ("to", s.to.into()),
                                ("amount", s.amount.into()),
                            ],
                        )?
                        .counters
                        .expect("a write has counters");
                    assert_eq!(moved.properties_set, 2, "commit {seq}: the transfer");
                } else {
                    tx.execute(
                        "UPDATE acct SET balance = balance - ?2 WHERE id = ?1",
                        &[s.from.into(), s.amount.into()],
                    )?;
                    tx.execute(
                        "UPDATE acct SET balance = balance + ?2 WHERE id = ?1",
                        &[s.to.into(), s.amount.into()],
                    )?;
                }
                mark(&format!("C {seq}"));
                if at("write.before_commit", seq) {
                    park("write.before_commit", seq);
                }
                if a.rollback_every > 0 && attempts % a.rollback_every == 0 {
                    return Err(humemdb::Error::Rollback(
                        "the worker rolls this block back".into(),
                    ));
                }
                Ok(())
            })
            .map_err(|e| format!("commit {seq}: {e}"));
        if let Err(e) = committed {
            if !a.keep_going {
                return Err(e);
            }
            // the commit failed: it may be in the file or not (the in-flight commit), and the
            // handle must say the same as the file does, so read it again
            FAILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            mark(&format!("F {seq}"));
            (last, live) = load()?;
            continue;
        }
        if at("write.after_commit", seq) {
            park("write.after_commit", seq);
        }
        // one write(2) of the whole line; a kill can still cut it at a page boundary of the file,
        // and `open_acks` then drops the part
        acks.write_all(format!("{seq}\n").as_bytes())
            .map_err(|e| format!("side log: {e}"))?;
        mark(&format!("A {seq}"));
        match s.change {
            Change::Insert => live.insert(s.doc),
            Change::Delete => live.remove(&s.doc),
            Change::Update => true,
        };
        last = seq;
        if seq % CHECKPOINT_EVERY == 0 {
            mark(&format!("K {seq}"));
            match q("PRAGMA wal_checkpoint(TRUNCATE)") {
                Ok(_) => {}
                Err(_) if a.keep_going => {
                    FAILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    mark(&format!("F checkpoint {seq}"));
                }
                Err(e) => return Err(e),
            }
            mark(&format!("k {seq}"));
        }
    }
    #[cfg(feature = "failpoints")]
    mark(&format!("H {}", humemdb::failpoints::hits()));
    mark("E");
    Ok(())
}

/// Create the tables, the accounts, and the two indexes, before any worker runs; the settings
/// the commits run with (SQLite version, journal mode, `synchronous`).
pub fn setup(path: &Path) -> Result<(String, String, i64), String> {
    let db = Database::open(path).map_err(|e| format!("open: {e}"))?;
    db.execute_batch(SCHEMA).map_err(|e| e.to_string())?;
    db.transaction(|tx| {
        for id in 1..=ACCOUNTS {
            tx.execute(
                "INSERT INTO acct(id, balance) VALUES (?1, ?2)",
                &[id.into(), START_BALANCE.into()],
            )?;
        }
        Ok(())
    })
    .map_err(|e| e.to_string())?;
    for create in [CREATE_FULLTEXT, CREATE_VECTOR] {
        db.cypher(create, &[])
            .map_err(|e| format!("{create}: {e}"))?;
    }
    let one = |sql: &str| -> Result<Value, String> {
        let rows = db.query(sql, &[]).map_err(|e| format!("{sql}: {e}"))?;
        Ok(rows.to_values()[0][0].clone())
    };
    for table in [FTS, VEC] {
        let n = int(&one(&format!(
            "SELECT count(*) FROM sqlite_schema WHERE name = '{table}'"
        ))?)?;
        if n != 1 {
            return Err(format!("the index table {table} was not created"));
        }
    }
    let text = |v: Value| match v {
        Value::Text(t) => t,
        other => format!("{other:?}"),
    };
    Ok((
        text(one("SELECT sqlite_version()")?),
        text(one("PRAGMA journal_mode")?),
        int(&one("PRAGMA synchronous")?)?,
    ))
}

/// Reopen the file after a kill and check the invariants. `acked` is the last acknowledged
/// commit, `expect` the last commit a named point must leave, and `sweep` checks every token
/// ever written instead of those taken out since the last check. Returns the last commit
/// present, and advances `model` to it.
///
/// No acknowledged commit may be missing (I2): the promise of `Strict` after any fault, and of
/// both classes after a process crash. After a power cut under `Relaxed` use [`check_relaxed`].
pub fn check(
    path: &Path,
    model: &mut Model,
    acked: i64,
    expect: Option<i64>,
    sweep: bool,
) -> Result<i64, String> {
    check_with(path, model, acked, expect, sweep, 0)
}

/// [`check`] for a file after a power cut that was opened `Relaxed`: the newest commits since
/// the last sync of the log may be missing, at most `may_lose` of the acknowledged ones. Every
/// other invariant holds as in `check`: the file passes `integrity_check`, the commits present
/// are a prefix, none that an earlier check saw is gone, no transaction is partly present, and
/// the indexes agree with the rows.
pub fn check_relaxed(
    path: &Path,
    model: &mut Model,
    acked: i64,
    sweep: bool,
    may_lose: i64,
) -> Result<i64, String> {
    check_with(path, model, acked, None, sweep, may_lose)
}

fn check_with(
    path: &Path,
    model: &mut Model,
    acked: i64,
    expect: Option<i64>,
    sweep: bool,
    may_lose: i64,
) -> Result<i64, String> {
    let db = Database::open(path).map_err(|e| format!("reopen: {e}"))?;
    let q = |sql: &str, p: &[Value]| db.query(sql, p).map_err(|e| format!("{sql}: {e}"));

    // I1
    let ic = q("PRAGMA integrity_check", &[])?;
    if ic.to_values() != vec![vec![Value::from("ok")]] {
        return Err(format!("I1: integrity_check returned {:?}", ic.to_values()));
    }

    // I2, I3, and the state a named point must leave
    let l = q(
        "SELECT count(*), coalesce(min(seq), 0), coalesce(max(seq), 0) FROM ledger",
        &[],
    )?;
    let (count, min, max) = (
        int(&l.to_values()[0][0])?,
        int(&l.to_values()[0][1])?,
        int(&l.to_values()[0][2])?,
    );
    if count != max || (count > 0 && min != 1) {
        return Err(format!(
            "I3: the ledger has {count} commits from {min} to {max}, not a prefix"
        ));
    }
    if max + may_lose < acked {
        return Err(format!(
            "I2: acknowledged commit {acked} is missing; the last commit present is {max}"
        ));
    }
    // the last worker started after the commits found at the last check, and one writer has
    // at most one commit in flight
    let known = acked.max(model.seq);
    if max > known + 1 {
        return Err(format!(
            "{} commits present that were never acknowledged (last acknowledged {acked}, last \
             present at the last check {}, last present {max}); one writer has at most one in \
             flight",
            max - known,
            model.seq
        ));
    }
    if max < model.seq {
        return Err(format!(
            "commit {} was present at an earlier reopen and is gone; the last present is {max}",
            model.seq
        ));
    }
    if let Some(e) = expect
        && max != e
    {
        return Err(format!(
            "the named point must leave {e} commits, and {max} are present"
        ));
    }

    // replay to the last commit present
    let from = model.seq;
    let mut steps = Vec::new();
    let mut dead = Vec::new();
    while model.seq < max {
        let (s, d) = model.advance();
        dead.extend(d);
        steps.push(s);
    }
    let ledger = q(
        "SELECT seq, op, doc FROM ledger WHERE seq > ?1 ORDER BY seq",
        &[from.into()],
    )?;
    for (row, s) in ledger.to_values().iter().zip(&steps) {
        let want: Vec<Value> = vec![s.seq.into(), s.change.name().into(), s.doc.into()];
        if *row != want {
            return Err(format!(
                "I4: ledger row {row:?}, the workload says {want:?}"
            ));
        }
    }

    // I4: the rows and the balances are exactly those of the commits present
    // the vector column as JSON text
    let docs = q(
        &format!("SELECT id, body, {CANON} FROM doc ORDER BY id"),
        &[],
    )?;
    let mut want: Vec<Vec<Value>> = Vec::new();
    for (id, d) in &model.docs {
        let canon = q(
            "SELECT vec1_to_json(vec1_from_json(?1))",
            &[d.embedding.as_str().into()],
        )?;
        want.push(vec![
            (*id).into(),
            d.body.as_str().into(),
            canon.to_values()[0][0].clone(),
        ]);
    }
    if docs.to_values() != want {
        let first = docs
            .to_values()
            .iter()
            .zip(&want)
            .find(|(a, b)| a != b)
            .map(|(a, b)| format!("{a:?} where {b:?} was expected"));
        return Err(format!(
            "I4: {} rows of doc, {} expected after commit {max}; first difference: {}",
            docs.len(),
            want.len(),
            first.unwrap_or_else(|| "one is a prefix of the other".into())
        ));
    }
    let balances = q("SELECT balance FROM acct ORDER BY id", &[])?;
    let got: Vec<Value> = balances.to_values().iter().map(|r| r[0].clone()).collect();
    let want: Vec<Value> = model.balances.iter().map(|b| (*b).into()).collect();
    if got != want {
        return Err(format!(
            "I4: balances {got:?}, {want:?} expected after commit {max}"
        ));
    }

    // FTS5: the index agrees with the table, each row is found by its token, and no token of
    // a deleted or replaced text is found
    db.execute(
        &format!("INSERT INTO {FTS}({FTS}, rank) VALUES ('integrity-check', 1)"),
        &[],
    )
    .map_err(|e| format!("FTS5 integrity-check: {e}"))?;
    let fts = format!("SELECT rowid FROM {FTS} WHERE {FTS} MATCH ?1 ORDER BY rowid");
    for (id, d) in &model.docs {
        let found = q(&fts, &[token(d.token).into()])?;
        if found.to_values() != vec![vec![Value::from(*id)]] {
            return Err(format!(
                "full-text search for {} finds {:?}, not row {id}",
                token(d.token),
                found.to_values()
            ));
        }
    }
    let gone: Vec<i64> = if sweep {
        let kept: BTreeSet<i64> = model.docs.values().map(|d| d.token).collect();
        (1..=max).filter(|t| !kept.contains(t)).collect()
    } else {
        dead
    };
    for t in gone {
        let found = q(&fts, &[token(t).into()])?;
        if !found.is_empty() {
            return Err(format!(
                "full-text search finds {} of a deleted or replaced text: {:?}",
                token(t),
                found.to_values()
            ));
        }
    }

    // vec1: each row is its own nearest neighbour at distance 0, and a search for all rows
    // finds exactly the rows present
    let knn = format!(
        "SELECT rowid, distance FROM {VEC}(vec1_from_json(?1), ?2) ORDER BY distance, rowid"
    );
    for (id, d) in &model.docs {
        let found = q(&knn, &[d.embedding.as_str().into(), "{K: 1}".into()])?;
        let hit = matches!(found.to_values().first().map(Vec::as_slice),
            Some([Value::Integer(r), Value::Real(dist)]) if r == id && *dist == 0.0);
        if found.len() != 1 || !hit {
            return Err(format!(
                "vector search for the vector of row {id} finds {:?}",
                found.to_values()
            ));
        }
    }
    if !model.docs.is_empty() {
        let zero = format!("[{}]", ["0"; DIM].join(", "));
        let k = format!("{{K: {}}}", model.docs.len() + 16);
        let found = q(&knn, &[zero.into(), k.into()])?;
        let mut ids = BTreeSet::new();
        for row in &found.to_values() {
            ids.insert(int(&row[0])?);
        }
        let live = model.live();
        if ids != live || found.len() != live.len() {
            let extra: Vec<_> = ids.difference(&live).collect();
            let missing: Vec<_> = live.difference(&ids).collect();
            return Err(format!(
                "vector search over all rows: {} found, {} present; not present {extra:?}, \
                 missing {missing:?}",
                found.len(),
                live.len()
            ));
        }
    }
    Ok(max)
}

/// The full-text and vector indexes against the table they index, with the table as the only
/// truth: FTS5's own integrity check against the content table, each word of each text finds
/// exactly the rows that hold it, no token in `gone` is found, each vector finds a row with that
/// vector at distance 0, and a search for all rows finds exactly the rows present. For the
/// write patterns (`tests/writes.rs`), where no model of the statements exists.
pub fn indexes_match_table(db: &Database, gone: &[String]) -> Result<(), String> {
    let q = |sql: &str, p: &[Value]| db.query(sql, p).map_err(|e| format!("{sql}: {e}"));
    db.execute(
        &format!("INSERT INTO {FTS}({FTS}, rank) VALUES ('integrity-check', 1)"),
        &[],
    )
    .map_err(|e| format!("FTS5 integrity-check: {e}"))?;
    let docs = q(
        &format!("SELECT id, body, {CANON} FROM doc ORDER BY id"),
        &[],
    )?;
    let mut rows = Vec::new();
    let mut words: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
    for r in &docs.to_values() {
        let (Value::Integer(id), Value::Text(body), Value::Text(emb)) = (&r[0], &r[1], &r[2])
        else {
            return Err(format!("a row of doc of another shape: {r:?}"));
        };
        rows.push((*id, emb.clone()));
        for w in body.split_whitespace() {
            words.entry(w.to_string()).or_default().insert(*id);
        }
    }
    let fts = format!("SELECT rowid FROM {FTS} WHERE {FTS} MATCH ?1 ORDER BY rowid");
    for (w, ids) in &words {
        let found = q(&fts, &[w.as_str().into()])?;
        let got: BTreeSet<i64> = found
            .to_values()
            .iter()
            .filter_map(|r| int(&r[0]).ok())
            .collect();
        if got != *ids || found.len() != ids.len() {
            return Err(format!(
                "full-text search for {w} finds rows {got:?}, the table has it in {ids:?}"
            ));
        }
    }
    for w in gone {
        if words.contains_key(w) {
            continue;
        }
        let found = q(&fts, &[w.as_str().into()])?;
        if !found.is_empty() {
            return Err(format!(
                "full-text search finds {w} in rows {:?}, which no row of the table holds",
                found.to_values()
            ));
        }
    }
    let knn = format!(
        "SELECT rowid, distance FROM {VEC}(vec1_from_json(?1), ?2) ORDER BY distance, rowid"
    );
    for (id, emb) in &rows {
        let found = q(&knn, &[emb.as_str().into(), "{K: 1}".into()])?;
        // rows that hold the same vector tie at distance 0: any of them is the answer
        let hit = matches!(found.to_values().first().map(Vec::as_slice),
            Some([Value::Integer(r), Value::Real(dist)])
                if *dist == 0.0 && rows.iter().any(|(i, e)| i == r && e == emb));
        if found.len() != 1 || !hit {
            return Err(format!(
                "vector search for the vector of row {id} finds {:?}",
                found.to_values()
            ));
        }
    }
    let zero = format!("[{}]", ["0"; DIM].join(", "));
    let k = format!("{{K: {}}}", rows.len() + 16);
    let found = q(&knn, &[zero.into(), k.into()])?;
    let got: BTreeSet<i64> = found
        .to_values()
        .iter()
        .filter_map(|r| int(&r[0]).ok())
        .collect();
    let want: BTreeSet<i64> = rows.iter().map(|(id, _)| *id).collect();
    if got != want || found.len() != want.len() {
        return Err(format!(
            "vector search over all rows finds {got:?}, the table has {want:?}"
        ));
    }
    Ok(())
}

/// A run of the driver.
#[derive(Debug, Clone)]
pub struct Config {
    pub seed: u64,
    pub kills: usize,
    pub dir: PathBuf,
    /// The executable that runs [`worker`] for the argument `worker`.
    pub worker: PathBuf,
    /// Check every token ever written after every this many kills, and at the end.
    pub sweep_every: usize,
    /// The class the workers open the file with; a process kill must lose no acknowledged
    /// commit in either.
    pub durability: Durability,
}

/// What a run did: kills per class and where each landed, from the worker's markers.
#[derive(Debug, Clone, Default)]
pub struct Report {
    pub seed: u64,
    pub sqlite: String,
    pub journal_mode: String,
    pub synchronous: i64,
    /// Workers killed by the driver.
    pub kills: usize,
    /// Workers that exited before the kill.
    pub exited: usize,
    /// Per class, where the kill landed: the last marker the worker wrote.
    pub landed: BTreeMap<String, BTreeMap<String, usize>>,
    /// Commits that were present on reopen but never acknowledged.
    pub committed_not_acknowledged: usize,
    pub checkpoints: usize,
    pub commits: i64,
    pub acknowledged: i64,
    pub rows: usize,
    pub sweeps: usize,
    pub seconds: f64,
    pub failures: Vec<String>,
}

impl Report {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "seed": self.seed,
            "sqlite": self.sqlite,
            "journal_mode": self.journal_mode,
            "synchronous": self.synchronous,
            "kills": self.kills,
            "exited": self.exited,
            "landed": self.landed,
            "committed_not_acknowledged": self.committed_not_acknowledged,
            "checkpoints": self.checkpoints,
            "commits": self.commits,
            "acknowledged": self.acknowledged,
            "rows": self.rows,
            "sweeps": self.sweeps,
            "seconds": (self.seconds * 10.0).round() / 10.0,
            "failures": self.failures,
        })
    }
}

/// The side log, open for appending. A kill can leave the first part of a line at its end (a write
/// that crosses a page boundary of the file stops there), and the next line would be glued to it:
/// `8` and `8581` read as commit 88581. So a last line without its newline is cut off first; its
/// commit stays not acknowledged.
pub fn open_acks(dir: &Path) -> Result<File, String> {
    let path = dir.join(ACKS);
    let err = |e: std::io::Error| format!("side log: {e}");
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(err(e)),
    };
    let whole = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    if whole < bytes.len() {
        // a handle of its own: Windows cannot shorten a file through one that only appends
        OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|f| f.set_len(whole as u64))
            .map_err(err)?;
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(err)
}

/// The last acknowledged commit in the side log; a line without its newline does not count.
pub fn last_ack(dir: &Path) -> Result<i64, String> {
    let text = match fs::read_to_string(dir.join(ACKS)) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(format!("side log: {e}")),
    };
    let mut last = 0;
    for line in text.split_inclusive('\n').filter(|l| l.ends_with('\n')) {
        let n: i64 = line
            .trim_end()
            .parse()
            .map_err(|e| format!("side log line {line:?}: {e}"))?;
        last = last.max(n);
    }
    Ok(last)
}

#[cfg(unix)]
fn by_sigkill(status: ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt;
    status.signal() == Some(9)
}

#[cfg(not(unix))]
fn by_sigkill(status: ExitStatus) -> bool {
    !status.success()
}

/// One worker's life: its marker lines, the commit a named point waits at, and whether the
/// driver's `SIGKILL` ended it (else its exit status).
struct Life {
    lines: Vec<String>,
    named: Option<i64>,
    exit: Option<String>,
}

fn life(c: &Config, class: &str, r: &mut Rng, start: i64) -> Result<Life, String> {
    let stderr = File::create(c.dir.join(STDERR)).map_err(|e| e.to_string())?;
    let mut cmd = Command::new(&c.worker);
    cmd.arg("worker")
        .arg("--dir")
        .arg(&c.dir)
        .args(["--seed", &c.seed.to_string()])
        .args(["--durability", c.durability.name()]);
    let named = NAMED
        .contains(&class)
        .then(|| start + 1 + r.below(12) as i64);
    if let Some(at) = named {
        cmd.args(["--stop", class, "--at", &at.to_string()]);
    }
    // the marker to wait for, which one, and how long after it to kill
    let (wait_for, nth, delay_us) = match class {
        "kill.commit" => ("C", 1 + r.below(12), r.below(1500)),
        "kill.checkpoint" => ("K", 1, r.below(1500)),
        "kill.random" => ("R", 1, r.below(40_000)),
        _ => ("P", 1, 0),
    };
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(stderr)
        .spawn()
        .map_err(|e| format!("start {}: {e}", c.worker.display()))?;
    let out = child.stdout.take().expect("piped");
    let (send, recv) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(out).lines() {
            let Ok(line) = line else { break };
            if send.send(line).is_err() {
                break;
            }
        }
    });
    let mut lines = Vec::new();
    let mut seen = 0;
    let deadline = Instant::now() + Duration::from_secs(120);
    while seen < nth {
        match recv.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) => {
                if line.split(' ').next() == Some(wait_for) {
                    seen += 1;
                }
                lines.push(line);
            }
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => {
                // ours: kill by its own handle, never by name
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("the worker wrote no {wait_for} marker in 120 s"));
            }
        }
    }
    if delay_us > 0 {
        std::thread::sleep(Duration::from_micros(delay_us));
    }
    let before = child.try_wait().map_err(|e| e.to_string())?;
    if before.is_none() {
        child.kill().map_err(|e| format!("kill: {e}"))?;
    }
    let status = child.wait().map_err(|e| e.to_string())?;
    let _ = reader.join();
    lines.extend(recv.try_iter());
    let exit = (before.is_some() || !by_sigkill(status)).then(|| status.to_string());
    Ok(Life { lines, named, exit })
}

/// Where a kill landed: the last marker the worker wrote, and for a kill after the block ended,
/// whether that commit was found on reopen.
fn landed(lines: &[String], present: i64) -> String {
    let last: Vec<&str> = lines
        .last()
        .map(|l| l.split(' ').collect())
        .unwrap_or_default();
    match last.as_slice() {
        [] | ["R"] => "open".into(),
        ["B", _] => "transaction".into(),
        ["C", n] => match n.parse::<i64>() {
            Ok(n) if n <= present => "commit, kept".into(),
            _ => "commit, rolled back".into(),
        },
        ["A", _] | ["k", _] => "between commits".into(),
        ["K", _] => "checkpoint".into(),
        ["P", point, _] => (*point).to_owned(),
        ["E"] => "exited".into(),
        other => format!("unknown marker {other:?}"),
    }
}

/// The driver: set the file up, then `kills` times start a worker, kill it, and check.
pub fn run(c: &Config) -> Result<Report, String> {
    fs::create_dir_all(&c.dir).map_err(|e| format!("{}: {e}", c.dir.display()))?;
    let path = c.dir.join(FILE);
    if path.exists() || c.dir.join(ACKS).exists() {
        return Err(format!("{} already has a run in it", c.dir.display()));
    }
    let started = Instant::now();
    let (sqlite, journal_mode, synchronous) = setup(&path)?;
    let mut report = Report {
        seed: c.seed,
        sqlite,
        journal_mode,
        synchronous,
        ..Report::default()
    };
    let mut model = Model::new(c.seed);
    let mut r = Rng::new(c.seed ^ 0x18);
    check(&path, &mut model, 0, Some(0), true)?;
    for i in 0..c.kills {
        let class = CLASSES[i % CLASSES.len()];
        let start = model.seq;
        let life = life(c, class, &mut r, start)?;
        let acked = last_ack(&c.dir)?;
        let expect = match (class, life.named) {
            ("write.after_commit", Some(n)) => Some(n),
            (_, Some(n)) => Some(n - 1),
            _ => None,
        };
        let sweep = c.sweep_every > 0 && (i + 1) % c.sweep_every == 0;
        report.checkpoints += life.lines.iter().filter(|l| l.starts_with("k ")).count();
        if let Some(status) = &life.exit {
            report.exited += 1;
            let err = fs::read_to_string(c.dir.join(STDERR)).unwrap_or_default();
            report.failures.push(format!(
                "seed {} kill {i} ({class}): the worker exited ({status}) before the kill: {}",
                c.seed,
                err.trim()
            ));
            break;
        }
        report.kills += 1;
        match check(&path, &mut model, acked, expect, sweep) {
            Ok(present) => {
                // a commit of this worker that is present and was never acknowledged
                if present > start.max(acked) {
                    report.committed_not_acknowledged += 1;
                }
                if sweep {
                    report.sweeps += 1;
                }
                *report
                    .landed
                    .entry(class.to_owned())
                    .or_default()
                    .entry(landed(&life.lines, present))
                    .or_default() += 1;
            }
            Err(e) => {
                report.failures.push(format!(
                    "seed {} kill {i} ({class}, last marker {:?}, named commit {:?}): {e}",
                    c.seed,
                    life.lines.last(),
                    life.named
                ));
                break;
            }
        }
    }
    if report.failures.is_empty() {
        // a last check of every token, with no kill since the one before
        let acked = last_ack(&c.dir)?;
        let last = model.seq;
        match check(&path, &mut model, acked, Some(last), true) {
            Ok(_) => report.sweeps += 1,
            Err(e) => report
                .failures
                .push(format!("seed {} final sweep: {e}", c.seed)),
        }
    }
    report.commits = model.seq;
    report.acknowledged = last_ack(&c.dir)?;
    report.rows = model.docs.len();
    report.seconds = started.elapsed().as_secs_f64();
    Ok(report)
}
