//! Whether a read is worth sending to the analytical copy (#616, the W2 break-even rule of
//! `docs/README.md`), once routing has shown that DuckDB would give SQLite's answer.
//!
//! The estimate comes from SQLite's own plan: `EXPLAIN QUERY PLAN` says which tables the statement
//! scans and which it searches by an index, and `sqlite_stat1` (else `max(rowid)`) says how big the
//! tables are and how many rows an index lookup returns. From that:
//!
//! * SQLite's time is the rows its plan touches times a per-row cost;
//! * DuckDB's time is a fixed cost plus a scan of every table the statement reads (it has no
//!   indexes, so a point lookup in a big table costs a full scan there);
//! * the copy must first catch up with the changes pending since its watermark.
//!
//! A read runs on DuckDB while the copy has changes to catch up only when its own saving is larger than the
//! wait (#748): no read waits for a catch-up that it does not repay. Otherwise it runs on SQLite and adds its
//! saving to the savings of the statements before it that DuckDB would have won with a fresh copy
//! (`Missed`). When that sum passes the wait, the catch-up starts on the thread of the background build, the
//! read is still answered by SQLite, and the sum starts again from zero; the reads after the catch-up find a
//! fresh copy (#688). The constants below predict both sides; what the reads really took corrects them (next paragraph).
//!
//! The plan's prediction of SQLite's time can be far below the real one (a join the plan cannot size). The router keeps
//! what the reads of each statement shape really took (`Observed`, smoothed) and `Estimate::with_observed` uses the larger
//! SQLite time and the observed DuckDB time; the first run of a shape is judged on the prediction alone (#748).
//!
//! The plan of a statement can differ from value to value (#1072): with a partial index, or after `ANALYZE`, which counts the
//! most common values of each index in `sqlite_stat4`. There a statement that stays on SQLite with its most common value too, as
//! a lookup by a key does, is one like any other. Of the rest nothing is remembered (`Estimate::varies`): each read is judged
//! for its own values, and what one value took says nothing of another.
//!
//! A small read is won by whichever engine has the smaller cost for a statement, which no price per row tells. So once
//! DuckDB answered one, SQLite gets as long for the next, and keeps the shape when it ends in that time
//! (`Estimate::sqlite_first_ns`, #616). A shape that DuckDB took longer for than SQLite's price stays on SQLite until its
//! judgement is over, and then DuckDB is tried once more.
//!
//! One slow read is not what a statement costs (#791). A busy machine or a cold page can make a lookup that takes
//! microseconds take milliseconds once, and taken as it is, that one time would send the statement to DuckDB and
//! start a build of the copy that nothing needs. So for a statement that the plan keeps on SQLite, a read slower than
//! DuckDB's fixed cost joins the observed time only when the read before it that was kept was slow too: the first is
//! held, a fast read of the statement in between takes it back, and when a second slow read follows with none between,
//! the smaller of the two joins. A single outlier, the first read or a later one, therefore moves nothing, and a statement
//! that is really slow is believed on its second slow read, one read later than before. A statement the plan sizes
//! wrongly (a join) runs slow every time and is not held back for longer than that.
//!
//! A build of the copy (the first one, or a rebuild) follows the same rule (`due`, #861): it starts when the savings
//! missed, with this read, pass its price. Until then the reads run on SQLite and add to the sum, so a small database
//! that asks one grouped question gets no copy and no triggers. A read that alone saves more than the build costs
//! waits for it.
//!
//! This is the ski-rental rule. Renting is running on SQLite, and each rented read costs its saving;
//! buying is the build or the catch-up, paid in the background. Buying once the rent paid has reached the price
//! costs at most the price twice plus one read (the rent paid, which is below the price plus the read that starts
//! the work, plus the price) where the best choice in hindsight costs the smaller of the two: never to buy, or
//! to buy first.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::params_from_iter;

use crate::{Connection, Result, Value};

/// The cost constants. They come from the calibration study (`bench/route-calibration/`, #616). Until
/// its timed run is committed they are the numbers of the 2026-12-01 laptop run of #22 (TPC-H SF1 and
/// one million agent-memory rows, DuckDB on 2 threads), reduced as the comments say.
pub(crate) mod cost {
    /// SQLite, one row scanned or fetched through an index and its table, with an aggregate or sort
    /// on top: `mem-agent-kind` 410 to 521 ms over 1,000,000 rows, `tpch-q1` 3283 ms over 6,001,215.
    pub const SQLITE_NS_PER_ROW: f64 = 450.0;
    /// SQLite, one row of a scan that stays inside a covering index (`count(*)`): `mem-count`,
    /// 4.1 ms over 1,000,000 rows.
    pub const SQLITE_NS_PER_COVERED_ROW: f64 = 4.0;
    /// DuckDB, one row of a table it reads (a full scan: the copy has no index): `mem-agent-kind`
    /// 7.4 ms over 1,000,000 rows, `tpch-q1` 52 ms over 6,001,215.
    pub const DUCK_NS_PER_ROW: f64 = 8.0;
    /// SQLite, what a statement costs on an empty table (prepare, step, rows out): the fastest
    /// lookups, 0.03 ms.
    pub const SQLITE_FIXED_NS: f64 = 30_000.0;
    /// DuckDB, what a statement costs on an empty table: prepare, the connection, the null-order
    /// setting, and turning the result back into SQLite's types. `mem-count` 0.509 ms, the fastest
    /// lookups on the copy 0.7 ms.
    pub const DUCK_FIXED_NS: f64 = 500_000.0;
    /// The wait to catch up when anything is pending: a base, a price for each row of the tables the
    /// statement reads (the copy deletes the changed rowids from a table with no index, so that scan
    /// grows with the table), and a price for each pending change (a log entry). From the kit
    /// `humemdb-route-catchup-20261218` (commit e3743840, EX63, 4 DuckDB threads, `bench/route-calibration`,
    /// humemdb#688): 36 cells of 100 to 1,000,000 inserts, updates and a mix of deletes, updates and
    /// inserts at 1M and 10M rows, each the median of 3. The line over rows and changes is within a factor of
    /// 1.45 above and 1.39 below every cell (`bench/route-fit/fit_catchup.py` checks it). The per-change price
    /// is rounded up from 4.4 to 4.9 us measured above 10,000 changes. The wait of the unique-index count that
    /// follows a catch-up (`counts_agree`) is not in these cells and is not charged.
    ///
    /// The base is the least one: a catch-up ends with commits that wait for the disk, which took under 0.3 ms there
    /// and take many times that on another disk, so each database measures its own ([`super::CatchUpBase`]).
    pub const CATCHUP_BASE_NS: f64 = 300_000.0;
    pub const CATCHUP_NS_PER_ROW: f64 = 2.3;
    pub const CATCHUP_NS_PER_CHANGE: f64 = 5_000.0;
    /// What a build of the copy takes, the first one or a rebuild: a base, and a price for each table, row, and
    /// byte of values that the copy holds (`analytics::copy_size`). It decides when a
    /// build starts (#877), and when a copy far behind is built again instead of caught up (#710). Fitted to the
    /// builds of `bench/route-fit/build-times.json`; `bench/route-fit/build_price.py` checks that each is within
    /// a factor of 2. Measured on efficiency cores: a slower host takes longer than the price says.
    pub const BUILD_BASE_NS: f64 = 78_000_000.0;
    pub const BUILD_NS_PER_TABLE: f64 = 10_000_000.0;
    pub const BUILD_NS_PER_ROW: f64 = 450.0;
    pub const BUILD_NS_PER_BYTE: f64 = 3.5;

    /// The wait to catch up `pending` changes on tables of `rows` rows in all, ns; zero when none are pending. `base` is
    /// what this database's catch-ups take beside their changes ([`super::CatchUpBase::ns`]).
    pub fn catchup_ns(base: f64, rows: f64, pending: i64) -> f64 {
        if pending > 0 {
            base + CATCHUP_NS_PER_ROW * rows + CATCHUP_NS_PER_CHANGE * pending as f64
        } else {
            0.0
        }
    }

    /// The price of building the copy of `tables` tables with `rows` rows and `bytes` of values in all, ns.
    pub fn build_ns(tables: f64, rows: f64, bytes: f64) -> f64 {
        BUILD_BASE_NS
            + BUILD_NS_PER_TABLE * tables
            + BUILD_NS_PER_ROW * rows.max(0.0)
            + BUILD_NS_PER_BYTE * bytes.max(0.0)
    }

    /// Whether building a new copy costs less than catching `pending` changes up on a copy of `tables` tables with
    /// `rows` rows and `bytes` of values in all (#710): the catch-up price above against the build price. The state step and
    /// the state the router reads decide with it, so the build that starts is the build that runs.
    pub fn rebuild_is_cheaper(tables: f64, rows: i64, bytes: f64, pending: i64) -> bool {
        let rows = rows.max(0) as f64;
        pending > 0 && catchup_ns(CATCHUP_BASE_NS, rows, pending) > build_ns(tables, rows, bytes)
    }

    /// Rows SQLite finds by an equality on an index with no statistics (its own default guess), and
    /// the share of a table a range on an index returns (its own default, one in four).
    pub const DEFAULT_EQ_ROWS: f64 = 10.0;
    pub const RANGE_SHARE: f64 = 0.25;

    /// The share of DuckDB's time that SQLite gets first for a read that may end early (`Estimate::may_end_early`,
    /// #947): such a read takes at most 1.25 times DuckDB's time, and at most 5 times SQLite's.
    pub const QUICK_SHARE: f64 = 0.25;
    /// How often that share halves for a shape whose reads did not end within it, down to 1/32: a shape that is always
    /// wide pays 3% and not 25%, until its judgement is made anew (1 to 32 s).
    pub const QUICK_HALVED_MAX: u32 = 3;
    /// The least time SQLite gets: a few rows by an index take 0.02 ms, whatever the share came down to.
    pub const QUICK_MIN_NS: f64 = 100_000.0;

    /// How far the price of a scan can be above what SQLite takes, and so how much more than DuckDB's own time a read may
    /// cost by the plan and still get SQLite's try (`Estimate::sqlite_first_ns`, #616): the price is that of a row that is
    /// grouped or sorted, and a row that a filter drops takes a ninth of it.
    pub const OVERPRICED: f64 = 9.0;
    /// The longest that DuckDB takes for a small read, ns: that of a window function over 10,000 rows. A try that is lost costs
    /// at most this.
    pub const SMALL_NS: f64 = 10e6;

    /// How long SQLite gets first, ns, when DuckDB takes `duck_ns` and the last `lost` reads of the shape did not end
    /// in their time.
    pub fn quick_ns(duck_ns: f64, lost: u32) -> f64 {
        (duck_ns * QUICK_SHARE / f64::from(1u32 << lost.min(QUICK_HALVED_MAX))).max(QUICK_MIN_NS)
    }
}

/// What the plan of one statement says.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Estimate {
    /// SQLite's predicted time, ns.
    pub sqlite_ns: f64,
    /// The rows of every table the statement reads, once each: what DuckDB scans.
    pub duck_rows: f64,
    /// The rows SQLite's plan touches, for the reason text.
    pub touched: f64,
    /// What this statement shape really took on DuckDB (a read with no changes to catch up), ns, when it was
    /// observed (#748); it replaces the prediction.
    pub duck_observed_ns: Option<f64>,
    /// `sqlite_ns` is the most the plan can take, and SQLite may end long before (#947): the statement starts from a
    /// search (a range, a `max` read from an index, the edges of one node), whose size the plan does not know, or it
    /// has a `LIMIT` or an `EXISTS`. A plan that starts from a whole table and has neither reads at least that table.
    pub may_end_early: bool,
    /// SQLite answers it with counts of whole tables, which no clock can stop: it gets no time first (#951).
    pub only_counts: bool,
    /// Another value in the statement could give another plan and another engine (#1072): it reads a table with a partial
    /// index, or one whose values `sqlite_stat4` counts, and DuckDB would win with the most common value. The estimate then
    /// holds only for the values it was made with: it is not remembered, and neither is what the read took.
    pub varies: bool,
    /// The statement hands out every row and column of one table (`parse::whole_table`, #985): SQLite is faster at that,
    /// whatever the times above say, since they hold no price for the values that are handed out.
    pub whole_table: bool,
}

/// What the router saw of one statement shape: the whole time of its reads on each engine, smoothed, ns.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) struct Observed {
    pub lite_ns: Option<f64>,
    pub duck_ns: Option<f64>,
    /// How many reads in a row did not end within the time that SQLite got first (#947).
    pub lost: u32,
    /// How many times in a row DuckDB took no less than SQLite's price for a read that was sent there (#616).
    pub beaten: u32,
    /// `duck_ns` kept the shape on SQLite for a whole judgement, so DuckDB runs it once more before it counts again (#616).
    pub stale: bool,
}

/// A new observation joins the smoothed one with this weight (one slow outlier moves the figure by half).
pub(crate) const OBSERVED_WEIGHT: f64 = 0.5;

pub(crate) fn smooth(old: Option<f64>, new: f64) -> f64 {
    old.map_or(new, |o| o + OBSERVED_WEIGHT * (new - o))
}

impl Estimate {
    /// The estimate with what was seen: SQLite takes at least what it took (the plan's prediction can be far below
    /// the real time, as for a join the plan cannot size), and DuckDB takes what it took.
    pub fn with_observed(mut self, seen: Observed) -> Estimate {
        if let Some(lite) = seen.lite_ns {
            self.sqlite_ns = self.sqlite_ns.max(lite - cost::SQLITE_FIXED_NS);
        }
        self.duck_observed_ns = seen.duck_ns;
        self
    }

    /// DuckDB's time for this statement with no changes to catch up, ns: observed, else predicted.
    pub fn duck_ns(&self) -> f64 {
        self.duck_observed_ns
            .unwrap_or(cost::DUCK_FIXED_NS + self.duck_rows * cost::DUCK_NS_PER_ROW)
    }
}

/// For each index in `sqlite_stat4`, how many rows its most common value has: one number for the first column, the next
/// for the first two, and so on. SQLite keeps the most common values among its samples, so this is the largest count. NULL
/// does not count: no `=` finds it, and a column that is mostly empty would look like one with a very common value.
#[derive(Debug, Default)]
pub(crate) struct Skew {
    rows: HashMap<String, Vec<f64>>,
    tables: HashSet<String>,
}

/// How long the counts are kept: a second `ANALYZE` changes no schema version.
const SKEW_KEPT: std::time::Duration = std::time::Duration::from_secs(1);

impl Skew {
    fn read(c: &Connection) -> Result<Skew> {
        let mut skew = Skew::default();
        let there: bool = c.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = 'sqlite_stat4')",
            [],
            |r| r.get(0),
        )?;
        if !there {
            return Ok(skew);
        }
        // a sample is a row in SQLite's record format: the length of its header, then the type of each column (0 is NULL)
        let mut st = c.conn.prepare(
            "SELECT lower(tbl), idx, neq, substr(sample, 2, 1) = x'00' FROM main.sqlite_stat4 \
             WHERE tbl IS NOT NULL AND idx IS NOT NULL AND neq IS NOT NULL AND sample IS NOT NULL",
        )?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let (table, index, counts, null): (String, String, String, bool) =
                (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            skew.tables.insert(table);
            if null {
                continue;
            }
            let most = skew.rows.entry(index.to_lowercase()).or_default();
            for (at, n) in counts.split_whitespace().enumerate() {
                let n: f64 = n.parse().unwrap_or(0.0);
                match most.get_mut(at) {
                    Some(m) => *m = m.max(n),
                    None => most.push(n),
                }
            }
        }
        Ok(skew)
    }
}

impl Estimate {
    /// How long SQLite gets first for a read that goes to DuckDB, ns, when the last `lost` tries did not end in their time.
    ///
    /// * A read that may end early gets a share (`cost::quick_ns`, #947).
    /// * A small one gets as long as DuckDB took for it, once in a judgement (#616). DuckDB has a cost for each statement
    ///   that no row pays for, and it is known only once the statement ran there. With few rows it is most of the time, and
    ///   the price per row is too rough to say which engine wins. A try that is lost costs one more read of the same length in
    ///   each judgement, and one that is won keeps the shape on SQLite for the judgement, or until it does not end in that time.
    pub fn sqlite_first_ns(&self, lost: u32) -> Option<f64> {
        if self.may_end_early {
            return Some(cost::quick_ns(self.duck_ns(), lost));
        }
        self.duck_observed_ns
            .filter(|duck| lost == 0 && !self.only_counts && *duck <= cost::SMALL_NS)
            .filter(|duck| self.sqlite_ns <= duck * cost::OVERPRICED)
    }
}

/// The two sides of the rule.
#[derive(Debug, PartialEq)]
pub(crate) struct Verdict {
    /// DuckDB answers this read now: the copy is fresh, or this read saves more than the catch-up costs.
    pub duckdb: bool,
    /// SQLite answers this read, and the catch-up starts in the background: the savings missed before, with
    /// this one, are more than its price, and this read alone does not repay it.
    pub catch_up: bool,
    pub reason: String,
    /// What DuckDB would save on this statement with a fresh copy, ns: positive means that the
    /// statement is worth adding to `Missed` when it ran on SQLite.
    pub saving: f64,
}

/// The savings of the reads that ran on SQLite although DuckDB would have won with a fresh copy, ns.
/// One number for the database, since the catch-up is one watermark for every table. It starts at zero
/// when the database is opened (a lost sum only delays one catch-up), it only changes on a read, so a
/// workload that stops reading changes nothing, and it is atomic so that the read path takes no lock.
#[derive(Debug, Default)]
pub(crate) struct Missed(AtomicU64);

impl Missed {
    pub(crate) fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::Relaxed))
    }

    pub(crate) fn add(&self, ns: f64) {
        let mut now = self.0.load(Ordering::Relaxed);
        while let Err(seen) = self.0.compare_exchange_weak(
            now,
            (f64::from_bits(now) + ns).to_bits(),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            now = seen;
        }
    }

    pub(crate) fn reset(&self) {
        self.0.store(0.0f64.to_bits(), Ordering::Relaxed);
    }
}

/// The one rule for background work on the copy (a build or a catch-up) that costs `price`, ns: it is due when the
/// savings missed before a read, with that read's own, pass the price, and `debt` more prices when the last work went
/// unused (`Memo::backoff`, #748).
pub(crate) fn due(saving: f64, missed: f64, price: f64, debt: f64) -> bool {
    saving + missed > price * (1.0 + debt)
}

/// What a catch-up of this database takes beside its rows and changes, measured: the waits for the disk, which differ
/// by 50 times from one disk to another. It is the lower of the last two, so that a single slow one changes nothing, and
/// never under the price of the calibration.
#[derive(Default)]
pub(crate) struct CatchUpBase([std::sync::atomic::AtomicU64; 2]);

impl CatchUpBase {
    /// More changes than this say only what the disk takes at most: their own time differs too much, by how wide the
    /// rows are.
    const FEW: i64 = 1000;
    /// No more than this, ns: one long wait for another program's write is no slow disk.
    const MOST: f64 = 100e6;

    /// A catch-up of `changes` changes on a copy of `rows` rows took `ns`. A wait for another program's write is in it,
    /// as a read that catches up waits for that too.
    pub fn add(&self, ns: f64, rows: i64, changes: i64) {
        use std::sync::atomic::Ordering::Relaxed;
        let own = if changes <= Self::FEW {
            ns - cost::CATCHUP_NS_PER_ROW * rows.max(0) as f64
                - cost::CATCHUP_NS_PER_CHANGE * changes as f64
        } else if ns < self.ns() {
            ns
        } else {
            return;
        };
        let own = own.clamp(0.0, Self::MOST) as u64;
        self.0[0].store(self.0[1].swap(own, Relaxed), Relaxed);
    }

    pub fn ns(&self) -> f64 {
        use std::sync::atomic::Ordering::Relaxed;
        let least = self.0[0].load(Relaxed).min(self.0[1].load(Relaxed));
        (least as f64).max(cost::CATCHUP_BASE_NS)
    }
}

/// W2. DuckDB answers when this read alone saves more than the wait to catch up (no read waits for a catch-up that
/// it does not repay itself, #748). Otherwise SQLite answers; when the savings missed before it, with this one, pass
/// the wait, the catch-up starts in the background (`catch_up`) and the reads after it find a fresh copy. A
/// statement that DuckDB would not win with a fresh copy never goes there or starts a catch-up, whatever was missed.
/// The caller adds a positive `saving` to `Missed` when this says SQLite, and resets it when a catch-up starts.
/// `base` is [`CatchUpBase::ns`], and is not read when nothing is pending.
pub(crate) fn decide(e: &Estimate, pending: i64, missed: f64, base: f64) -> Verdict {
    if e.whole_table {
        return Verdict {
            duckdb: false,
            catch_up: false,
            reason: "SQLite is enough: the statement hands out every column of one table, which SQLite does faster"
                .into(),
            saving: 0.0,
        };
    }
    let duck_ns = e.duck_ns();
    let saving = cost::SQLITE_FIXED_NS + e.sqlite_ns - duck_ns;
    let wait = cost::catchup_ns(base, e.duck_rows, pending);
    let duckdb = saving > 0.0 && saving > wait;
    let catch_up = !duckdb && pending > 0 && saving > 0.0 && due(saving, missed, wait, 0.0);
    let ms = |ns: f64| ns / 1e6;
    let (head, tail) = if duckdb {
        ("DuckDB pays", "exceeds")
    } else if catch_up {
        (
            "SQLite answers while the copy catches up in the background",
            "exceeds",
        )
    } else {
        ("SQLite is enough", "does not exceed")
    };
    let reason = format!(
        "{head}: SQLite's plan touches about {:.0} rows (predicted {:.2} ms plus its fixed cost), DuckDB scans {:.0} rows (predicted {:.2} ms), \
         the copy has {pending} changes to catch up (predicted wait {:.2} ms); predicted saving {:.2} ms plus {:.2} ms missed before {tail} the wait",
        e.touched,
        ms(e.sqlite_ns),
        e.duck_rows,
        ms(duck_ns),
        ms(wait),
        ms(saving),
        ms(missed),
    );
    Verdict {
        duckdb,
        catch_up,
        reason,
        saving,
    }
}

/// One step of the plan that reads a table.
#[derive(Debug, PartialEq)]
struct Step {
    /// The name in the plan: a table or its alias.
    name: String,
    search: bool,
    covering: bool,
    /// `None` for a scan, the rowid (an `INTEGER PRIMARY KEY`), or an automatic index.
    index: Option<String>,
    rowid: bool,
    /// Equality columns, and whether a range follows them.
    eq: usize,
    range: bool,
    /// An `EXISTS` that SQLite runs as a join: the loop ends at the first row, so what follows runs once.
    first_only: bool,
}

fn parse(detail: &str) -> Option<Step> {
    let (search, rest) = if let Some(r) = detail.strip_prefix("SEARCH ") {
        (true, r)
    } else {
        (false, detail.strip_prefix("SCAN ")?)
    };
    let (head, constraint) = match rest.rfind(" (") {
        Some(at) if search && rest.ends_with(')') => (&rest[..at], &rest[at + 2..rest.len() - 1]),
        _ => (rest, ""),
    };
    let (name, using) = head.split_once(" USING ").unwrap_or((head, ""));
    let (name, first_only) = match name.strip_suffix(" EXISTS") {
        Some(name) => (name, true),
        None => (name, false),
    };
    // a table behind its schema, where a `WITH` has its name too
    let name = name.strip_prefix("main.").unwrap_or(name);
    let name = name
        .split(" AS ")
        .next()
        .unwrap_or(name)
        .trim()
        .to_lowercase();
    let covering = using.contains("COVERING");
    let rowid = using.starts_with("INTEGER PRIMARY KEY");
    let index = using
        .split_once("INDEX ")
        .map(|(_, i)| i.trim().to_lowercase())
        .filter(|i| !using.contains("AUTOMATIC") && !i.is_empty());
    let (mut eq, mut range) = (0, false);
    for c in constraint.split(" AND ").filter(|c| !c.is_empty()) {
        if c.contains(">") || c.contains("<") {
            range = true;
        } else {
            eq += 1;
        }
    }
    Some(Step {
        name,
        search,
        covering,
        index,
        rowid,
        eq,
        range,
        first_only,
    })
}

/// Words of the statement, lowercase, to resolve an alias in the plan to its table.
fn words(sql: &str) -> Vec<String> {
    sql.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn resolve(name: &str, tables: &HashSet<String>, words: &[String]) -> Option<String> {
    if tables.contains(name) {
        return Some(name.to_string());
    }
    // `<table> alias` or `<table> AS alias`
    words.windows(3).enumerate().find_map(|(i, w)| {
        let hit = |t: &str, a: &str| tables.contains(t) && a == name;
        if hit(&w[0], &w[1]) || (w[1] == "as" && hit(&w[0], &w[2])) {
            Some(w[0].clone())
        } else if i + 2 == words.len() - 1 && hit(&w[1], &w[2]) {
            Some(w[1].clone())
        } else {
            None
        }
    })
}

/// A name of SQLite's hidden key that no column of `table` takes (`rowid`, `_rowid_` and `oid` all
/// name the column when there is one), or `None` when every one is taken.
fn rowid_alias(
    c: &Connection,
    table: &str,
    facts: &crate::routing::Facts,
) -> Result<Option<&'static str>> {
    if let Some(known) = crate::lock(&facts.rowid_alias).get(table) {
        return Ok(*known);
    }
    let mut st = c
        .conn
        .prepare_cached("SELECT lower(name) FROM temp.pragma_table_xinfo(?1, 'main')")?;
    let mut names = HashSet::new();
    let mut rows = st.query([table])?;
    while let Some(r) = rows.next()? {
        names.insert(r.get::<_, String>(0)?);
    }
    let alias = ["rowid", "_rowid_", "oid"]
        .into_iter()
        .find(|a| !names.contains(*a));
    crate::lock(&facts.rowid_alias).insert(table.to_string(), alias);
    Ok(alias)
}

/// Why a read whose facts are older than the schema it would run on stays on SQLite. A background build of the copy
/// changes the schema when it starts (its change log and triggers), so a read at that moment can meet it.
pub(crate) const SCHEMA_MOVED: &str = "SQLite: the schema changed while the statement was checked";

/// The plan of `sql` read as a cost estimate, `None` when it names something that cannot be sized, or
/// [`SCHEMA_MOVED`]: says nothing about the statement, so it is not remembered. SQLite runs the read in both cases.
pub(crate) fn estimate(
    c: &Connection,
    sql: &str,
    params: &[Value],
    facts: &crate::routing::Facts,
) -> Result<std::result::Result<Option<Estimate>, &'static str>> {
    // the facts are read before this snapshot: a schema that changed since is not sized from them
    let version: i64 = crate::analytics::row_cached(c, "PRAGMA schema_version", [], |r| r.get(0))?;
    if version != facts.version {
        return Ok(Err(SCHEMA_MOVED));
    }
    let tables = &facts.tables;

    // statistics: table rows, and rows per prefix of each index
    let mut stats: HashMap<(String, String), Vec<f64>> = HashMap::new();
    let mut table_rows: HashMap<String, f64> = HashMap::new();
    let has_stat1: bool = crate::analytics::row_cached(
        c,
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = 'sqlite_stat1')",
        [],
        |r| r.get(0),
    )?;
    if has_stat1 {
        let mut st = c.conn.prepare_cached(
            "SELECT lower(tbl), lower(coalesce(idx, '')), stat FROM main.sqlite_stat1",
        )?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let (t, i, s): (String, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
            let nums: Vec<f64> = s
                .split_whitespace()
                .filter_map(|n| n.parse().ok())
                .collect();
            if let Some(first) = nums.first() {
                let e = table_rows.entry(t.clone()).or_insert(0.0);
                *e = e.max(*first);
                stats.insert((t, i), nums);
            }
        }
    }

    let has_values = !params.is_empty() || crate::routing::has_masked_value(sql);
    let skew = if has_stat1 && has_values {
        let mut slot = crate::lock(&facts.skew);
        match slot.as_ref() {
            Some((at, skew)) if at.elapsed() < SKEW_KEPT => skew.clone(),
            _ => {
                let skew = Arc::new(Skew::read(c)?);
                *slot = Some((std::time::Instant::now(), skew.clone()));
                skew
            }
        }
    } else {
        Default::default()
    };

    // an `EXPLAIN` opens no transaction, so a kept one never sees that the schema changed: the version in its text gives
    // each schema its own statement (the query above has made this connection read the new schema)
    let mut plan = c
        .conn
        .prepare_cached(&format!("EXPLAIN QUERY PLAN /* {version} */ {sql}"))?;
    let mut rows = plan.query(params_from_iter(params.iter()))?;
    // the steps by parent: the steps of one parent are one nested loop
    let mut groups: BTreeMap<i64, Vec<Step>> = BTreeMap::new();
    // the subqueries that the plan makes rows of, each under its parent, which is also that of the step that reads it
    let mut made: HashSet<(i64, String)> = HashSet::new();
    while let Some(r) = rows.next()? {
        let (parent, detail): (i64, String) = (r.get(1)?, r.get(3)?);
        let subquery = ["CO-ROUTINE ", "MATERIALIZE "]
            .iter()
            .find_map(|head| detail.strip_prefix(head));
        if let Some(name) = subquery {
            made.insert((parent, name.trim().to_lowercase()));
        } else if let Some(step) = parse(&detail) {
            groups.entry(parent).or_default().push(step);
        }
    }
    drop(rows);
    drop(plan);

    let words = words(sql);
    let made_names: HashSet<String> = made.iter().map(|(_, name)| name.clone()).collect();
    let mut est = Estimate::default();
    let mut read: HashSet<String> = HashSet::new();
    if groups.is_empty() {
        return Ok(Ok(None));
    }
    // the rows of a subquery are counted where it reads them; how many it hands on is not in the plan, so a join with it
    // counts as if that was one, which keeps the read on SQLite when in doubt
    groups.retain(|parent, steps| {
        steps.retain(|s| !made.contains(&(*parent, s.name.clone())));
        !steps.is_empty()
    });
    // a limit over a sort reads all of its input and is tried in vain; the sort may be of a short range, which the plan
    // does not tell, and a shape that is always wide soon pays 1/32 of DuckDB's time
    est.may_end_early = words.iter().any(|w| w == "limit" || w == "exists")
        || groups.values().all(|steps| steps[0].search);
    // SQLite counts a whole table in one instruction, which no clock can stop: a statement that does that and loops over
    // nothing else gets no time first, a `LIMIT` or not (#951)
    if words.iter().any(|w| w == "count") {
        let ops: Vec<String> = c
            .prepare(&format!("EXPLAIN {sql}"))?
            .query_map(params_from_iter(params.iter()), |r| r.get(1))?
            .collect::<rusqlite::Result<_>>()?;
        let loops = |op: &String| matches!(op.as_str(), "Next" | "Prev" | "VNext" | "SorterNext");
        est.only_counts = ops.iter().any(|op| op == "Count") && !ops.iter().any(loops);
        est.may_end_early &= !est.only_counts;
    }
    // the text is parsed again only where the plan is one scan
    est.whole_table = matches!(groups.values().next(), Some(steps) if groups.len() == 1
        && steps.len() == 1
        && !steps[0].search)
        && crate::routing::whole_table(sql, facts);
    // `x IS ?` finds NULL too, whose rows the counts leave out: it is judged for each value
    let is_value = words.iter().enumerate().any(|(i, w)| {
        let next = |n: usize| words.get(i + n).map(String::as_str);
        w == "is"
            && next(1) != Some("null")
            && (next(1) != Some("not") || next(2) == Some("distinct"))
    });
    let (mut by_value, mut most_common_ns) = (false, 0.0);
    for steps in groups.values() {
        let (mut loops, mut most_loops) = (1.0_f64, 1.0_f64);
        for s in steps {
            let Some(table) = resolve(&s.name, tables, &words) else {
                // a subquery that is read a second time, at another place of the plan, or under an alias (`FROM
                // recent AS r` of a table of `WITH`); and the one row of a `SELECT` without a table
                if resolve(&s.name, &made_names, &words).is_some() || s.name == "constant row" {
                    continue;
                }
                return Ok(Ok(None));
            };
            let n = match table_rows.get(&table) {
                Some(n) => *n,
                None => match rowid_alias(c, &table, facts)? {
                    // every alias shadowed by a column: no cheap count
                    None => return Ok(Ok(None)),
                    Some(alias) => match crate::analytics::row_cached(
                        c,
                        &format!(
                            "SELECT coalesce(max({alias}), 0) FROM main.\"{}\"",
                            table.replace('"', "\"\"")
                        ),
                        [],
                        |r| r.get::<_, i64>(0),
                    ) {
                        Ok(n) => n as f64,
                        // a WITHOUT ROWID table has no cheap count
                        Err(_) => return Ok(Ok(None)),
                    },
                },
            };
            let per_loop = if !s.search {
                n
            } else if s.rowid {
                if s.range { n * cost::RANGE_SHARE } else { 1.0 }
            } else {
                let by_index = s
                    .index
                    .as_ref()
                    .and_then(|i| stats.get(&(table.clone(), i.clone())));
                let base = match by_index {
                    Some(v) if s.eq > 0 => v.get(s.eq).copied().unwrap_or(1.0),
                    None if s.eq > 0 => cost::DEFAULT_EQ_ROWS,
                    _ => n,
                };
                if s.range {
                    base * cost::RANGE_SHARE
                } else {
                    base
                }
            };
            let per_loop = per_loop.min(n).max(0.0);
            // the same step for the most common value. One row by its rowid is one row for each value. A partial index serves
            // some values only, and a range can be any part of the table
            let one_row = s.search && s.rowid && !s.range;
            let in_part = s.index.as_ref().is_some_and(|i| facts.partial.contains(i));
            let common = s.index.as_ref().and_then(|i| skew.rows.get(i));
            let most_per_loop = if in_part || (s.search && s.range) {
                n.max(per_loop)
            } else if let (Some(v), true) = (common, s.search && s.eq > 0) {
                v.get(s.eq - 1).copied().unwrap_or(1.0).max(per_loop)
            } else {
                per_loop
            };
            by_value |= has_values
                && !one_row
                && (facts.partial_tables.contains(&table) || skew.tables.contains(&table));
            let row_ns = if s.covering && !s.search {
                cost::SQLITE_NS_PER_COVERED_ROW
            } else {
                cost::SQLITE_NS_PER_ROW
            };
            est.touched += loops * per_loop;
            est.sqlite_ns += loops * per_loop * row_ns;
            let most_row_ns = if most_per_loop > per_loop || in_part {
                cost::SQLITE_NS_PER_ROW
            } else {
                row_ns
            };
            most_common_ns += most_loops * most_per_loop * most_row_ns;
            if !s.first_only {
                loops *= per_loop.max(1.0);
                most_loops *= most_per_loop.max(1.0);
            }
            if read.insert(table) {
                est.duck_rows += n;
            }
        }
    }
    // a statement that stays on SQLite with the most common value stays there with every value: when SQLite picks another
    // plan for one, it is because it expects that plan to cost less
    est.varies = by_value
        && (is_value || {
            let most_common = Estimate {
                sqlite_ns: most_common_ns,
                ..est.clone()
            };
            decide(&most_common, 0, 0.0, 0.0).duckdb
        });
    Ok(Ok(Some(est)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shape_that_is_always_wide_gets_less_and_less_time_first() {
        let ns: Vec<f64> = (0..6).map(|lost| cost::quick_ns(32e6, lost)).collect();
        assert_eq!(ns, [8e6, 4e6, 2e6, 1e6, 1e6, 1e6]);
        assert_eq!(cost::quick_ns(0.6e6, 9), cost::QUICK_MIN_NS);
    }

    #[test]
    fn a_small_read_gets_one_try_on_sqlite_once_duckdb_answered_it() {
        let read = |sqlite_ns, duck_observed_ns| Estimate {
            sqlite_ns,
            duck_observed_ns,
            ..heavy()
        };
        assert_eq!(read(9e6, None).sqlite_first_ns(0), None);
        assert_eq!(read(9e6, Some(3e6)).sqlite_first_ns(0), Some(3e6));
        assert_eq!(read(9e6, Some(3e6)).sqlite_first_ns(1), None);
        // a price far above DuckDB's time, and a read that is not small
        assert_eq!(read(28e6, Some(3e6)).sqlite_first_ns(0), None);
        assert_eq!(read(30e6, Some(11e6)).sqlite_first_ns(0), None);
        let counts = Estimate {
            only_counts: true,
            ..read(9e6, Some(3e6))
        };
        assert_eq!(counts.sqlite_first_ns(0), None);
        // one that may end early has its share, whatever it takes
        let early = Estimate {
            may_end_early: true,
            ..read(450e6, Some(40e6))
        };
        assert_eq!(early.sqlite_first_ns(0), Some(10e6));
        assert_eq!(early.sqlite_first_ns(1), Some(5e6));
    }

    /// Only a plan that starts from a whole table, with no `LIMIT` and no `EXISTS`, is sure to read what it says (#947).
    #[test]
    fn the_plan_says_which_reads_may_end_early() {
        let db = crate::Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, ts INTEGER, y INTEGER); CREATE INDEX t_ts ON t (ts); \
             CREATE TABLE k (id INTEGER PRIMARY KEY, n TEXT)",
        )
        .unwrap();
        for (sql, early) in [
            ("SELECT y, count(*) FROM t GROUP BY y", false),
            (
                "SELECT k.n, count(*) FROM t CROSS JOIN k ON k.id = t.y GROUP BY 1",
                false,
            ),
            ("SELECT * FROM t WHERE ts >= 5", true),
            ("SELECT y, count(*) FROM t WHERE id >= 5 GROUP BY y", true),
            ("SELECT * FROM t WHERE ts = 5", true),
            ("SELECT max(ts) FROM t", true),
            ("SELECT max(id) FROM t", true),
            ("SELECT * FROM t LIMIT 10", true),
            ("SELECT count(*) FROM t LIMIT 1", false),
            (
                "SELECT id, (SELECT count(*) FROM k) FROM t ORDER BY id LIMIT 10",
                true,
            ),
            ("SELECT * FROM t ORDER BY ts DESC LIMIT 10", true),
            (
                "SELECT * FROM k WHERE n = 'a' OR EXISTS (SELECT 1 FROM t WHERE t.y = k.id)",
                true,
            ),
        ] {
            let (_, facts) = db.facts().unwrap();
            let est = db
                .snapshot(|c| estimate(c, sql, &[], &facts))
                .unwrap()
                .unwrap()
                .unwrap_or_else(|| panic!("not sized: {sql}"));
            assert_eq!(est.may_end_early, early, "{sql}");
        }
        // SQLite runs this filter as a join and its plan says `SCAN t EXISTS`
        let sql = "SELECT count(*) FROM k WHERE EXISTS (SELECT 1 FROM t WHERE t.y = k.id)";
        let (_, facts) = db.facts().unwrap();
        let sized = db.snapshot(|c| estimate(c, sql, &[], &facts)).unwrap();
        assert!(sized.unwrap().is_some(), "not sized: {sql}");
    }

    /// A subquery that SQLite makes rows of is counted once, where it reads its tables, whatever its name is (#857).
    #[test]
    fn a_read_of_a_subquery_is_sized_by_what_the_subquery_reads() {
        let db = crate::Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE w (id INTEGER PRIMARY KEY, g INTEGER, n INTEGER); CREATE TABLE a (id INTEGER PRIMARY KEY, name TEXT); \
             WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 1000) INSERT INTO w SELECT i, i % 9, i FROM c; \
             INSERT INTO a SELECT id, 'a' FROM w WHERE id < 10",
        )
        .unwrap();
        let ranked =
            "SELECT g, id, row_number() OVER (PARTITION BY g ORDER BY id DESC) AS rn FROM w";
        let all = format!("{ranked} WHERE n > 0");
        // the rows it touches, and whether it may end early
        for (sql, touched, early) in [
            (
                format!("SELECT g, id FROM ({all}) q WHERE rn = 1"),
                1000.0,
                false,
            ),
            (
                format!("SELECT g, id FROM ({all}) AS q WHERE rn = 1"),
                1000.0,
                false,
            ),
            (
                format!("WITH q AS ({all}) SELECT g, id FROM q WHERE rn = 1"),
                1000.0,
                false,
            ),
            (all.clone(), 1000.0, false),
            // the subquery has the name of its table, or of the alias in it
            (
                format!("SELECT g, id FROM ({all}) w WHERE rn = 1"),
                1000.0,
                false,
            ),
            (
                format!("SELECT g, id FROM ({ranked} AS m) AS m WHERE rn = 1"),
                1000.0,
                false,
            ),
            // one lookup in `a`, however many rows `q` has
            (
                format!("SELECT a.name, q.id FROM ({all}) q JOIN a ON a.id = q.g WHERE rn = 1"),
                1001.0,
                false,
            ),
            // a range, whose size the plan does not know, may be short in a subquery too
            (
                format!("SELECT g, id FROM ({ranked} WHERE id > 900) q WHERE rn = 1"),
                1000.0 * cost::RANGE_SHARE,
                true,
            ),
        ] {
            let (_, facts) = db.facts().unwrap();
            let est = db
                .snapshot(|c| estimate(c, &sql, &[], &facts))
                .unwrap()
                .unwrap();
            let est = est.unwrap_or_else(|| panic!("not sized: {sql}"));
            assert_eq!((est.touched, est.may_end_early), (touched, early), "{sql}");
        }
    }

    /// Tables of `WITH` and compound selects are sized too, so that the automatic choice can send them to the copy
    /// (#857): under another name, read twice, and with the name of a table of the schema.
    #[test]
    fn a_read_with_with_or_a_compound_is_sized() {
        let db = crate::Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE w (id INTEGER PRIMARY KEY, g INTEGER, n INTEGER); CREATE INDEX w_g ON w (g); \
             CREATE TABLE a (id INTEGER PRIMARY KEY, g INTEGER); \
             WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 1000) INSERT INTO w SELECT i, i % 9, i FROM c; \
             INSERT INTO a SELECT id, g FROM w WHERE id < 101",
        )
        .unwrap();
        let grouped = "SELECT g, count(*) AS c FROM w GROUP BY g";
        for (sql, rows) in [
            (
                format!("WITH q AS ({grouped}) SELECT * FROM q AS x"),
                1000.0,
            ),
            (
                format!("WITH q AS ({grouped}) SELECT * FROM q x JOIN q AS y ON y.g = x.g"),
                1000.0,
            ),
            (
                format!(
                    "WITH q AS MATERIALIZED ({grouped}) SELECT (SELECT max(c) FROM q), x.g FROM q AS x"
                ),
                1000.0,
            ),
            (
                "WITH a AS (SELECT g FROM main.a GROUP BY g) SELECT * FROM a AS x, a".to_string(),
                100.0,
            ),
            (
                "WITH q AS (SELECT 1 AS one) SELECT one, n FROM q, w".to_string(),
                1000.0,
            ),
            (
                "SELECT g FROM w UNION SELECT g FROM a ORDER BY 1".to_string(),
                1100.0,
            ),
            (
                "SELECT g FROM w UNION ALL SELECT g FROM a UNION ALL SELECT 1".to_string(),
                1100.0,
            ),
            (
                "SELECT g FROM w INTERSECT SELECT g FROM a EXCEPT SELECT n FROM w".to_string(),
                1100.0,
            ),
        ] {
            let (_, facts) = db.facts().unwrap();
            let est = db
                .snapshot(|c| estimate(c, &sql, &[], &facts))
                .unwrap()
                .unwrap();
            let est = est.unwrap_or_else(|| panic!("not sized: {sql}"));
            assert_eq!(est.duck_rows, rows, "{sql}");
        }
    }

    /// A reader keeps its `EXPLAIN` prepared, and such a statement never notices that the writer changed the schema.
    #[test]
    fn an_index_made_or_dropped_after_the_first_estimate_changes_the_next_one() {
        let dir = std::env::temp_dir().join(format!("humemdb-plan-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = crate::Database::open(dir.join("p.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER, z INTEGER); \
             WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 20000) \
             INSERT INTO t SELECT n, n, n FROM c",
        )
        .unwrap();
        let touched = || {
            let (_, facts) = db.facts().unwrap();
            db.snapshot(|c| estimate(c, "SELECT z FROM t WHERE y = 5", &[], &facts))
                .unwrap()
                .expect("the facts are of this schema")
                .expect("the read can be sized")
                .touched
        };
        let scan = touched();
        assert_eq!(touched(), scan);
        db.execute_batch("CREATE INDEX i ON t(y)").unwrap();
        let search = touched();
        assert!(search < scan / 10.0, "scan {scan}, with the index {search}");
        assert_eq!(touched(), search);
        db.execute_batch("DROP INDEX i").unwrap();
        assert_eq!(touched(), scan);
        // facts read before the schema changed say nothing about whether the statement can be sized
        let (_, old) = db.facts().unwrap();
        db.execute_batch("CREATE TABLE other (x)").unwrap();
        let late = db.snapshot(|c| estimate(c, "SELECT z FROM t WHERE y = 5", &[], &old));
        assert_eq!(late.unwrap().err(), Some(SCHEMA_MOVED));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn plan_lines() {
        let s = parse("SEARCH memories USING COVERING INDEX ia (agent=? AND hits>?)").unwrap();
        assert_eq!(
            (s.name.as_str(), s.search, s.covering, s.eq, s.range),
            ("memories", true, true, 1, true)
        );
        assert_eq!(s.index.as_deref(), Some("ia"));
        let s = parse("SEARCH m USING INTEGER PRIMARY KEY (rowid=?)").unwrap();
        assert!(s.rowid && s.eq == 1 && !s.range);
        let s = parse("SCAN t USING COVERING INDEX i").unwrap();
        assert!(!s.search && s.covering);
        assert!(parse("USE TEMP B-TREE FOR ORDER BY").is_none());
        assert!(parse("SCAN CONSTANT ROW").is_some());
        // SQLite's join form of `WHERE EXISTS (...)`
        for line in ["SCAN t EXISTS", "SEARCH t EXISTS USING INDEX i (y=?)"] {
            let s = parse(line).unwrap();
            assert_eq!((s.name.as_str(), s.first_only), ("t", true), "{line}");
        }
    }

    fn heavy() -> Estimate {
        Estimate {
            sqlite_ns: 450e6,
            duck_rows: 1e6,
            touched: 1e6,
            duck_observed_ns: None,
            may_end_early: false,
            only_counts: false,
            varies: false,
            whole_table: false,
        }
    }

    fn lookup() -> Estimate {
        Estimate {
            sqlite_ns: 450.0,
            duck_rows: 1e6,
            touched: 1.0,
            duck_observed_ns: None,
            may_end_early: false,
            only_counts: false,
            varies: false,
            whole_table: false,
        }
    }

    #[test]
    fn the_rule() {
        assert!(decide(&heavy(), 0, 0.0, cost::CATCHUP_BASE_NS).duckdb);
        // 440 ms saved, 200 000 changes pending: 1 s of catch-up, so one read does not pay it
        assert!(!decide(&heavy(), 200_000, 0.0, cost::CATCHUP_BASE_NS).duckdb);
        // but with 600 ms missed before it, the sum does: the catch-up starts in the background, and this read
        // stays on SQLite (it never waits for a catch-up that it does not repay itself)
        let v = decide(&heavy(), 200_000, 600e6, cost::CATCHUP_BASE_NS);
        assert!(!v.duckdb && v.catch_up);
        // a catch-up that this read repays alone is waited for: 440 ms saved, 10 000 changes pending (50 ms)
        assert!(decide(&heavy(), 10_000, 0.0, cost::CATCHUP_BASE_NS).duckdb);
        // nothing pending: no catch-up to start
        assert!(!decide(&heavy(), 0, 0.0, cost::CATCHUP_BASE_NS).catch_up);
        assert!(!decide(&lookup(), 200_000, 1e12, cost::CATCHUP_BASE_NS).catch_up);
        // a read that DuckDB would not win never goes there, whatever was missed
        assert!(!decide(&lookup(), 0, 1e12, cost::CATCHUP_BASE_NS).duckdb);
        assert!(decide(&lookup(), 0, 0.0, cost::CATCHUP_BASE_NS).saving < 0.0);
    }

    #[test]
    fn the_wait_for_the_disk_is_measured() {
        let base = CatchUpBase::default();
        assert_eq!(base.ns(), cost::CATCHUP_BASE_NS);
        // one slow catch-up changes nothing, a second one does: 15 ms beside 10 changes
        base.add(15.05e6, 0, 10);
        assert_eq!(base.ns(), cost::CATCHUP_BASE_NS);
        base.add(18.35e6, 1_000_000, 10);
        assert_eq!(base.ns(), 15e6);
        // a read that saves 2 ms waited for a change at the calibrated price, and does not at the measured one
        let small = Estimate {
            sqlite_ns: 2.6e6,
            duck_rows: 1e4,
            ..heavy()
        };
        assert!(decide(&small, 1, 0.0, cost::CATCHUP_BASE_NS).duckdb);
        let v = decide(&small, 1, 0.0, base.ns());
        assert!(!v.duckdb && !v.catch_up && v.saving > 0.0);
        // the reads that miss it start one in the background together
        assert!(decide(&small, 1, 14e6, base.ns()).catch_up);
        // many changes at once say nothing of the disk, whether they were quick or slow for their number, until all of
        // them took less than the disk alone was thought to
        base.add(190e6, 0, 40_000);
        base.add(1.5e9, 0, 100_000);
        assert_eq!(base.ns(), 15e6);
        base.add(9e6, 0, 2_000);
        assert_eq!(base.ns(), 9e6);
        // a fast one brings the price down at once
        base.add(0.405e6, 0, 1);
        assert_eq!(base.ns(), 0.4e6);
        // two that waited 3 s for another program's write count as 100 ms
        base.add(3e9, 0, 1);
        base.add(3e9, 0, 1);
        assert_eq!(base.ns(), 100e6);
    }

    #[test]
    fn what_the_reads_took_replaces_the_prediction() {
        // a plan that sizes a join at 1 ms; SQLite really took 600 ms and DuckDB 20 ms
        let guess = Estimate {
            sqlite_ns: 1e6,
            duck_rows: 1e6,
            touched: 10.0,
            duck_observed_ns: None,
            may_end_early: false,
            only_counts: false,
            varies: false,
            whole_table: false,
        };
        // predicted: no saving at all, so it never leaves SQLite, whatever is missed
        assert!(guess.clone().duck_ns() > cost::SQLITE_FIXED_NS + guess.sqlite_ns);
        assert!(!decide(&guess, 0, 1e12, cost::CATCHUP_BASE_NS).duckdb);
        // observed: SQLite 600 ms, DuckDB 20 ms
        let seen = guess.clone().with_observed(Observed {
            lite_ns: Some(600e6),
            duck_ns: Some(20e6),
            lost: 0,
            beaten: 0,
            stale: false,
        });
        assert!((decide(&seen, 0, 0.0, cost::CATCHUP_BASE_NS).saving - 580e6).abs() < 1.0);
        // the catch-up of 100,000 changes (0.5 s) is repaid by one such read, and is not by a read that saved 100 ms
        assert!(decide(&seen, 100_000, 0.0, cost::CATCHUP_BASE_NS).duckdb);
        let small = guess.with_observed(Observed {
            lite_ns: Some(120e6),
            duck_ns: Some(20e6),
            lost: 0,
            beaten: 0,
            stale: false,
        });
        assert!(!decide(&small, 100_000, 0.0, cost::CATCHUP_BASE_NS).duckdb);
        // DuckDB took longer than SQLite: no saving, the choice comes back to SQLite
        let worse = seen.with_observed(Observed {
            lite_ns: Some(600e6),
            duck_ns: Some(900e6),
            lost: 0,
            beaten: 0,
            stale: false,
        });
        assert!(
            decide(&worse, 0, 1e12, cost::CATCHUP_BASE_NS).saving < 0.0
                && !decide(&worse, 0, 1e12, cost::CATCHUP_BASE_NS).duckdb
        );
    }

    #[test]
    fn a_new_time_moves_the_smoothed_one_by_half() {
        assert_eq!(smooth(None, 10.0), 10.0);
        assert_eq!(smooth(Some(10.0), 30.0), 20.0);
        // one slow outlier among cheap reads leaves the figure at half of it
        assert_eq!(smooth(Some(1.0), 1001.0), 501.0);
    }

    /// The rule run on a sequence of reads with the same backlog, no clock: the time the reads and the
    /// catch-up take, in ns. `Missed` is the one the router uses.
    fn run(reads: &[Estimate], mut pending: i64) -> f64 {
        let missed = Missed::default();
        let mut total = 0.0;
        for e in reads {
            let v = decide(e, pending, missed.get(), cost::CATCHUP_BASE_NS);
            let duck = cost::DUCK_FIXED_NS + e.duck_rows * cost::DUCK_NS_PER_ROW;
            if v.catch_up {
                // in the background: its price is paid, and this read runs on SQLite
                total += cost::catchup_ns(cost::CATCHUP_BASE_NS, e.duck_rows, pending)
                    + cost::SQLITE_FIXED_NS
                    + e.sqlite_ns;
                pending = 0;
                missed.reset();
            } else if v.duckdb {
                if pending > 0 {
                    total += cost::catchup_ns(cost::CATCHUP_BASE_NS, e.duck_rows, pending);
                    pending = 0;
                }
                missed.reset();
                total += duck;
            } else {
                if v.saving > 0.0 {
                    missed.add(v.saving);
                }
                total += cost::SQLITE_FIXED_NS + e.sqlite_ns;
            }
        }
        total
    }

    /// The best choice in hindsight: SQLite for every read, or the catch-up first and then the engine
    /// that is faster for each read.
    fn best(reads: &[Estimate], pending: i64) -> f64 {
        let sqlite: f64 = reads
            .iter()
            .map(|e| cost::SQLITE_FIXED_NS + e.sqlite_ns)
            .sum();
        let duck = |e: &Estimate| cost::DUCK_FIXED_NS + e.duck_rows * cost::DUCK_NS_PER_ROW;
        let wait = reads.first().map_or(0.0, |e| {
            cost::catchup_ns(cost::CATCHUP_BASE_NS, e.duck_rows, pending)
        });
        let first: f64 = wait
            + reads
                .iter()
                .map(|e| duck(e).min(cost::SQLITE_FIXED_NS + e.sqlite_ns))
                .sum::<f64>();
        sqlite.min(first)
    }

    /// The read that starts the catch-up runs on SQLite too (it never waits for the catch-up, #748): the rent paid
    /// is below the price plus that one read, so the bound is twice the best choice plus the longest read.
    fn slack(reads: &[Estimate]) -> f64 {
        reads
            .iter()
            .map(|e| cost::SQLITE_FIXED_NS + e.sqlite_ns)
            .fold(1.0, f64::max)
    }

    #[test]
    fn the_rule_never_costs_more_than_twice_the_best_choice() {
        // a backlog of 20 000 changes (0.1 s) and reads that each save 157 ms: the fourth pays it
        for pending in [1, 500, 20_000, 1_000_006] {
            for n in [1, 2, 3, 4, 5, 8, 40, 400] {
                let reads = vec![
                    Estimate {
                        sqlite_ns: 160e6,
                        duck_rows: 1e6,
                        touched: 1e6,
                        duck_observed_ns: None,
                        may_end_early: false,
                        only_counts: false,
                        varies: false,
                        whole_table: false,
                    };
                    n
                ];
                let (rule, best) = (run(&reads, pending), best(&reads, pending));
                assert!(
                    rule <= 2.0 * best + slack(&reads),
                    "{n} reads, {pending} pending: {rule} against {best}"
                );
            }
        }
        // heavy reads among cheap lookups
        let mut mixed = Vec::new();
        for k in 0..300 {
            mixed.push(if k % 10 == 0 { heavy() } else { lookup() });
        }
        for pending in [10, 20_000, 1_000_006] {
            assert!(run(&mixed, pending) <= 2.0 * best(&mixed, pending) + slack(&mixed));
        }
    }

    #[test]
    fn a_growing_backlog_is_caught_up_once_enough_was_missed() {
        // 1,000,006 changes pending: 5 s of catch-up (kit of #688); each heavy read saves 440 ms
        let missed = Missed::default();
        let mut reads = 0;
        loop {
            reads += 1;
            assert!(reads < 1000, "the copy is never caught up");
            let v = decide(&heavy(), 1_000_006, missed.get(), cost::CATCHUP_BASE_NS);
            if v.catch_up {
                break;
            }
            assert!(!v.duckdb);
            missed.add(v.saving);
        }
        // 5 s / 0.44 s: after about 12 reads, and not before the sum passes the wait
        assert!((10..15).contains(&reads), "{reads}");
    }

    #[test]
    fn small_reads_alone_never_trigger_a_catch_up() {
        let missed = Missed::default();
        for _ in 0..100_000 {
            let v = decide(&lookup(), 1_000_006, missed.get(), cost::CATCHUP_BASE_NS);
            assert!(!v.duckdb);
            if v.saving > 0.0 {
                missed.add(v.saving);
            }
        }
        assert_eq!(missed.get(), 0.0);
    }
}
