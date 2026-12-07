//! The openCypher TCK scenarios that the version 0 subset covers, run on a subject, each with one
//! of the four outcomes of `docs/research/cypher-conformance-and-testing.md`.
//!
//! `tck/scope.jsonl` lists the scenarios (written by `tools/tck_scope.py`) and says which ones a
//! table per label set cannot hold. `tck/cases.jsonl` and `tck/fixtures.jsonl` (written by
//! `tools/tck_record.sh`) hold the others: each scenario's graph as tables and a mapping, and the
//! scenario's own expected rows or error in the tagged JSON of the README.
//!
//! The TCK outcomes map onto the case outcomes: passed is same answer or same error, failed is
//! wrong, unsupported is refused with a named fix, and not representable means that a table per
//! label set, built from the scenario's setup, cannot hold its graph.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::{
    Case, Expected, Fixture, Outcome, Response, Subject, canonical, judge, label_sets, parse_case,
    sort_label_lists,
};

/// The four TCK outcomes, in report order.
pub const OUTCOMES: [&str; 4] = ["passed", "failed", "unsupported", "not representable"];

pub fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tck")
}

fn read(name: &str) -> Result<String, String> {
    std::fs::read_to_string(dir().join(name)).map_err(|e| format!("tck/{name}: {e}"))
}

#[derive(Debug, Clone)]
pub struct Scenario {
    pub id: String,
    pub group: String,
    pub query: String,
    pub setup: bool,
    pub expects: String,
    /// Why a table per label set cannot hold the scenario's graph; empty when it can.
    pub not_representable: String,
}

#[derive(Debug, Clone)]
pub struct Listing {
    pub commit: String,
    pub scenarios_in_tck: u64,
    pub scenarios: Vec<Scenario>,
    /// `summary.json`, as written next to the listing.
    pub summary: Value,
}

fn field(v: &Value, key: &str) -> Result<String, String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("missing `{key}`"))
}

impl Listing {
    pub fn load() -> Result<Listing, String> {
        let summary: Value =
            serde_json::from_str(&read("summary.json")?).map_err(|e| e.to_string())?;
        let mut scenarios = Vec::new();
        for (n, line) in read("scope.jsonl")?.lines().enumerate() {
            let v: Value = serde_json::from_str(line)
                .map_err(|e| format!("scope.jsonl line {}: {e}", n + 1))?;
            scenarios.push(Scenario {
                id: field(&v, "id")?,
                group: field(&v, "group")?,
                query: field(&v, "query")?,
                setup: v.get("setup").and_then(Value::as_bool).unwrap_or(false),
                expects: field(&v, "expects")?,
                not_representable: field(&v, "not_representable")?,
            });
        }
        Ok(Listing {
            commit: field(&summary, "commit")?,
            scenarios_in_tck: summary
                .get("scenarios_in_tck")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            scenarios,
            summary,
        })
    }
}

/// One scenario as a case, with what the TCK's comparison adds to the judge of the suites.
#[derive(Debug, Clone)]
pub struct TckCase {
    pub case: Case,
    /// `ignoring element order for lists`: every list compares as a multiset.
    pub lists_unordered: bool,
    /// `the result should be empty` names no columns: only the rows count.
    pub columns_known: bool,
}

#[derive(Debug, Clone)]
pub struct Cases {
    pub fixtures: BTreeMap<String, Fixture>,
    pub cases: Vec<TckCase>,
    /// Scenarios whose exported graph a table per label set cannot hold, with the reason.
    pub not_representable: BTreeMap<String, String>,
}

impl Cases {
    pub fn load() -> Result<Cases, String> {
        let mut fixtures = BTreeMap::new();
        for (n, line) in read("fixtures.jsonl")?.lines().enumerate() {
            let at = |e: String| format!("fixtures.jsonl line {}: {e}", n + 1);
            let v: Value = serde_json::from_str(line).map_err(|e| at(e.to_string()))?;
            let name = field(&v, "name").map_err(at)?;
            fixtures.insert(
                name.clone(),
                Fixture {
                    name,
                    schema: field(&v, "schema").map_err(at)?,
                    data: field(&v, "data").map_err(at)?,
                    mapping: v.get("mapping").cloned().unwrap_or(Value::Null),
                },
            );
        }
        let mut cases = Vec::new();
        for (n, line) in read("cases.jsonl")?.lines().enumerate() {
            let at = |e: String| format!("cases.jsonl line {}: {e}", n + 1);
            let mut v: Value = serde_json::from_str(line).map_err(|e| at(e.to_string()))?;
            let lists_unordered = v["lists_unordered"].as_bool().unwrap_or(false);
            let columns_known = !v["expected"]["columns"].is_null();
            if !columns_known {
                v["expected"]["columns"] = Value::Array(Vec::new());
            }
            let case = parse_case(&v.to_string()).map_err(at)?;
            if !fixtures.contains_key(&case.fixture) {
                return Err(at(format!("no fixture {}", case.fixture)));
            }
            cases.push(TckCase {
                case,
                lists_unordered,
                columns_known,
            });
        }
        let mut not_representable = BTreeMap::new();
        for line in read("exported-not-representable.txt")?.lines() {
            let (id, why) = line
                .split_once('\t')
                .ok_or("exported-not-representable.txt: a line without a tab")?;
            not_representable.insert(id.to_owned(), why.to_owned());
        }
        Ok(Cases {
            fixtures,
            cases,
            not_representable,
        })
    }
}

/// Sort every list inside a value by its canonical text (`ignoring element order for lists`).
fn sort_lists(v: &mut Value) {
    match v {
        Value::Array(items) => {
            items.iter_mut().for_each(sort_lists);
            items.sort_by_key(canonical);
        }
        Value::Object(map) => map.values_mut().for_each(sort_lists),
        _ => {}
    }
}

/// The TCK's detail of an expected error (`NegativeIntegerArgument` of `runtime:
/// NegativeIntegerArgument`), or `None` when the TCK names none (`*`).
fn tck_detail(message: &str) -> Option<&str> {
    let d = message.rsplit_once(':').map_or(message, |(_, d)| d).trim();
    (!d.is_empty() && d != "*").then_some(d)
}

/// Judge one response the way the TCK compares: label lists sorted on both sides, lists as
/// multisets when the scenario says so, and only the rows when it names no columns. An error
/// that names the TCK's detail is the same error whatever its class, since Neo4j raises some
/// of them with another code than the TCK's (a negative `LIMIT` parameter is an
/// `ArgumentError` with `NegativeIntegerArgument`, where the TCK asks for a `SyntaxError`).
pub fn judge_tck(c: &TckCase, fixture: &Fixture, mut response: Response) -> (Outcome, String) {
    if let (Expected::Error { message, .. }, Response::Error { message: got, .. }) =
        (&c.case.expected, &response)
        && let Some(d) = tck_detail(message)
        && got.contains(d)
    {
        return (Outcome::SameError, d.to_owned());
    }
    let sets = label_sets(&fixture.mapping);
    let mut expected = c.case.expected.clone();
    let tidy = |rows: &mut Vec<Vec<Value>>| {
        for v in rows.iter_mut().flatten() {
            sort_label_lists(v, &sets);
            if c.lists_unordered {
                sort_lists(v);
            }
        }
    };
    if let Expected::Rows { columns, rows } = &mut expected {
        tidy(rows);
        if let (false, Response::Rows { columns: got, .. }) = (c.columns_known, &response) {
            columns.clone_from(got);
        }
    }
    if let Response::Rows { rows, .. } = &mut response {
        tidy(rows);
    }
    judge(&expected, &response, c.case.ordered)
}

/// The outcome of one scenario: its id, group, TCK outcome, and a short reason.
#[derive(Debug, Clone)]
pub struct ScenarioResult {
    pub id: String,
    pub group: String,
    pub outcome: &'static str,
    pub detail: String,
}

fn tck_outcome(o: Outcome) -> &'static str {
    match o {
        Outcome::SameAnswer | Outcome::SameError => "passed",
        Outcome::Wrong => "failed",
        Outcome::Refused => "unsupported",
    }
}

/// Run every scenario of the listing on the subject, in listing order. Scenarios that a table per
/// label set cannot hold are counted, not run.
pub fn run(subject: &mut dyn Subject) -> Result<Vec<ScenarioResult>, String> {
    let listing = Listing::load()?;
    let cases = Cases::load()?;
    let by_id: BTreeMap<&str, &TckCase> = cases
        .cases
        .iter()
        .map(|c| (c.case.id.as_str(), c))
        .collect();
    let mut out = Vec::with_capacity(listing.scenarios.len());
    for s in &listing.scenarios {
        let why = if s.not_representable.is_empty() {
            cases.not_representable.get(&s.id).cloned()
        } else {
            Some(s.not_representable.clone())
        };
        let (outcome, detail) = match (why, by_id.get(s.id.as_str())) {
            (Some(why), _) => ("not representable", why),
            (None, None) => return Err(format!("{}: no case in tck/cases.jsonl", s.id)),
            (None, Some(c)) => {
                let fixture = &cases.fixtures[&c.case.fixture];
                let db = fixture
                    .open()
                    .map_err(|e| format!("{}: fixture does not load: {e}", s.id))?;
                match catch_unwind(AssertUnwindSafe(|| subject.run(&c.case, fixture, &db))) {
                    Ok(r) => {
                        let (o, d) = judge_tck(c, fixture, r);
                        (tck_outcome(o), d)
                    }
                    Err(_) => ("failed", "the subject panicked".into()),
                }
            }
        };
        out.push(ScenarioResult {
            id: s.id.clone(),
            group: s.group.clone(),
            outcome,
            detail,
        });
    }
    let listed: BTreeSet<&str> = listing.scenarios.iter().map(|s| s.id.as_str()).collect();
    if let Some(extra) = by_id.keys().find(|id| !listed.contains(*id)) {
        return Err(format!(
            "{extra}: a case that tck/scope.jsonl does not list"
        ));
    }
    Ok(out)
}

/// The report of one run as JSON, one entry per scenario of the listing: `status` is `PASS`,
/// `FAIL`, or `SKIP`; a `SKIP` is a scenario that was refused (`unsupported`) or that a table per
/// label set cannot hold (`not representable`), and its `reason` says why. Nothing is left out.
pub fn report(l: &Listing, results: &[ScenarioResult]) -> serde_json::Value {
    let status = |o: &str| match o {
        "passed" => "PASS",
        "failed" => "FAIL",
        _ => "SKIP",
    };
    let mut totals = serde_json::Map::new();
    for st in ["PASS", "FAIL", "SKIP"] {
        let n = results.iter().filter(|r| status(r.outcome) == st).count();
        totals.insert(st.into(), n.into());
    }
    let scenarios: Vec<serde_json::Value> = results
        .iter()
        .map(|r| {
            serde_json::json!({
                "id": r.id,
                "group": r.group,
                "status": status(r.outcome),
                "outcome": r.outcome,
                "reason": r.detail,
            })
        })
        .collect();
    serde_json::json!({
        "tck": "https://github.com/opencypher/openCypher",
        "commit": l.commit,
        "scenarios_in_tck": l.scenarios_in_tck,
        "scenarios": scenarios.len(),
        "totals": totals,
        "results": scenarios,
    })
}

/// The scenarios that passed in the baseline (the `id`, `outcome`, `detail` lines of
/// `tests/tck-outcomes.tsv`) and do not pass now, or no longer exist: the regressions.
pub fn regressions(baseline: &str, results: &[ScenarioResult]) -> Vec<String> {
    let now: BTreeMap<&str, &ScenarioResult> = results.iter().map(|r| (r.id.as_str(), r)).collect();
    baseline
        .lines()
        .filter_map(|l| {
            let mut f = l.splitn(3, '\t');
            let (id, outcome) = (f.next()?, f.next()?);
            (outcome == "passed").then_some(id)
        })
        .filter_map(|id| match now.get(id) {
            Some(r) if r.outcome == "passed" => None,
            Some(r) => Some(format!(
                "{id}: passed in the baseline, now {}: {}",
                r.outcome, r.detail
            )),
            None => Some(format!("{id}: passed in the baseline, now missing")),
        })
        .collect()
}

/// Counts per TCK group, in the order of [`OUTCOMES`].
pub fn counts(results: &[ScenarioResult]) -> BTreeMap<String, [usize; 4]> {
    let mut t: BTreeMap<String, [usize; 4]> = BTreeMap::new();
    for r in results {
        let i = OUTCOMES.iter().position(|o| *o == r.outcome).unwrap_or(1);
        t.entry(r.group.clone()).or_default()[i] += 1;
    }
    t
}

/// One row per TCK group with the four counts, and the scenarios with a graph.
pub fn markdown(l: &Listing, results: &[ScenarioResult]) -> String {
    let mut s = format!(
        "openCypher at `{}`: {} of {} scenarios are in the version 0 subset (reads without a feature kept out of version 0).\n\n| group | scenarios | with a graph |",
        &l.commit[..12.min(l.commit.len())],
        l.scenarios.len(),
        l.scenarios_in_tck
    );
    for o in OUTCOMES {
        let _ = write!(s, " {o} |");
    }
    s.push_str("\n|---|---:|---:|---:|---:|---:|---:|\n");
    let mut graph: BTreeMap<&str, usize> = BTreeMap::new();
    for sc in &l.scenarios {
        *graph.entry(sc.group.as_str()).or_default() += usize::from(sc.setup);
    }
    let mut total = [0usize; 4];
    for (g, c) in counts(results) {
        let _ = writeln!(
            s,
            "| {g} | {} | {} | {} | {} | {} | {} |",
            c.iter().sum::<usize>(),
            graph.get(g.as_str()).copied().unwrap_or(0),
            c[0],
            c[1],
            c[2],
            c[3]
        );
        for (t, x) in total.iter_mut().zip(c) {
            *t += x;
        }
    }
    let _ = writeln!(
        s,
        "| **all** | {} | {} | {} | {} | {} | {} |",
        total.iter().sum::<usize>(),
        graph.values().sum::<usize>(),
        total[0],
        total[1],
        total[2],
        total[3]
    );
    s
}

#[cfg(test)]
mod tests {
    use super::{ScenarioResult, regressions, tck_detail};

    fn r(id: &str, outcome: &'static str) -> ScenarioResult {
        ScenarioResult {
            id: id.into(),
            group: "g".into(),
            outcome,
            detail: "why".into(),
        }
    }

    #[test]
    fn only_a_scenario_that_passed_and_does_not_pass_now_is_a_regression() {
        let baseline = "a\tpassed\t1 rows\nb\tpassed\tx\nc\tunsupported\ty\nd\tpassed\tz\n";
        let now = [
            r("a", "passed"),
            r("b", "failed"),
            r("c", "passed"),
            r("e", "failed"),
        ];
        let got = regressions(baseline, &now);
        assert_eq!(got.len(), 2, "{got:?}");
        assert!(got[0].starts_with("b: passed in the baseline, now failed"));
        assert!(got[1].starts_with("d: passed in the baseline, now missing"));
    }

    #[test]
    fn the_detail_is_the_part_after_the_phase() {
        assert_eq!(
            tck_detail("runtime: NegativeIntegerArgument"),
            Some("NegativeIntegerArgument")
        );
        assert_eq!(
            tck_detail("compile time: InvalidArgumentType"),
            Some("InvalidArgumentType")
        );
        assert_eq!(tck_detail("any time: *"), None);
    }
}
