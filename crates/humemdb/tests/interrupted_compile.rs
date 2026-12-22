//! A check of `Options.progress` that says yes once, as Python's signal check does, while a Cypher statement is
//! compiled (#161): the statement fails as interrupted, and nothing it read in part is kept.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use humemdb::{Database, Options, Progress};

const SCHEMA: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE UNIQUE, born DATE, score INTEGER NOT NULL DEFAULT 7);
CREATE TABLE knows(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id), PRIMARY KEY (src, dst));
INSERT INTO person VALUES (1, 'ada', '1990-01-01', 1), (2, 'Bob', '2001-05-05', 2), (3, 'cleo', NULL, 3);
INSERT INTO knows VALUES (1, 2), (2, 3);
";

const QUERIES: &[&str] = &[
    "MATCH (p:person) WHERE p.name = 'ADA' RETURN p.name, p.born",
    "MATCH (a:person)-[:knows]->(b:person) RETURN a.name, b.name ORDER BY a.name, b.name",
    "MATCH (p:person {id: 1}) RETURN p.name = 'Ada', p.score + 1",
    "CREATE (p:person {id: 9, name: 'dee'}) RETURN p",
];

/// The calls of the check on this thread, and the one of them that says yes (0: none).
#[derive(Clone, Default)]
struct Once {
    calls: Arc<AtomicU64>,
    at: Arc<AtomicU64>,
}

impl Once {
    fn arm(&self, at: u64) {
        self.calls.store(0, Ordering::Relaxed);
        self.at.store(at, Ordering::Relaxed);
    }

    /// Whether the armed call came.
    fn disarm(&self) -> bool {
        let at = self.at.swap(0, Ordering::Relaxed);
        self.calls.load(Ordering::Relaxed) >= at
    }

    fn open(&self) -> Database {
        let (calls, at, me) = (
            self.calls.clone(),
            self.at.clone(),
            std::thread::current().id(),
        );
        let mut options = Options::default();
        options.progress = Some(Progress {
            every: 1,
            check: Arc::new(move || {
                std::thread::current().id() == me
                    && calls.fetch_add(1, Ordering::Relaxed) + 1 == at.load(Ordering::Relaxed)
            }),
        });
        let db = Database::open_in_memory_with(options).unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db
    }
}

fn answer(db: &Database, query: &str) -> String {
    match db.cypher(query, &[]) {
        Ok(r) => {
            // the notice of the missing traversal indexes comes once, with the first statement that succeeds
            let notices: Vec<_> = r
                .notices
                .iter()
                .filter(|n| !n.starts_with("the columns that join"))
                .collect();
            format!("{:?} {:?} {notices:?}", r.columns, r.to_values())
        }
        Err(e) => format!("error: {e}"),
    }
}

#[test]
fn a_yes_during_a_first_compile_fails_the_statement_and_keeps_nothing_partial() {
    let once = Once::default();
    let fresh = |first: &str, yes: u64| {
        let db = once.open();
        once.arm(yes);
        let got = answer(&db, first);
        let fired = yes > 0 && once.disarm();
        // the same statement again, then the others, on what the first compile left
        let after: Vec<String> = std::iter::once(&first)
            .chain(QUERIES)
            .map(|q| answer(&db, q))
            .collect();
        (fired, got, after)
    };
    let mut wrong = Vec::new();
    // two statements that compile the mapping first: the others then run on what they left
    for first in &QUERIES[..2] {
        let (_, _, want) = fresh(first, 0);
        for yes in 1.. {
            let (fired, got, after) = fresh(first, yes);
            if !fired {
                break;
            }
            if !got.contains("interrupted") {
                wrong.push(format!("{first}: yes at call {yes} was lost: {got}"));
            }
            if after != want && wrong.len() < 4000 {
                let at = after.iter().zip(&want).position(|(a, b)| a != b).unwrap();
                wrong.push(format!(
                    "{first}: after a yes at call {yes}, statement {at} answers {} and not {}",
                    after[at], want[at]
                ));
            }
        }
    }
    let total = wrong.len();
    wrong.truncate(6);
    assert!(total == 0, "{total} wrong, first ones: {wrong:#?}");
}

// a read whose program is in the cache runs on the short way, which must not run it again after a yes
#[test]
fn a_yes_during_a_cached_cypher_read_stops_it() {
    let once = Once::default();
    let db = once.open();
    let query = QUERIES[2];
    let want = answer(&db, query);
    assert!(!want.starts_with("error"), "{want}");
    for yes in 1.. {
        once.arm(yes);
        let got = answer(&db, query);
        if !once.disarm() {
            assert_eq!(got, want);
            assert!(yes > 1, "the check is never called");
            break;
        }
        assert!(
            got.contains("interrupted"),
            "yes at call {yes} was lost: {got}"
        );
    }
}
