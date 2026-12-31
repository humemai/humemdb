//! Transactions that stay open between HTTP requests. A read owns a snapshot, which can hold back
//! WAL checkpoints even while it is idle. A write owns the writer, so every other write waits for
//! it. Bound both by the time they can stay open, and the reads also by their number.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use humemdb::{Error, OwnedTransaction};
use serde_json::{Value as Json, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::api::{Failure, Server};
use crate::auth::{self, Access};
use crate::engine::Limits;

const MAX_READS: usize = 8;
const READ_IDLE: Duration = Duration::from_secs(10);
const READ_LIFETIME: Duration = Duration::from_secs(30);
/// How many ended write transactions the server remembers, and for how long, so that a caller who
/// lost a reply can ask what became of its transaction.
const REMEMBERED: usize = 1024;
const REMEMBER: Duration = Duration::from_secs(300);

/// The times a transaction may stay open.
#[derive(Debug, Clone, Copy)]
pub struct Times {
    /// Between two requests.
    pub idle: Duration,
    /// From begin to end.
    pub lifetime: Duration,
}

struct Held {
    /// `None` once a commit or rollback has taken it; the entry has left the registry by then.
    tx: Option<OwnedTransaction>,
    deadline: Instant,
    idle_until: Instant,
}

impl Held {
    fn expired(&self, now: Instant) -> bool {
        now >= self.idle_until || now >= self.deadline
    }
}

struct Entry {
    owner: Access,
    write: bool,
    idle: Duration,
    cancel: Arc<AtomicBool>,
    held: Mutex<Held>,
    /// A read's place among the readers, or a write's turn in the line of writes. It is dropped
    /// after the transaction, so the next one gets in once this one has let go of SQLite.
    _slot: OwnedSemaphorePermit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// The commit runs.
    Ending,
    Committed,
    RolledBack,
}

struct Ended {
    id: String,
    owner: Access,
    outcome: Outcome,
    at: Instant,
}

/// One lock for the open and the ended ones, so that an ID is always in one of the two.
#[derive(Default)]
struct Registry {
    open: HashMap<String, Arc<Entry>>,
    ended: VecDeque<Ended>,
}

impl Registry {
    /// Note what became of a write transaction. A read saves nothing, so nobody has to ask.
    fn note(&mut self, id: &str, entry: &Entry, outcome: Outcome) {
        if !entry.write {
            return;
        }
        let now = Instant::now();
        while self.ended.len() >= REMEMBERED
            || self
                .ended
                .front()
                .is_some_and(|e| now.duration_since(e.at) >= REMEMBER)
        {
            self.ended.pop_front();
        }
        self.ended.push_back(Ended {
            id: id.to_owned(),
            owner: entry.owner,
            outcome,
            at: now,
        });
    }

    fn settle(&mut self, id: &str, outcome: Outcome) {
        if let Some(ended) = self.ended.iter_mut().rev().find(|e| e.id == id) {
            ended.outcome = outcome;
        }
    }

    fn outcome(&self, owner: Access, id: &str) -> Option<Outcome> {
        self.ended
            .iter()
            .rev()
            .find(|e| e.id == id && e.owner == owner && e.at.elapsed() < REMEMBER)
            .map(|e| e.outcome)
    }

    /// Take an entry out, if it is still the one under this ID.
    fn retire(&mut self, id: &str, entry: &Arc<Entry>, outcome: Outcome) -> bool {
        let ours = self
            .open
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, entry));
        if ours {
            self.open.remove(id);
            self.note(id, entry, outcome);
        }
        ours
    }

    /// The error of a request on an ID that is not open.
    fn gone(&self, owner: Access, id: &str) -> Failure {
        match self.outcome(owner, id) {
            Some(Outcome::RolledBack) => rolled_back(),
            Some(Outcome::Committed) => Failure::new("misuse", "the transaction was committed"),
            Some(Outcome::Ending) => Failure::new("busy", "the transaction is being committed"),
            None => Failure::new(
                "not_found",
                "there is no open transaction with this ID, and the server knows no outcome for it",
            ),
        }
    }
}

fn rolled_back() -> Failure {
    Failure::new(
        "rolled_back",
        "rolled back: the transaction has ended and nothing of it was saved",
    )
    .fix("begin a new one and run its statements again")
}

pub struct Transactions {
    readers: Arc<Semaphore>,
    writes: Times,
    registry: Mutex<Registry>,
}

impl Transactions {
    pub fn new(writes: Times) -> Self {
        Self {
            readers: Arc::new(Semaphore::new(MAX_READS)),
            writes,
            registry: Mutex::default(),
        }
    }

    pub fn begin_read(&self, s: &Server, owner: Access) -> Result<(String, Times), Failure> {
        let slot = self
            .readers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Failure::new("busy", "too many open read transactions"))?;
        let _limits = s.limits.enter();
        let tx = s.db.begin_read().map_err(|e| s.failure(&e))?;
        let times = Times {
            idle: READ_IDLE,
            lifetime: READ_LIFETIME,
        };
        Ok((self.open(owner, false, tx, slot, times)?, times))
    }

    /// Take SQLite's write lock now (`BEGIN IMMEDIATE`), so that nothing later in the transaction
    /// has to wait for it. `turn` is the place in the line of writes, and the wait for the lock,
    /// which another process may hold, ends at `until`.
    pub fn begin_write(
        &self,
        s: &Server,
        owner: Access,
        turn: OwnedSemaphorePermit,
        until: Instant,
    ) -> Result<(String, Times), Failure> {
        let limits = Limits {
            time: until.saturating_duration_since(Instant::now()),
            ..s.limits
        };
        let tx = {
            let _limits = limits.enter();
            s.db.begin().map_err(|e| match e.code() {
                "busy" | "timeout" => Failure::new(
                    "busy",
                    "the writes before this one did not end in time; nothing was written",
                )
                .fix("send it again"),
                _ => s.failure(&e),
            })?
        };
        tx.leave_thread();
        Ok((self.open(owner, true, tx, turn, self.writes)?, self.writes))
    }

    fn open(
        &self,
        owner: Access,
        write: bool,
        tx: OwnedTransaction,
        slot: OwnedSemaphorePermit,
        times: Times,
    ) -> Result<String, Failure> {
        let id = auth::random()
            .map_err(|_| Failure::new("internal", "cannot create a transaction ID"))?;
        let now = Instant::now();
        let held = Mutex::new(Held {
            tx: Some(tx),
            deadline: now + times.lifetime,
            idle_until: now + times.idle,
        });
        let entry = Arc::new(Entry {
            owner,
            write,
            idle: times.idle,
            cancel: Arc::new(AtomicBool::new(false)),
            held,
            _slot: slot,
        });
        let mut registry = self.lock();
        if registry.open.contains_key(&id) {
            return Err(Failure::new("internal", "cannot allocate a transaction ID"));
        }
        registry.open.insert(id.clone(), entry);
        Ok(id)
    }

    /// Run `work` in the transaction. It gets whether the transaction writes, the flag that a
    /// rollback raises to stop it, and the limits of the request.
    pub fn run(
        &self,
        owner: Access,
        id: &str,
        mut limits: Limits,
        work: impl FnOnce(&OwnedTransaction, bool, &Arc<AtomicBool>, &Limits) -> Result<Json, Failure>,
    ) -> Result<Json, Failure> {
        let entry = self.find(owner, id)?;
        let mut held = self.take(&entry, id)?;
        limits.time = limits
            .time
            .min(held.deadline.saturating_duration_since(Instant::now()));
        let tx = held.tx.as_ref().expect("an open entry has its transaction");
        let result = {
            let _limits = limits.enter();
            work(tx, entry.write, &entry.cancel, &limits)
        };
        tx.leave_thread();
        // A write that SQLite rolled back by itself stays, as a block on a file does: what comes
        // next says so, and nothing runs outside the transaction.
        let over = !entry.write && !tx.is_open();
        let now = Instant::now();
        if now >= held.deadline || over {
            self.lock().retire(id, &entry, Outcome::RolledBack);
            if entry.write {
                return result.and_then(|_| Err(rolled_back()));
            }
        } else {
            held.idle_until = now + entry.idle;
        }
        result
    }

    /// Commit, or roll back. Asked again of a write that has ended, it answers from what the
    /// server remembers and runs nothing.
    pub fn end(&self, s: &Server, owner: Access, id: &str, rollback: bool) -> Result<(), Failure> {
        let mut registry = self.lock();
        let entry = registry
            .open
            .get(id)
            .filter(|entry| entry.owner == owner)
            .cloned();
        let Some(entry) = entry else {
            return match registry.outcome(owner, id) {
                Some(Outcome::RolledBack) if rollback => Ok(()),
                Some(Outcome::Committed) if !rollback => Ok(()),
                _ => Err(registry.gone(owner, id)),
            };
        };
        let mut held = match entry.held.try_lock() {
            Ok(held) => held,
            Err(_) if rollback => {
                // A cancelled client may still have a statement in flight. Invalidate the ID
                // immediately and stop it at the next engine progress check.
                entry.cancel.store(true, Ordering::Relaxed);
                registry.retire(id, &entry, Outcome::RolledBack);
                return Ok(());
            }
            Err(_) => {
                return Err(Failure::new(
                    "busy",
                    "a command is already running on this transaction",
                ));
            }
        };
        if held.expired(Instant::now()) {
            registry.retire(id, &entry, Outcome::RolledBack);
            return if rollback && entry.write {
                Ok(())
            } else {
                Err(registry.gone(owner, id))
            };
        }
        // a read has nothing to save: both endings drop its snapshot
        let commit = entry.write && !rollback;
        let outcome = if commit {
            Outcome::Ending
        } else {
            Outcome::RolledBack
        };
        registry.retire(id, &entry, outcome);
        drop(registry);
        let tx = held.tx.take().expect("an open entry has its transaction");
        if !commit {
            return Ok(());
        }
        // a commit that fails has rolled back
        let _writing = s.writes_now();
        let done: Result<(), Error> = tx.commit();
        self.lock().settle(
            id,
            match done {
                Ok(()) => Outcome::Committed,
                Err(_) => Outcome::RolledBack,
            },
        );
        done.map_err(|e| s.failure(&e))
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap()
    }

    fn find(&self, owner: Access, id: &str) -> Result<Arc<Entry>, Failure> {
        let registry = self.lock();
        registry
            .open
            .get(id)
            .filter(|entry| entry.owner == owner)
            .cloned()
            .ok_or_else(|| registry.gone(owner, id))
    }

    fn take<'a>(&self, entry: &'a Arc<Entry>, id: &str) -> Result<MutexGuard<'a, Held>, Failure> {
        // The reaper holds the registry while inspecting deadlines. Only a command can
        // hold the entry lock while we own the registry.
        let mut registry = self.lock();
        if !registry
            .open
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, entry))
        {
            return Err(registry.gone(entry.owner, id));
        }
        let held = entry.held.try_lock().map_err(|_| {
            Failure::new("busy", "a command is already running on this transaction")
        })?;
        if held.expired(Instant::now()) {
            registry.retire(id, entry, Outcome::RolledBack);
            return Err(registry.gone(entry.owner, id));
        }
        Ok(held)
    }

    fn expire(&self, now: Instant) {
        let mut registry = self.lock();
        let expired: Vec<_> = registry
            .open
            .iter()
            .filter(|(_, entry)| match entry.held.try_lock() {
                Ok(held) => held.expired(now),
                Err(TryLockError::WouldBlock) => false,
                Err(TryLockError::Poisoned(_)) => true,
            })
            .map(|(id, entry)| (id.clone(), entry.clone()))
            .collect();
        for (id, entry) in &expired {
            registry.retire(id, entry, Outcome::RolledBack);
        }
        // release the engine connections only after unlocking the registry
        drop(registry);
        drop(expired);
    }

    /// Roll back what is open: the server stops.
    pub fn clear(&self) {
        let open = std::mem::take(&mut self.lock().open);
        drop(open);
    }

    /// What `begin` says about a new transaction.
    pub fn opened((id, times): (String, Times)) -> Json {
        json!({
            "transaction": id,
            "idle_timeout_s": times.idle.as_secs(),
            "timeout_s": times.lifetime.as_secs(),
        })
    }
}

pub async fn reap(server: Arc<Server>) {
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    loop {
        interval.tick().await;
        if server.stopping.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        if server.transactions.lock().open.is_empty() {
            continue;
        }
        if server
            .job(|s| {
                s.transactions.expire(Instant::now());
                Ok(())
            })
            .await
            .is_err()
        {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::answer;
    use crate::cli;
    use crate::engine::{self, Query};

    fn server() -> (tempfile::TempDir, Server) {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("db");
        let config = cli::parse(vec![file.display().to_string()])
            .unwrap()
            .unwrap();
        let token = dir.path().join("token");
        let read = dir.path().join("read");
        std::fs::write(&token, "one").unwrap();
        std::fs::write(&read, "two").unwrap();
        let tokens = auth::Tokens::load(Some(&token), Some(&read)).unwrap().0;
        let db = humemdb::Database::open_with(
            &file,
            engine::options(config.durability, Arc::new(AtomicBool::new(false))),
        )
        .unwrap();
        db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY)", &[])
            .unwrap();
        (dir, Server::new(db, tokens, &config))
    }

    fn begin_read(server: &Server) -> String {
        server
            .transactions
            .begin_read(server, Access::Read)
            .unwrap()
            .0
    }

    fn begin_write(server: &Server) -> String {
        let turn = server.line.clone().try_acquire_owned().unwrap();
        server
            .transactions
            .begin_write(
                server,
                Access::Write,
                turn,
                Instant::now() + Duration::from_secs(1),
            )
            .unwrap()
            .0
    }

    fn sql(server: &Server, owner: Access, id: &str, text: &str) -> Result<Json, Failure> {
        let query = Query::Sql(text.into(), vec![]);
        server
            .transactions
            .run(owner, id, server.limits, |tx, _, cancel, _| {
                engine::run_owned(tx, &query, cancel.clone())
                    .map(|rows| answer(&rows))
                    .map_err(|e| server.failure(&e))
            })
    }

    fn code(out: Result<impl std::fmt::Debug, Failure>) -> &'static str {
        out.unwrap_err().code
    }

    fn count(server: &Server) -> i64 {
        let rows = server.db.read("SELECT count(*) FROM t", &[]).unwrap();
        answer(&rows)["rows"][0][0].as_i64().unwrap()
    }

    const ENDLESS: &str = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000000000) SELECT sum(i) FROM n";

    #[test]
    fn concurrent_commands_are_rejected_and_activity_cannot_extend_the_lifetime() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let id = begin_read(&server);
        let entry = transactions.find(Access::Read, &id).unwrap();
        let mut active = transactions.take(&entry, &id).unwrap();
        assert_eq!(code(sql(&server, Access::Read, &id, "SELECT 1")), "busy");
        assert_eq!(
            code(transactions.end(&server, Access::Read, &id, false)),
            "busy"
        );
        assert_eq!(
            code(transactions.end(&server, Access::Write, &id, false)),
            "not_found"
        );
        let deadline = active.deadline;
        // A recent command would normally extend the idle deadline.
        active.idle_until = deadline + READ_IDLE;
        drop(active);
        transactions.expire(deadline);
        assert_eq!(
            code(transactions.end(&server, Access::Read, &id, false)),
            "not_found"
        );
        assert_eq!(
            transactions.take(&entry, &id).err().unwrap().code,
            "not_found"
        );
        drop(entry);
        assert_eq!(transactions.readers.available_permits(), MAX_READS);
    }

    #[test]
    fn rollback_revokes_an_active_read_and_returns_its_reader() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let id = begin_read(&server);
        let entry = transactions.find(Access::Read, &id).unwrap();
        let active = transactions.take(&entry, &id).unwrap();
        assert_eq!(
            code(transactions.end(&server, Access::Write, &id, true)),
            "not_found"
        );
        let query = Query::Sql(ENDLESS.into(), vec![]);
        let tx = active.tx.as_ref().unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(100));
                transactions.end(&server, Access::Read, &id, true).unwrap();
            });
            let error = engine::run_owned(tx, &query, entry.cancel.clone()).unwrap_err();
            assert_eq!(error.code(), "interrupted");
        });
        assert_eq!(
            code(transactions.end(&server, Access::Read, &id, true)),
            "not_found"
        );
        // nothing more starts, however short it is
        let short = Query::Sql("SELECT 1".into(), vec![]);
        let error = engine::run_owned(tx, &short, entry.cancel.clone()).unwrap_err();
        assert_eq!(error.code(), "rolled_back");
        drop(active);
        drop(entry);
        assert_eq!(transactions.readers.available_permits(), MAX_READS);
        // A later call on the same thread must not inherit the cancellation.
        assert!(server.db.read("SELECT 1", &[]).is_ok());
    }

    #[test]
    fn a_deadline_during_a_command_preserves_the_timeout_error() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        for (id, owner, after) in [
            (begin_read(&server), Access::Read, "not_found"),
            (begin_write(&server), Access::Write, "rolled_back"),
        ] {
            let entry = transactions.find(owner, &id).unwrap();
            transactions.take(&entry, &id).unwrap().deadline =
                Instant::now() + Duration::from_millis(50);
            assert_eq!(code(sql(&server, owner, &id, ENDLESS)), "timeout");
            assert_eq!(code(sql(&server, owner, &id, "SELECT 1")), after);
        }
        assert_eq!(server.line.available_permits(), 1);
    }

    #[test]
    fn an_expired_read_answers_a_rollback_the_same_before_and_after_the_reaper() {
        let (_dir, server) = server();
        let id = begin_read(&server);
        let entry = server.transactions.find(Access::Read, &id).unwrap();
        server.transactions.take(&entry, &id).unwrap().idle_until = Instant::now();
        for _ in 0..2 {
            let out = server.transactions.end(&server, Access::Read, &id, true);
            assert_eq!(code(out), "not_found");
        }
    }

    #[test]
    fn an_ended_write_answers_from_memory_and_only_its_owner() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let end = |owner, id: &str, rollback| transactions.end(&server, owner, id, rollback);

        let kept = begin_write(&server);
        sql(&server, Access::Write, &kept, "INSERT INTO t VALUES (1)").unwrap();
        assert_eq!(server.line.available_permits(), 0);
        assert_eq!(code(end(Access::Read, &kept, false)), "not_found");
        end(Access::Write, &kept, false).unwrap();
        assert_eq!(server.line.available_permits(), 1);
        end(Access::Write, &kept, false).unwrap();
        assert_eq!(code(end(Access::Write, &kept, true)), "misuse");
        assert_eq!(code(end(Access::Read, &kept, false)), "not_found");
        assert_eq!(
            code(sql(&server, Access::Write, &kept, "SELECT 1")),
            "misuse"
        );

        let undone = begin_write(&server);
        sql(&server, Access::Write, &undone, "INSERT INTO t VALUES (2)").unwrap();
        end(Access::Write, &undone, true).unwrap();
        end(Access::Write, &undone, true).unwrap();
        assert_eq!(code(end(Access::Write, &undone, false)), "rolled_back");
        assert_eq!(code(end(Access::Read, &undone, false)), "not_found");

        assert_eq!(code(end(Access::Write, "unknown", false)), "not_found");
        assert_eq!(count(&server), 1);

        // only so many, and only so long
        for _ in 0..REMEMBERED {
            let id = begin_write(&server);
            end(Access::Write, &id, true).unwrap();
        }
        assert_eq!(code(end(Access::Write, &kept, false)), "not_found");
        assert_eq!(transactions.lock().ended.len(), REMEMBERED);
    }

    #[test]
    fn a_statement_error_leaves_a_write_open_as_on_a_file() {
        let (_dir, server) = server();
        let id = begin_write(&server);
        let run = |text| sql(&server, Access::Write, &id, text);
        run("INSERT INTO t VALUES (1)").unwrap();
        assert_eq!(code(run("INSERT INTO t VALUES (1)")), "constraint");
        run("INSERT INTO t VALUES (2)").unwrap();
        // SQLite rolls the whole transaction back by itself
        assert!(run("INSERT OR ROLLBACK INTO t VALUES (1)").is_err());
        assert_eq!(code(run("INSERT INTO t VALUES (3)")), "rolled_back");
        assert_eq!(
            code(server.transactions.end(&server, Access::Write, &id, false)),
            "rolled_back"
        );
        assert_eq!(
            code(server.transactions.end(&server, Access::Write, &id, false)),
            "rolled_back"
        );
        assert_eq!(count(&server), 0);
        assert_eq!(server.line.available_permits(), 1);
    }

    /// The reaper and a commit at the same moment: one of the two wins, and the answer tells the
    /// truth about the file.
    #[test]
    fn a_commit_that_races_expiry_is_saved_or_said_rolled_back() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let mut saved = 0;
        for i in 0..400 {
            let id = begin_write(&server);
            sql(&server, Access::Write, &id, "INSERT INTO t DEFAULT VALUES").unwrap();
            let entry = transactions.find(Access::Write, &id).unwrap();
            let soon = Instant::now() + Duration::from_micros(i % 20 * 10);
            transactions.take(&entry, &id).unwrap().deadline = soon;
            drop(entry);
            let done = std::sync::atomic::AtomicBool::new(false);
            let out = std::thread::scope(|scope| {
                scope.spawn(|| {
                    while !done.load(Ordering::Relaxed) {
                        transactions.expire(Instant::now());
                        std::thread::yield_now();
                    }
                });
                std::thread::sleep(Duration::from_micros(i % 7 * 20));
                let out = transactions.end(&server, Access::Write, &id, false);
                done.store(true, Ordering::Relaxed);
                out
            });
            match &out {
                Ok(()) => saved += 1,
                Err(e) => assert_eq!(e.code, "rolled_back"),
            }
            // asked again, the same answer
            let again = transactions.end(&server, Access::Write, &id, false);
            assert_eq!(again.map_err(|e| e.code), out.map_err(|e| e.code));
            assert_eq!(count(&server), saved);
        }
        assert_eq!(server.line.available_permits(), 1);
    }

    #[test]
    fn begin_waits_no_longer_than_asked_for_another_process() {
        let (dir, server) = server();
        let other = humemdb::Database::open(dir.path().join("db")).unwrap();
        let held = other.begin().unwrap();
        let turn = server.line.clone().try_acquire_owned().unwrap();
        let until = Instant::now() + Duration::from_millis(100);
        let began = Instant::now();
        let out = server
            .transactions
            .begin_write(&server, Access::Write, turn, until);
        assert_eq!(out.err().unwrap().code, "busy");
        assert!(began.elapsed() < humemdb::BUSY_TIMEOUT);
        assert_eq!(server.line.available_permits(), 1);
        held.rollback().unwrap();
        begin_write(&server);
    }
}
