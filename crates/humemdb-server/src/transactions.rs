//! Interactive reads own a snapshot between HTTP requests. A read can hold back WAL checkpoints
//! even while it is idle, so bound both the number of readers and the time they can stay open.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::{Duration, Instant};

use humemdb::OwnedTransaction;
use serde_json::Value as Json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::api::{Failure, Server, answer};
use crate::auth::{self, Access};
use crate::engine::{self, Limits, Query};

const MAX_OPEN: usize = 8;
const IDLE: Duration = Duration::from_secs(10);
const LIFETIME: Duration = Duration::from_secs(30);

struct Snapshot {
    tx: OwnedTransaction,
    deadline: Instant,
    idle_until: Instant,
}

impl Snapshot {
    fn expired(&self, now: Instant) -> bool {
        now >= self.idle_until || now >= self.deadline
    }
}

struct Entry {
    owner: Access,
    cancel: Arc<AtomicBool>,
    read: Mutex<Snapshot>,
    _slot: OwnedSemaphorePermit,
}

pub struct Transactions {
    slots: Arc<Semaphore>,
    open: Mutex<HashMap<String, Arc<Entry>>>,
}

impl Default for Transactions {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(MAX_OPEN)),
            open: Mutex::default(),
        }
    }
}

fn missing() -> Failure {
    Failure::new(
        "not_found",
        "there is no open read transaction with this ID",
    )
}

impl Transactions {
    pub fn begin(&self, s: &Server, owner: Access) -> Result<String, Failure> {
        let id = auth::random()
            .map_err(|_| Failure::new("internal", "cannot create a transaction ID"))?;
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Failure::new("busy", "too many open read transactions"))?;
        let _limits = s.limits.enter();
        let tx = s.db.begin_read().map_err(|e| s.failure(&e))?;
        let now = Instant::now();
        let read = Mutex::new(Snapshot {
            tx,
            deadline: now + LIFETIME,
            idle_until: now + IDLE,
        });
        let mut open = self.open.lock().unwrap();
        if open.contains_key(&id) {
            return Err(Failure::new("internal", "cannot allocate a transaction ID"));
        }
        open.insert(
            id.clone(),
            Arc::new(Entry {
                owner,
                cancel: Arc::new(AtomicBool::new(false)),
                read,
                _slot: slot,
            }),
        );
        Ok(id)
    }

    pub fn query(
        &self,
        s: &Server,
        owner: Access,
        id: &str,
        query: Query,
        mut limits: Limits,
    ) -> Result<Json, Failure> {
        let entry = self.find(owner, id)?;
        let mut read = self.take(&entry, id)?;
        limits.time = limits
            .time
            .min(read.deadline.saturating_duration_since(Instant::now()));
        let _limits = limits.enter();
        let result = engine::run_owned(&read.tx, &query, entry.cancel.clone())
            .map(|rows| answer(&rows))
            .map_err(|e| s.failure(&e));
        let now = Instant::now();
        if now >= read.deadline || !read.tx.is_open() {
            self.open.lock().unwrap().remove(id);
        } else {
            read.idle_until = now + IDLE;
        }
        result
    }

    pub fn end(&self, owner: Access, id: &str, rollback: bool) -> Result<(), Failure> {
        let entry = self.find(owner, id)?;
        let _read = match self.take(&entry, id) {
            Err(e) if rollback && e.code == "busy" => {
                // A cancelled client may still have a request in flight. Invalidate the ID
                // immediately and stop its statement at the next engine progress check.
                let mut open = self.open.lock().unwrap();
                if !open
                    .get(id)
                    .is_some_and(|current| Arc::ptr_eq(current, &entry))
                {
                    return Err(missing());
                }
                entry.cancel.store(true, Ordering::Relaxed);
                open.remove(id);
                return Ok(());
            }
            other => other?,
        };
        // Both endings release a read by dropping it. The engine rolls back the snapshot
        // and returns the reader to its pool. There are no writes to save.
        self.open.lock().unwrap().remove(id);
        Ok(())
    }

    fn find(&self, owner: Access, id: &str) -> Result<Arc<Entry>, Failure> {
        self.open
            .lock()
            .unwrap()
            .get(id)
            .filter(|entry| entry.owner == owner)
            .cloned()
            .ok_or_else(missing)
    }

    fn take<'a>(
        &self,
        entry: &'a Arc<Entry>,
        id: &str,
    ) -> Result<std::sync::MutexGuard<'a, Snapshot>, Failure> {
        // The reaper holds the registry while inspecting deadlines. Only a command can
        // hold the entry lock while we own the registry.
        let mut open = self.open.lock().unwrap();
        if !open
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, entry))
        {
            return Err(missing());
        }
        let read = entry.read.try_lock().map_err(|_| {
            Failure::new("busy", "a command is already running on this transaction")
        })?;
        if read.expired(Instant::now()) {
            open.remove(id);
            return Err(missing());
        }
        Ok(read)
    }

    fn expire(&self, now: Instant) {
        let mut expired = Vec::new();
        self.open.lock().unwrap().retain(|_, entry| {
            let keep = match entry.read.try_lock() {
                Ok(read) => !read.expired(now),
                Err(TryLockError::WouldBlock) => true,
                Err(TryLockError::Poisoned(_)) => false,
            };
            if !keep {
                // Release the engine connection only after unlocking the registry.
                expired.push(entry.clone());
            }
            keep
        });
    }

    pub fn clear(&self) {
        self.open.lock().unwrap().clear();
    }
}

pub async fn reap(server: Arc<Server>) {
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    loop {
        interval.tick().await;
        if server.stopping.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        if server.transactions.open.lock().unwrap().is_empty() {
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
    use crate::{cli, engine};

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
        (dir, Server::new(db, tokens, &config))
    }

    #[test]
    fn concurrent_commands_are_rejected_and_activity_cannot_extend_the_lifetime() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let id = transactions.begin(&server, Access::Read).unwrap();
        let entry = transactions.find(Access::Read, &id).unwrap();
        let mut active = transactions.take(&entry, &id).unwrap();
        let query = Query::Sql("SELECT 1".into(), vec![]);
        assert_eq!(
            transactions
                .query(&server, Access::Read, &id, query, server.limits)
                .unwrap_err()
                .code,
            "busy"
        );
        assert_eq!(
            transactions.end(Access::Read, &id, false).unwrap_err().code,
            "busy"
        );
        assert_eq!(
            transactions
                .end(Access::Write, &id, false)
                .unwrap_err()
                .code,
            "not_found"
        );
        let deadline = active.deadline;
        // A recent command would normally extend the idle deadline.
        active.idle_until = deadline + IDLE;
        drop(active);
        transactions.expire(deadline);
        assert_eq!(
            transactions.end(Access::Read, &id, false).unwrap_err().code,
            "not_found"
        );
        assert_eq!(
            transactions.take(&entry, &id).err().unwrap().code,
            "not_found"
        );
        drop(entry);
        assert_eq!(transactions.slots.available_permits(), MAX_OPEN);
    }

    #[test]
    fn rollback_revokes_an_active_read_and_returns_its_reader() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let id = transactions.begin(&server, Access::Read).unwrap();
        let entry = transactions.find(Access::Read, &id).unwrap();
        let active = transactions.take(&entry, &id).unwrap();
        assert_eq!(
            transactions.end(Access::Write, &id, true).unwrap_err().code,
            "not_found"
        );
        transactions.end(Access::Read, &id, true).unwrap();
        assert_eq!(
            transactions.end(Access::Read, &id, true).unwrap_err().code,
            "not_found"
        );
        let query = Query::Sql("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000000) SELECT sum(i) FROM n".into(), vec![]);
        let error = engine::run_owned(&active.tx, &query, entry.cancel.clone()).unwrap_err();
        assert_eq!(error.code(), "interrupted");
        drop(active);
        drop(entry);
        assert_eq!(transactions.slots.available_permits(), MAX_OPEN);
        // A later call on the same thread must not inherit the cancellation.
        assert!(server.db.read("SELECT 1", &[]).is_ok());
    }

    #[test]
    fn a_deadline_during_a_command_preserves_the_timeout_error() {
        let (_dir, server) = server();
        let transactions = &server.transactions;
        let id = transactions.begin(&server, Access::Read).unwrap();
        let entry = transactions.find(Access::Read, &id).unwrap();
        transactions.take(&entry, &id).unwrap().deadline =
            Instant::now() + Duration::from_millis(50);
        let query = Query::Sql("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000000000) SELECT sum(i) FROM n".into(), vec![]);
        let error = transactions
            .query(&server, Access::Read, &id, query, server.limits)
            .unwrap_err();
        assert_eq!(error.code, "timeout");
        assert_eq!(
            transactions.end(Access::Read, &id, true).unwrap_err().code,
            "not_found"
        );
    }
}
