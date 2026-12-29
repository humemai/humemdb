//! The cache of compiled programs (#131): compiling a short Cypher read takes up to about
//! 0.6 ms, where the SQL it runs may take under 0.01 ms, and agents repeat the same
//! parameterized statements.

use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::sync::Arc;

use humemdb_cypher::Program;

use crate::statements::Fx;

/// What the mapping of a compiled program depends on: SQLite's schema version (a table, an
/// index, or the record of #112 changed), and whether foreign keys are enforced, which lets
/// the compiler skip a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct MappingVersion {
    pub schema: i64,
    /// ANALYZE can change lookup estimates without changing the schema cookie.
    pub statistics: u64,
    pub foreign_keys: bool,
    /// A hash of the labels and types that a declared table and the open graph both hold rows of
    /// ([`Connection::held_hash`]); 0 when there are none, and for a file with no open graph.
    pub held: u64,
}

impl MappingVersion {
    /// A concurrent ANALYZE can change the next plan, never the rows
    /// already read. All other parts of the mapping must still match.
    pub fn accepts_rows_from(self, planned: Self) -> bool {
        self == Self {
            statistics: self.statistics,
            ..planned
        }
    }
}

/// The counts of the program cache, since the database was opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct CacheStats {
    /// A statement found compiled for the current mapping version.
    pub hits: u64,
    /// Of the hits, the reads that ran as one statement with no savepoint around it, and were
    /// found afterwards to have run under the mapping version they were compiled for (#347).
    pub fast_hits: u64,
    /// A statement compiled, then kept.
    pub misses: u64,
    /// Entries dropped to make room, oldest use first.
    pub evictions: u64,
    /// A statement compiled and not kept, because the transaction it ran in had changed the
    /// schema, which a rollback can take back.
    pub bypasses: u64,
    /// Entries held now.
    pub entries: usize,
    /// The most entries held.
    pub capacity: usize,
}

/// A program compiled for one mapping version, and when it was last used.
struct Entry {
    version: MappingVersion,
    program: Arc<Program>,
    used: u64,
}

pub(crate) struct Cache {
    /// By statement text, then one entry per mapping version (usually one): a lookup borrows
    /// the text, where a key of the pair would copy it on every call (#161).
    /// Hashed as the statement cache hashes (`Fx`): the text is the caller's own, and the SipHash
    /// that `HashMap` uses by default was 1.5 percent of the cycles of a cached lookup (#347).
    entries: HashMap<String, Vec<Entry>, BuildHasherDefault<Fx>>,
    count: usize,
    tick: u64,
    stats: CacheStats,
}

impl Cache {
    pub fn new(capacity: usize) -> Cache {
        Cache {
            entries: HashMap::default(),
            count: 0,
            tick: 0,
            stats: CacheStats {
                capacity,
                ..CacheStats::default()
            },
        }
    }

    /// `counted` is false when the call has counted its hit already: the router handed the read
    /// back to SQLite, and the program is looked up a second time for the same call (#724).
    pub fn get(
        &mut self,
        text: &str,
        version: MappingVersion,
        counted: bool,
    ) -> Option<Arc<Program>> {
        self.tick += 1;
        let tick = self.tick;
        let entry = self
            .entries
            .get_mut(text)?
            .iter_mut()
            .find(|e| e.version == version)?;
        entry.used = tick;
        self.stats.hits += u64::from(counted);
        Some(entry.program.clone())
    }

    /// The program of `text` that was used last, whatever its mapping version, counted as a
    /// fast hit: the caller runs it and checks the version afterwards, and gives the hit back
    /// with [`Cache::retract_fast_hit`] when the check fails (#347). `counted` as in
    /// [`Cache::get`]: a hit that was not counted is not given back.
    pub fn latest(
        &mut self,
        text: &str,
        counted: bool,
        statistics: u64,
    ) -> Option<(MappingVersion, Arc<Program>)> {
        let entry = self
            .entries
            .get_mut(text)?
            .iter_mut()
            .filter(|e| e.version.statistics == statistics)
            .max_by_key(|e| e.used)?;
        self.tick += 1;
        entry.used = self.tick;
        self.stats.hits += u64::from(counted);
        self.stats.fast_hits += u64::from(counted);
        Some((entry.version, entry.program.clone()))
    }

    /// Take back the hit that [`Cache::latest`] counted.
    pub fn retract_fast_hit(&mut self) {
        self.stats.hits -= 1;
        self.stats.fast_hits -= 1;
    }

    pub fn insert(&mut self, text: &str, version: MappingVersion, program: Arc<Program>) {
        self.stats.misses += 1;
        if self.stats.capacity == 0 {
            return;
        }
        // a text compiled again for the same version replaces its entry
        if let Some(list) = self.entries.get_mut(text) {
            let before = list.len();
            list.retain(|e| e.version != version);
            self.count -= before - list.len();
        }
        if self.count >= self.stats.capacity {
            let oldest = self
                .entries
                .iter()
                .flat_map(|(k, list)| list.iter().map(move |e| (k, e.version, e.used)))
                .min_by_key(|(_, _, used)| *used)
                .map(|(k, v, _)| (k.clone(), v));
            if let Some((k, v)) = oldest {
                if let Some(list) = self.entries.get_mut(&k) {
                    list.retain(|e| e.version != v);
                    if list.is_empty() {
                        self.entries.remove(&k);
                    }
                }
                self.count -= 1;
                self.stats.evictions += 1;
            }
        }
        self.tick += 1;
        self.count += 1;
        self.entries
            .entry(text.to_owned())
            .or_default()
            .push(Entry {
                version,
                program,
                used: self.tick,
            });
    }

    /// The schema version is about to move from `from` to `to` by DDL that no program depends on
    /// (the copy's log and triggers, [`crate::analytics`]): every program compiled for `from` is
    /// also kept for `to`, so that no call finds the new version without them. Call it before
    /// the commit that moves the version, then [`Cache::moved`] after it, or [`Cache::forget`] when
    /// the commit failed.
    #[cfg(feature = "analytics")]
    pub fn alias(&mut self, from: i64, to: i64) {
        let mut added = Vec::new();
        for (text, list) in &self.entries {
            for e in list.iter().filter(|e| e.version.schema == from) {
                let version = MappingVersion {
                    schema: to,
                    ..e.version
                };
                if !list.iter().any(|o| o.version == version) {
                    added.push((text.clone(), version, e.program.clone(), e.used));
                }
            }
        }
        for (text, version, program, used) in added {
            if self.count >= self.stats.capacity {
                break;
            }
            self.count += 1;
            self.entries.entry(text).or_default().push(Entry {
                version,
                program,
                used,
            });
        }
    }

    /// The version moved: the programs of the old one go (the ones of the new one stay).
    #[cfg(feature = "analytics")]
    pub fn moved(&mut self, from: i64) {
        self.forget(from);
    }

    /// Drop the entries of one schema version.
    #[cfg(feature = "analytics")]
    pub fn forget(&mut self, schema: i64) {
        for list in self.entries.values_mut() {
            let before = list.len();
            list.retain(|e| e.version.schema != schema);
            self.count -= before - list.len();
        }
        self.entries.retain(|_, list| !list.is_empty());
    }

    pub fn bypass(&mut self) {
        self.stats.bypasses += 1;
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            entries: self.count,
            ..self.stats
        }
    }
}
