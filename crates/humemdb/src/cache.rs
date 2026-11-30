//! The cache of compiled programs (#131): compiling a short Cypher read takes up to about
//! 0.6 ms, where the SQL it runs may take under 0.01 ms, and agents repeat the same
//! parameterized statements.

use std::collections::HashMap;
use std::sync::Arc;

use humemdb_cypher::Program;

/// What the mapping of a compiled program depends on: SQLite's schema version (a table, an
/// index, or the record of #112 changed), and whether foreign keys are enforced, which lets
/// the compiler skip a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct MappingVersion {
    pub schema: i64,
    pub foreign_keys: bool,
}

/// The counts of the program cache, since the database was opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct CacheStats {
    /// A statement found compiled for the current mapping version.
    pub hits: u64,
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

pub(crate) struct Cache {
    entries: HashMap<(String, MappingVersion), (Arc<Program>, u64)>,
    tick: u64,
    stats: CacheStats,
}

impl Cache {
    pub fn new(capacity: usize) -> Cache {
        Cache {
            entries: HashMap::new(),
            tick: 0,
            stats: CacheStats {
                capacity,
                ..CacheStats::default()
            },
        }
    }

    pub fn get(&mut self, text: &str, version: MappingVersion) -> Option<Arc<Program>> {
        self.tick += 1;
        let tick = self.tick;
        // the key owns its text; a lookup by a borrowed pair needs no allocation only with a
        // custom key type, which a cache of at most a few hundred entries does not need
        match self.entries.get_mut(&(text.to_owned(), version)) {
            Some((program, used)) => {
                *used = tick;
                self.stats.hits += 1;
                Some(program.clone())
            }
            None => None,
        }
    }

    pub fn insert(&mut self, text: &str, version: MappingVersion, program: Arc<Program>) {
        self.stats.misses += 1;
        if self.stats.capacity == 0 {
            return;
        }
        if self.entries.len() >= self.stats.capacity {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                self.entries.remove(&k);
                self.stats.evictions += 1;
            }
        }
        self.tick += 1;
        self.entries
            .insert((text.to_owned(), version), (program, self.tick));
    }

    pub fn bypass(&mut self) {
        self.stats.bypasses += 1;
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            entries: self.entries.len(),
            ..self.stats
        }
    }
}
