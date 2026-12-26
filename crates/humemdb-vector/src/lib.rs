//! The vector index of HumemDB: a DiskANN graph in ordinary tables of the SQLite file, one copy of it in memory per process, and a
//! read-only search function.
//!
//! - [`register`] adds what a connection needs: the function that the triggers call, and the search function.
//! - [`create_index`] indexes a column of `f32` little-endian blobs in a table with an `INTEGER PRIMARY KEY`. Triggers put each new,
//!   changed, or deleted row into the graph inside the writer's own transaction, so commit, rollback, savepoints, and a kill are
//!   SQLite's. A connection that has not called [`register`] cannot write to such a table. A database in memory gets no graph.
//! - `SELECT rowid, distance FROM humemdb_vector_search(name, query, k)` searches, with a fourth argument, a JSON array of row ids,
//!   to search only those. The distances come from the vectors in the table, so a row that is gone is never returned.
//!
//! The graph starts at 256 vectors that are clearly apart from each other. Below that, and for as many rows as [`compares_all`] says,
//! every search compares all rows and is exact.

// the graph and the memory copy: nothing of SQLite in them
pub mod distance;
mod graph;
mod store;

mod sqlite;

pub use sqlite::{
    COMPARE_UP_TO, ForkLock, Keys, Metric, column_renamed, compared_bytes, compares_all,
    create_index, create_index_over_keys, drop_index, drop_remains, floats, has_index,
    lock_for_fork, register, table_renamed,
};
#[doc(hidden)]
pub use sqlite::{Tuning, compared_all, register_tuned};
