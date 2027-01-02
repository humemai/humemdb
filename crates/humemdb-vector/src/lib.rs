//! The vector index of HumemDB: a DiskANN graph in ordinary tables of the SQLite file, one copy of it in memory per process, and a
//! read-only search function.
//!
//! - [`register`] adds what a connection needs: the function that the triggers call, and the search function.
//! - [`create_index`] indexes a column of vectors, blobs of float32 or float16 numbers, in a table with an `INTEGER PRIMARY KEY`. Triggers put each new,
//!   changed, or deleted row into the graph inside the writer's own transaction, so commit, rollback, savepoints, and a kill are
//!   SQLite's. A connection that has not called [`register`] cannot write to such a table. A database in memory gets no graph.
//! - `SELECT rowid, distance FROM humemdb_vector_search(name, query, k)` searches, with a fourth argument that the aggregate
//!   `humemdb_vector_ids(id)` makes, to search only those rows. The distances come from the vectors in the table, so a row that is gone is never returned.
//!
//! The graph starts at 256 vectors that are clearly apart from each other. Below that every search compares all rows and is
//! exact, and so is one among few allowed rows. Among up to [`COMPARE_UP_TO`] of them, the codes in memory are compared.

// the graph and the memory copy: nothing of SQLite in them
pub mod distance;
mod graph;
mod ids;
mod spherical;
mod store;

mod sqlite;

pub use humemdb_vector_form::{GraphSettings, VectorType};

pub use sqlite::{
    COMPARE_UP_TO, ForkLock, Keys, Metric, Vectors, column_renamed, create_index,
    create_index_over_keys, create_index_over_keys_with, create_index_with, drop_index,
    drop_remains, floats, graph_settings, has_index, lock_for_fork, register, table_renamed,
    vector_type,
};
#[doc(hidden)]
pub use sqlite::{Tuning, compared_all, register_tuned};
