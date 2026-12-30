//! The Arrow PyCapsule interface to the same arrays used by the HTTP server.

use std::ffi::CStr;

use arrow_array::RecordBatchIterator;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use humemdb_server::arrow_out::Table;
pub(crate) use humemdb_server::arrow_out::{cypher, sql};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

/// The name the Arrow PyCapsule interface gives a stream's capsule.
pub(crate) const STREAM: &CStr = c"arrow_array_stream";

/// The table as the capsule of an Arrow C stream, which the consumer releases.
pub(crate) fn capsule(py: Python<'_>, t: Table) -> PyResult<Bound<'_, PyCapsule>> {
    let reader = RecordBatchIterator::new(t.batch.into_iter().map(Ok), t.schema);
    let stream = FFI_ArrowArrayStream::new(Box::new(reader));
    // a consumer moves the stream out and leaves it released; dropping the capsule releases a
    // stream nobody took
    PyCapsule::new_with_value(py, stream, STREAM)
}
