//! Arrow into the database: `Connection.import_arrow` takes any object with
//! `__arrow_c_stream__` (a pyarrow table or reader, a Polars or pandas frame, a DuckDB result)
//! and gives its rows to the engine's import as a [`RowSource`], one batch of the stream at a
//! time, with no Python object per value and no pyarrow dependency here (#943).

use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use humemdb_server::ArrowRows;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

use crate::ProgrammingError;
use crate::arrow::STREAM;

/// The stream of `data`, its columns checked before any row is read.
pub(crate) fn rows(data: &Bound<'_, PyAny>) -> PyResult<ArrowRows<RecordBatchStreamReader>> {
    if !data.hasattr("__arrow_c_stream__")? {
        return Err(ProgrammingError::new_err(format!(
            "import_arrow takes an object with __arrow_c_stream__, such as a pyarrow table or \
             RecordBatchReader, a Polars or pandas DataFrame, or a DuckDB result, not {}: for a \
             file use import_file, for Python rows executemany",
            data.get_type().name()?
        )));
    }
    let capsule = data.call_method0("__arrow_c_stream__")?;
    let pointer = capsule
        .cast::<PyCapsule>()?
        .pointer_checked(Some(STREAM))?
        .as_ptr()
        .cast::<FFI_ArrowArrayStream>();
    // SAFETY: a capsule of this name holds an ArrowArrayStream (the Arrow PyCapsule interface).
    // It is moved out, which leaves the capsule's released, so that it is released once.
    let reader = unsafe { RecordBatchStreamReader::from_raw(pointer) }
        .map_err(|e| ProgrammingError::new_err(format!("cannot read the Arrow stream: {e}")))?;
    ArrowRows::new(reader).map_err(ProgrammingError::new_err)
}
