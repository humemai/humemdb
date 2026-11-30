//! A measurement probe for `docs/research/python-binding.md`, not the HumemDB binding.
//!
//! A PyO3 extension over `rusqlite` that turns SQLite rows into Python values in the ways a
//! binding could: tuples built while the statement steps (as `sqlite3` does), tuples built after
//! the rows were collected with the interpreter lock released, dicts, node objects, and Arrow
//! through the PyCapsule stream interface. `bench.py` times each against `sqlite3` and the others.

use std::sync::{Arc, Mutex};

use arrow_array::builder::{Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyFloat, PyInt, PyList, PyNone, PyString, PyTuple};
use pyo3_arrow::PyTable;
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Connection, Statement, params_from_iter};

fn err(e: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

/// One SQLite value to one Python object, with no copy through text.
fn to_py<'py>(py: Python<'py>, v: ValueRef<'_>) -> PyResult<Bound<'py, PyAny>> {
    Ok(match v {
        ValueRef::Null => PyNone::get(py).to_owned().into_any(),
        ValueRef::Integer(i) => i.into_pyobject(py)?.into_any(),
        ValueRef::Real(f) => PyFloat::new(py, f).into_any(),
        ValueRef::Text(t) => PyString::new(py, std::str::from_utf8(t).map_err(err)?).into_any(),
        ValueRef::Blob(b) => PyBytes::new(py, b).into_any(),
    })
}

/// Python parameters to owned SQLite values, checked by type first (a failed extract is costly).
fn params(p: Option<&Bound<'_, PyTuple>>) -> PyResult<Vec<Value>> {
    let mut out = Vec::new();
    if let Some(t) = p {
        for item in t.iter() {
            out.push(if item.is_none() {
                Value::Null
            } else if item.is_instance_of::<PyInt>() {
                Value::Integer(item.extract::<i64>()?)
            } else if item.is_instance_of::<PyFloat>() {
                Value::Real(item.extract::<f64>()?)
            } else if item.is_instance_of::<PyString>() {
                Value::Text(item.extract::<String>()?)
            } else if item.is_instance_of::<PyBytes>() {
                Value::Blob(item.extract::<Vec<u8>>()?)
            } else {
                return Err(err("unsupported parameter type"));
            });
        }
    }
    Ok(out)
}

enum Col {
    I(Int64Builder),
    F(Float64Builder),
    S(StringBuilder),
}

#[pyclass(frozen)]
struct Db {
    conn: Mutex<Connection>,
}

impl Db {
    /// Step the statement and keep the values in Rust; called with the interpreter lock released.
    fn collect(
        &self,
        sql: &str,
        ps: &[Value],
        cache: bool,
    ) -> rusqlite::Result<(Vec<Value>, usize)> {
        let c = self.conn.lock().unwrap();
        let mut cached;
        let mut plain;
        let st: &mut Statement = if cache {
            cached = c.prepare_cached(sql)?;
            &mut cached
        } else {
            plain = c.prepare(sql)?;
            &mut plain
        };
        let ncol = st.column_count();
        let mut rows = st.query(params_from_iter(ps.iter()))?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            for i in 0..ncol {
                out.push(r.get::<_, Value>(i)?);
            }
        }
        Ok((out, ncol))
    }

    /// Build Python tuples while the statement steps, holding the interpreter lock (as `sqlite3`).
    fn tuples<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        ps: &[Value],
        cache: bool,
        max: usize,
    ) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        let c = self.conn.lock().unwrap();
        let mut cached;
        let mut plain;
        let st: &mut Statement = if cache {
            cached = c.prepare_cached(sql).map_err(err)?;
            &mut cached
        } else {
            plain = c.prepare(sql).map_err(err)?;
            &mut plain
        };
        let ncol = st.column_count();
        let mut rows = st.query(params_from_iter(ps.iter())).map_err(err)?;
        let mut out = Vec::new();
        while out.len() < max {
            let Some(r) = rows.next().map_err(err)? else {
                break;
            };
            let mut items = Vec::with_capacity(ncol);
            for i in 0..ncol {
                items.push(to_py(py, r.get_ref(i).map_err(err)?)?);
            }
            out.push(PyTuple::new(py, items)?);
        }
        Ok(out)
    }

    fn detached<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        ps: &[Value],
        cache: bool,
    ) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        let (vals, ncol) = py.detach(|| self.collect(sql, ps, cache)).map_err(err)?;
        let mut out = Vec::new();
        if ncol > 0 {
            for row in vals.chunks(ncol) {
                let items = row
                    .iter()
                    .map(|v| to_py(py, ValueRef::from(v)))
                    .collect::<PyResult<Vec<_>>>()?;
                out.push(PyTuple::new(py, items)?);
            }
        }
        Ok(out)
    }
}

#[pymethods]
impl Db {
    #[new]
    fn new(path: &str) -> PyResult<Self> {
        let conn = Connection::open(path).map_err(err)?;
        conn.set_prepared_statement_cache_capacity(128);
        Ok(Db {
            conn: Mutex::new(conn),
        })
    }

    fn executescript(&self, sql: &str) -> PyResult<()> {
        self.conn.lock().unwrap().execute_batch(sql).map_err(err)
    }

    /// Insert rows (i, i % 97, i * 0.5, 't' || i) for i below n into table m, in one transaction.
    fn load(&self, py: Python<'_>, n: i64) -> PyResult<()> {
        py.detach(|| -> rusqlite::Result<()> {
            let mut c = self.conn.lock().unwrap();
            let tx = c.transaction()?;
            {
                let mut st = tx.prepare("INSERT INTO m VALUES (?1, ?2, ?3, ?4)")?;
                for i in 0..n {
                    st.execute(rusqlite::params![
                        i,
                        i % 97,
                        i as f64 * 0.5,
                        format!("t{i}")
                    ])?;
                }
            }
            tx.commit()
        })
        .map_err(err)
    }

    /// All rows as a list of tuples. `detach` collects them first with the interpreter lock
    /// released; `cache` uses the prepared-statement cache.
    #[pyo3(signature = (sql, params=None, cache=true, detach=false))]
    fn query<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyTuple>>,
        cache: bool,
        detach: bool,
    ) -> PyResult<Bound<'py, PyList>> {
        let ps = self::params(params)?;
        let rows = if detach {
            self.detached(py, sql, &ps, cache)?
        } else {
            self.tuples(py, sql, &ps, cache, usize::MAX)?
        };
        PyList::new(py, rows)
    }

    /// The first row as a tuple, or None (what `execute(...).fetchone()` returns).
    #[pyo3(signature = (sql, params=None, cache=true, detach=false))]
    fn query_one<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyTuple>>,
        cache: bool,
        detach: bool,
    ) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let ps = self::params(params)?;
        let mut rows = if detach {
            self.detached(py, sql, &ps, cache)?
        } else {
            self.tuples(py, sql, &ps, cache, 1)?
        };
        Ok(if rows.is_empty() {
            None
        } else {
            Some(rows.swap_remove(0))
        })
    }

    /// All rows as dicts keyed by column name (interned once per query).
    fn query_dicts<'py>(&self, py: Python<'py>, sql: &str) -> PyResult<Bound<'py, PyList>> {
        let c = self.conn.lock().unwrap();
        let mut st = c.prepare_cached(sql).map_err(err)?;
        let names: Vec<Bound<'py, PyString>> =
            st.column_names().map(|n| PyString::intern(py, n)).collect();
        let out = PyList::empty(py);
        let mut rows = st.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let d = PyDict::new(py);
            for (i, name) in names.iter().enumerate() {
                d.set_item(name, to_py(py, r.get_ref(i).map_err(err)?)?)?;
            }
            out.append(d)?;
        }
        Ok(out)
    }

    /// All rows as Node objects: column 0 is the key, the other columns are properties.
    fn query_nodes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        label: &str,
    ) -> PyResult<Bound<'py, PyList>> {
        let c = self.conn.lock().unwrap();
        let mut st = c.prepare_cached(sql).map_err(err)?;
        let names: Vec<Bound<'py, PyString>> =
            st.column_names().map(|n| PyString::intern(py, n)).collect();
        let labels: Py<PyAny> = PyTuple::new(py, [label])?.into_any().unbind();
        let out = PyList::empty(py);
        let mut rows = st.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let key: i64 = r.get(0).map_err(err)?;
            let d = PyDict::new(py);
            for (i, name) in names.iter().enumerate().skip(1) {
                d.set_item(name, to_py(py, r.get_ref(i).map_err(err)?)?)?;
            }
            let node = Node {
                element_id: PyString::new(py, &format!("{label}:{key}"))
                    .into_any()
                    .unbind(),
                labels: labels.clone_ref(py),
                properties: d.unbind(),
            };
            out.append(Bound::new(py, node)?)?;
        }
        Ok(out)
    }

    /// All rows as an Arrow table, built with the interpreter lock released and handed over
    /// through `__arrow_c_stream__` (pyarrow, Polars, and DuckDB read it without a copy).
    fn query_arrow(&self, py: Python<'_>, sql: &str) -> PyResult<PyTable> {
        let built = py.detach(|| -> Result<(Vec<RecordBatch>, Arc<Schema>), String> {
            let c = self.conn.lock().unwrap();
            let mut st = c.prepare_cached(sql).map_err(|e| e.to_string())?;
            let names: Vec<String> = st.column_names().map(|n| n.to_string()).collect();
            let mut rows = st.query([]).map_err(|e| e.to_string())?;
            let mut cols: Vec<Col> = Vec::new();
            let mut fields: Vec<Field> = Vec::new();
            let mut batches = Vec::new();
            let mut schema: Option<Arc<Schema>> = None;
            let mut in_batch = 0usize;
            let flush =
                |cols: &mut Vec<Col>, schema: &Arc<Schema>| -> Result<RecordBatch, String> {
                    let arrays: Vec<ArrayRef> = cols
                        .iter_mut()
                        .map(|c| match c {
                            Col::I(b) => Arc::new(b.finish()) as ArrayRef,
                            Col::F(b) => Arc::new(b.finish()) as ArrayRef,
                            Col::S(b) => Arc::new(b.finish()) as ArrayRef,
                        })
                        .collect();
                    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| e.to_string())
                };
            while let Some(r) = rows.next().map_err(|e| e.to_string())? {
                if schema.is_none() {
                    for (i, name) in names.iter().enumerate() {
                        let (col, ty) = match r.get_ref(i).map_err(|e| e.to_string())? {
                            ValueRef::Integer(_) => (Col::I(Int64Builder::new()), DataType::Int64),
                            ValueRef::Real(_) => (Col::F(Float64Builder::new()), DataType::Float64),
                            _ => (Col::S(StringBuilder::new()), DataType::Utf8),
                        };
                        cols.push(col);
                        fields.push(Field::new(name, ty, true));
                    }
                    schema = Some(Arc::new(Schema::new(fields.clone())));
                }
                for (i, col) in cols.iter_mut().enumerate() {
                    let v = r.get_ref(i).map_err(|e| e.to_string())?;
                    match (col, v) {
                        (Col::I(b), ValueRef::Integer(x)) => b.append_value(x),
                        (Col::I(b), ValueRef::Null) => b.append_null(),
                        (Col::F(b), ValueRef::Real(x)) => b.append_value(x),
                        (Col::F(b), ValueRef::Null) => b.append_null(),
                        (Col::S(b), ValueRef::Text(t)) => {
                            b.append_value(std::str::from_utf8(t).map_err(|e| e.to_string())?)
                        }
                        (Col::S(b), ValueRef::Null) => b.append_null(),
                        _ => return Err("a column holds values of more than one type".to_string()),
                    }
                }
                in_batch += 1;
                if in_batch == 65_536 {
                    batches.push(flush(&mut cols, schema.as_ref().unwrap())?);
                    in_batch = 0;
                }
            }
            let schema = schema.unwrap_or_else(|| Arc::new(Schema::new(fields)));
            if in_batch > 0 {
                batches.push(flush(&mut cols, &schema)?);
            }
            Ok((batches, schema))
        });
        let (batches, schema) = built.map_err(err)?;
        PyTable::try_new(batches, schema).map_err(|e| PyRuntimeError::new_err(format!("{e:?}")))
    }
}

/// A graph node as a binding could return it: an opaque element id, labels, and properties.
#[pyclass(frozen)]
struct Node {
    #[pyo3(get)]
    element_id: Py<PyAny>,
    #[pyo3(get)]
    labels: Py<PyAny>,
    #[pyo3(get)]
    properties: Py<PyDict>,
}

#[pymethods]
impl Node {
    fn __getitem__<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.properties.bind(py).as_any().get_item(key)
    }
}

#[pymodule]
fn humemdb_probe(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Db>()?;
    m.add_class::<Node>()?;
    m.add("sqlite_version", rusqlite::version())?;
    Ok(())
}
