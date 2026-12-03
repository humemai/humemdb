//! The heap allocations of one Cypher key lookup that finds its program in the cache (#347):
//! the cost of a cached call is the work it does, and an allocation that a call repeats (a key, a
//! copy of each parameter, a vector of binds) is a fixed cost on every statement of an agent. The
//! count is of this thread's allocations only, so other tests in the process do not add to it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use humemdb::{CellRef, Database, Value};

thread_local! {
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

struct Counting;

// SAFETY: every call is passed on to `System`; the counter is a thread-local `Cell` with no
// destructor, which an allocator may touch.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// The allocations of the last of `calls` runs of `f`, after the same call has run once (which
/// fills the caches).
fn allocations(calls: u64, mut f: impl FnMut(u64)) -> u64 {
    f(0);
    let mut last = 0;
    for i in 1..=calls {
        let before = ALLOCATIONS.with(Cell::get);
        f(i);
        last = ALLOCATIONS.with(Cell::get) - before;
    }
    last
}

#[test]
fn a_cached_cypher_key_lookup_allocates_only_what_its_result_needs() {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "create table m(id integer primary key, a integer, b real, s text)",
        &[],
    )
    .unwrap();
    for i in 0..50 {
        db.execute(
            "insert into m values (?1, ?2, ?3, ?4)",
            &[
                Value::Integer(i),
                Value::Integer(i % 7),
                Value::Real(i as f64 * 0.5),
                Value::Text(format!("t{i}")),
            ],
        )
        .unwrap();
    }
    let lookup = |i: u64| {
        let rows = db
            .cypher(
                "MATCH (n:m) WHERE n.id = $id RETURN n.a, n.b, n.s",
                &[("id", Value::Integer(i as i64 % 50))],
            )
            .unwrap();
        // checked without an allocation, since the count includes it
        assert!(rows.len() == 1 && matches!(rows.row(0).get(2), CellRef::Text(_)));
    };
    let found = allocations(20, lookup);
    // what is left is the result (its cells and the string for the text; the names and types of the
    // columns are shared with the program, not copied) and the parameter list that the call is given;
    // before #347 the call also made
    // a key, a copy of the parameter, a vector of binds, and a vector of names
    assert!(
        found <= 3,
        "a cached Cypher key lookup made {found} allocations"
    );
}

#[test]
fn a_sql_key_lookup_allocates_only_what_its_result_needs() {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "create table m(id integer primary key, a integer, b real, s text)",
        &[],
    )
    .unwrap();
    for i in 0..50 {
        db.execute(
            "insert into m values (?1, ?2, ?3, ?4)",
            &[
                Value::Integer(i),
                Value::Integer(i % 7),
                Value::Real(i as f64 * 0.5),
                Value::Text(format!("t{i}")),
            ],
        )
        .unwrap();
    }
    let lookup = |i: u64| {
        let rows = db
            .query(
                "select a, b, s from m where id = ?1",
                &[Value::Integer(i as i64 % 50)],
            )
            .unwrap();
        assert!(rows.len() == 1 && matches!(rows.row(0).get(2), CellRef::Text(_)));
    };
    let found = allocations(20, lookup);
    // the result's cells and its string, and the rows it holds: the names of the columns are one
    // `Arc` kept with the statement, and a SQL result holds no types, where an empty `Arc` of
    // each was an allocation and a free for every call (#347)
    assert!(found <= 3, "a SQL key lookup made {found} allocations");
}
