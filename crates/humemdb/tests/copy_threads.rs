#![cfg(feature = "analytics")]
//! How many threads the DuckDB copy adds to the program while it is built, read, and caught up (#839). One test
//! in a file of its own, so that no other test starts threads in this process meanwhile.

#[cfg(target_os = "linux")]
#[test]
fn the_copy_adds_no_more_threads_than_it_asks_for() {
    use humemdb::{Database, Value};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    fn threads() -> usize {
        std::fs::read_dir("/proc/self/task").unwrap().count()
    }

    let dir = std::env::temp_dir().join(format!("humemdb-copy-threads-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("t.db")).unwrap();
    let insert = |from: i64, rows: i64| {
        db.execute(
            "WITH RECURSIVE c(i) AS (SELECT ?1 UNION ALL SELECT i + 1 FROM c WHERE i < ?1 + ?2 - 1) \
             INSERT INTO t SELECT i, i % 100, 'text ' || i FROM c",
            &[Value::Integer(from), Value::Integer(rows)],
        )
        .unwrap();
    };
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, body TEXT)")
        .unwrap();
    insert(1, 200_000);

    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(AtomicUsize::new(0));
    let sampler = {
        let (stop, peak) = (stop.clone(), peak.clone());
        std::thread::spawn(move || {
            while !stop.load(SeqCst) {
                peak.fetch_max(threads(), SeqCst);
                std::thread::yield_now();
            }
        })
    };
    let before = threads();
    let read = || {
        db.analytical_internal("SELECT g, count(*), max(body) FROM t GROUP BY g", &[])
            .expect("the copy answers");
        peak.fetch_max(threads(), SeqCst);
    };
    read(); // builds the copy
    insert(200_001, 1_000); // few enough that a catch-up costs less than a rebuild
    read(); // catches it up
    stop.store(true, SeqCst);
    sampler.join().unwrap();

    // `threads` counts the caller's own thread; `async_threads` are all DuckDB's
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let asked = cores.min(4) - 1 + 4;
    let added = peak.load(SeqCst) - before;
    println!("threads added by the copy: {added}, asked for: {asked}");
    assert!(
        added <= asked,
        "{added} threads for the copy, {asked} asked for"
    );
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
