//! The walk at its limit on a 2 MiB stack. Run it in a debug build (`cargo test`), where frames are
//! largest.
use rusqlite::Connection;
use typed_routing::{Catalog, MAX_DEPTH, typed};

type Shape = (&'static str, fn(usize) -> String);

fn nest(n: usize, open: &str, core: &str, close: &str) -> String {
    format!("{}{core}{}", open.repeat(n), close.repeat(n))
}

const SHAPES: &[Shape] = &[
    ("brackets", |n| {
        format!("SELECT {}", nest(n, "(", "i", ")")) + " FROM t"
    }),
    ("not", |n| format!("SELECT {}i FROM t", "NOT ".repeat(n))),
    ("concat chain", |n| {
        format!("SELECT i{} FROM t", " || i".repeat(n))
    }),
    ("or chain", |n| {
        format!("SELECT i FROM t WHERE i = 0{}", " OR i = 1".repeat(n))
    }),
    ("function calls", |n| {
        format!("SELECT {} FROM t", nest(n, "abs(", "i", ")"))
    }),
    ("case", |n| {
        format!(
            "SELECT {} FROM t",
            nest(n, "CASE WHEN i THEN ", "i", " END")
        )
    }),
    ("scalar subquery", |n| {
        format!("SELECT {} FROM t", nest(n, "(SELECT ", "i", ")"))
    }),
    ("from subquery", |n| {
        format!("SELECT i FROM {}", nest(n, "(SELECT i FROM ", "t", ")"))
    }),
    ("in subquery", |n| {
        format!(
            "SELECT i FROM t WHERE {}",
            nest(n, "i IN (SELECT i FROM t WHERE ", "i", ")")
        )
    }),
    ("exists", |n| {
        format!(
            "SELECT i FROM t WHERE {}",
            nest(n, "EXISTS (SELECT 1 FROM t WHERE ", "i", ")")
        )
    }),
    ("joins in brackets", |n| {
        format!("SELECT 1 FROM {}", nest(n, "(t JOIN ", "t", ")"))
    }),
    ("cte", |n| {
        format!(
            "{}SELECT i FROM t{}",
            "WITH c AS (".repeat(n),
            ") SELECT i FROM c".repeat(n)
        )
    }),
];

fn on_small_stack<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn_scoped(s, f)
            .unwrap()
            .join()
            .unwrap()
    })
}

#[test]
fn the_walk_stops_at_its_limit() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE t(i INTEGER)").unwrap();
    let catalog = Catalog::read(&c).unwrap();
    for (name, shape) in SHAPES {
        // the largest nesting that the walk takes
        let (mut reached, mut stopped) = (0, false);
        for n in 1..=MAX_DEPTH + 1 {
            match on_small_stack(|| typed(&shape(n), &[], &catalog).map(|t| t.deepest)) {
                Ok(deepest) => reached = deepest,
                Err(e) => {
                    assert!(
                        e.contains("nested too deeply") || e.starts_with("parse"),
                        "{name} at {n}: {e}"
                    );
                    stopped = e.contains("nested too deeply");
                    break;
                }
            }
        }
        eprintln!("{name}: typed to depth {reached}, stopped by the limit: {stopped}");
        assert!(stopped, "{name} never reached the limit");
        assert!(reached + 3 >= MAX_DEPTH, "{name}: only {reached}");
        // far past the limit: the parser is iterative, and the walk returns
        let deep = shape(100_000);
        let out = on_small_stack(|| typed(&deep, &[], &catalog).map(|_| ()));
        assert!(out.is_err(), "{name}");
    }
}
