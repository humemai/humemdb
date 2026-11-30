//! What the bundled SQLite of rusqlite 0.43.0 gives. Prints the compile options and tries
//! one statement per feature. Run it twice: as is, and with LIBSQLITE3_FLAGS set (a build
//! environment variable that libsqlite3-sys reads) to see which flags change the answer.

use rusqlite::Connection;

fn main() {
    let db = Connection::open_in_memory().unwrap();
    println!("sqlite_version {}", rusqlite::version());
    println!("LIBSQLITE3_FLAGS at build time: {:?}", option_env!("LIBSQLITE3_FLAGS"));
    let mut stmt = db.prepare("PRAGMA compile_options").unwrap();
    let options: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    for o in &options {
        println!("compile_option {o}");
    }
    let probes = [
        ("fts5", "create virtual table t using fts5(a)"),
        ("fts5 trigram", "create virtual table t using fts5(a, tokenize='trigram')"),
        ("fts5 porter", "create virtual table t using fts5(a, tokenize='porter unicode61')"),
        ("fts5vocab", "create virtual table t using fts5(a); create virtual table v using fts5vocab(t, 'row')"),
        ("fts4", "create virtual table t using fts4(a)"),
        ("rtree", "create virtual table t using rtree(id, a, b)"),
        ("geopoly", "create virtual table t using geopoly(a)"),
        ("json_extract", "select json_extract('{\"a\":1}', '$.a')"),
        ("jsonb", "select jsonb('{\"a\":1}')"),
        ("-> and ->>", "select '{\"a\":1}' ->> '$.a'"),
        ("math function sin", "select sin(1.0)"),
        ("percentile", "select percentile(x, 50) from (select 1 x union select 3)"),
        ("median", "select median(x) from (select 1 x union select 3)"),
        ("generate_series", "select count(*) from generate_series(1, 3)"),
        ("timediff", "select timediff('2026-11-30 12:00:00', '2026-11-30 11:00:00')"),
        ("unixepoch subsec", "select unixepoch('2026-11-30 12:00:00.250', 'subsec')"),
        ("window function", "select sum(x) over (order by x) from (select 1 x union select 3)"),
        ("dbstat", "select count(*) from dbstat"),
        ("soundex", "select soundex('Robert')"),
        (
            "stat4",
            "create table x(a); create index xi on x(a); insert into x values (1),(2); analyze; select count(*) from sqlite_stat4",
        ),
    ];
    for (name, sql) in probes {
        let db = Connection::open_in_memory().unwrap();
        match db.execute_batch(sql) {
            Ok(()) => println!("probe {name}: ok"),
            Err(e) => println!("probe {name}: error: {e}"),
        }
    }
    for tokenizer in ["unicode61", "trigram"] {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "create virtual table t using fts5(a, tokenize='{tokenizer}'); \
             insert into t values ('我喜欢在北京工作'), ('서울에서 일하는 개발자'), ('data store')"
        ))
        .unwrap();
        for q in ["北京", "北京*", "서울", "서울*", "data"] {
            let n: i64 = db
                .query_row("select count(*) from t where t match ?1", [q], |r| r.get(0))
                .unwrap_or(-1);
            println!("fts5 {tokenizer} match {q}: {n} rows");
        }
    }
}
