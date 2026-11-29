//! Smallest program that embeds SQLite (and optionally DuckDB), for size and build time,
//! plus two checks on the real Rust stack: the two-copies lock hazard and the cost of feeding
//! DuckDB from the application's own SQLite connection.

use rusqlite::Connection;
use std::error::Error;

type R<T> = Result<T, Box<dyn Error>>;

fn main() -> R<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        #[cfg(feature = "duck")]
        Some("all") => duck::all(&args[2]),
        #[cfg(feature = "duck")]
        Some("child-attach") => duck::attach_read_detach(&args[2]),
        #[cfg(feature = "duck")]
        Some("child-write") => duck::child_write(&args[2]),
        _ => {
            let c = Connection::open_in_memory()?;
            let n: i64 = c.query_row("SELECT 40 + 2", [], |r| r.get(0))?;
            println!("sqlite {} says {n}", rusqlite::version());
            #[cfg(feature = "duck")]
            {
                let d = duckdb::Connection::open_in_memory()?;
                let v: String = d.query_row("SELECT version()", [], |r| r.get(0))?;
                println!("duckdb {v}");
            }
            Ok(())
        }
    }
}

#[cfg(feature = "duck")]
mod duck {
    use super::R;
    use rusqlite::Connection;
    use std::process::Command;
    use std::time::{Duration, Instant};

    fn clean(db: &str) {
        for s in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(format!("{db}{s}"));
        }
    }

    fn attach(d: &duckdb::Connection, db: &str) -> R<()> {
        d.execute_batch("INSTALL sqlite; LOAD sqlite;")?;
        d.execute_batch(&format!("ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)"))?;
        Ok(())
    }

    pub fn attach_read_detach(db: &str) -> R<()> {
        let d = duckdb::Connection::open_in_memory()?;
        attach(&d, db)?;
        let n: i64 = d.query_row("SELECT count(*) FROM s.t", [], |r| r.get(0))?;
        assert!(n >= 1);
        d.execute_batch("DETACH s")?;
        Ok(())
    }

    pub fn child_write(db: &str) -> R<()> {
        let c = Connection::open(db)?;
        c.busy_timeout(Duration::ZERO)?;
        match c
            .execute_batch("BEGIN IMMEDIATE; INSERT INTO t(who) SELECT 'B' FROM generate; COMMIT;")
        {
            Ok(()) => println!("committed"),
            Err(e) => println!("{e}"),
        }
        Ok(())
    }

    fn child(what: &str, db: &str) -> R<String> {
        let out = Command::new(std::env::current_exe()?)
            .args([what, db])
            .output()?;
        if !out.status.success() {
            return Err(String::from_utf8_lossy(&out.stderr).into_owned().into());
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    fn lock(db: &str, journal: &str, duckdb_in: &str) -> R<()> {
        clean(db);
        let a = Connection::open(db)?;
        let mode: String =
            a.query_row(&format!("PRAGMA journal_mode={journal}"), [], |r| r.get(0))?;
        a.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT);
             CREATE VIEW generate AS WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<100) SELECT i FROM g;
             INSERT INTO t(who) VALUES ('seed');",
        )?;
        a.execute_batch("BEGIN IMMEDIATE; INSERT INTO t(who) VALUES ('A');")?;
        match duckdb_in {
            "same process" => attach_read_detach(db)?,
            "child process" => {
                child("child-attach", db)?;
            }
            _ => {}
        }
        let b = child("child-write", db)?;
        let a_result = match a.execute_batch("INSERT INTO t(who) VALUES ('A'); COMMIT;") {
            Ok(()) => "committed".to_string(),
            Err(e) => e.to_string(),
        };
        drop(a);
        let c = Connection::open(db)?;
        let check: String = c
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap_or_else(|e| e.to_string());
        let rows: String = c
            .query_row(
                "SELECT group_concat(who || '=' || n, ' ') FROM (SELECT who, count(*) AS n FROM t GROUP BY who ORDER BY who)",
                [],
                |r| r.get(0),
            )
            .unwrap_or_else(|e| e.to_string());
        println!(
            "journal={mode} duckdb={duckdb_in}: other writer B: {b} | A: {a_result} | integrity_check: {} | rows: {rows}",
            check.lines().next().unwrap_or("")
        );
        Ok(())
    }

    fn median(mut v: Vec<f64>) -> f64 {
        v.sort_by(|a, b| a.total_cmp(b));
        v[v.len() / 2]
    }

    fn timed(mut f: impl FnMut() -> R<()>) -> R<f64> {
        f()?;
        let mut v = Vec::new();
        for _ in 0..5 {
            let t = Instant::now();
            f()?;
            v.push(t.elapsed().as_secs_f64() * 1000.0);
        }
        Ok(median(v))
    }

    fn feed(
        s: &Connection,
        d: &duckdb::Connection,
        table: &str,
        ddl: &str,
        select: &str,
        wide: bool,
    ) -> R<()> {
        d.execute_batch(&format!(
            "DROP TABLE IF EXISTS {table}; CREATE TABLE {table}({ddl})"
        ))?;
        let mut app = d.appender(table)?;
        let mut st = s.prepare(select)?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            if wide {
                app.append_row(duckdb::params![
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, f64>(3)?,
                    r.get::<_, String>(4)?
                ])?;
            } else {
                app.append_row(duckdb::params![
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, f64>(2)?
                ])?;
            }
        }
        app.flush()?;
        Ok(())
    }

    fn scan(db: &str, n: i64) -> R<()> {
        clean(db);
        let s = Connection::open(db)?;
        let _: String = s.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        s.execute_batch("PRAGMA synchronous=NORMAL")?;
        s.execute_batch(&format!(
            "CREATE TABLE memories(id INTEGER PRIMARY KEY, agent_id INTEGER, kind TEXT, importance REAL, body TEXT);
             INSERT INTO memories WITH RECURSIVE g(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM g WHERE i<{n}-1)
             SELECT i, i%20, CASE i%4 WHEN 0 THEN 'fact' WHEN 1 THEN 'event' WHEN 2 THEN 'task' ELSE 'note' END,
                    (i%100)/100.0, printf('%0192d', i) FROM g;"
        ))?;
        let d = duckdb::Connection::open_in_memory()?;
        d.execute_batch("SET threads=4")?;
        let wide = timed(|| {
            feed(
                &s,
                &d,
                "m",
                "id BIGINT, agent_id BIGINT, kind VARCHAR, importance DOUBLE, body VARCHAR",
                "SELECT id, agent_id, kind, importance, body FROM memories",
                true,
            )
        })?;
        let narrow = timed(|| {
            feed(
                &s,
                &d,
                "narrow",
                "agent_id BIGINT, kind VARCHAR, importance DOUBLE",
                "SELECT agent_id, kind, importance FROM memories",
                false,
            )
        })?;
        let q = |from: &str| {
            format!(
                "SELECT agent_id, kind, count(*), avg(importance) FROM {from} GROUP BY 1,2 ORDER BY 1,2"
            )
        };
        let native = timed(|| {
            let mut st = d.prepare(&q("m"))?;
            let mut rows = st.query([])?;
            while rows.next()?.is_some() {}
            Ok(())
        })?;
        let sqlite = timed(|| {
            let mut st = s.prepare(&q("memories"))?;
            let mut rows = st.query([])?;
            while rows.next()?.is_some() {}
            Ok(())
        })?;
        // The attach goes last: from here on two SQLite copies touch this file.
        attach(&d, db)?;
        let attached = timed(|| {
            let mut st = d.prepare(&q("s.memories"))?;
            let mut rows = st.query([])?;
            while rows.next()?.is_some() {}
            Ok(())
        })?;
        println!("scan, {n} rows, 4 DuckDB threads, medians of 5 (ms):");
        println!("  aggregate on DuckDB native table        {native:9.1}");
        println!("  aggregate on attached SQLite file       {attached:9.1}");
        println!("  aggregate in SQLite                     {sqlite:9.1}");
        println!("  own connection -> appender, 5 columns   {wide:9.1}");
        println!("  own connection -> appender, 3 columns   {narrow:9.1}");
        Ok(())
    }

    pub fn all(dir: &str) -> R<()> {
        std::fs::create_dir_all(dir)?;
        let d = duckdb::Connection::open_in_memory()?;
        let v: String = d.query_row("SELECT version()", [], |r| r.get(0))?;
        println!(
            "rusqlite bundles SQLite {} | duckdb {v}",
            rusqlite::version()
        );
        d.execute_batch("INSTALL sqlite; LOAD sqlite;")?;
        let (ver, p): (String, String) = d.query_row(
            "SELECT extension_version, install_path FROM duckdb_extensions() WHERE extension_name = 'sqlite_scanner'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        println!(
            "sqlite extension {ver}, {} bytes",
            std::fs::metadata(&p)?.len()
        );
        drop(d);
        let db = format!("{dir}/m0.db");
        for journal in ["wal", "delete"] {
            for place in ["absent", "child process", "same process"] {
                if let Err(e) = lock(&db, journal, place) {
                    println!("journal={journal} duckdb={place}: scenario failed: {e}");
                }
            }
        }
        scan(&format!("{dir}/scan.db"), 1_000_000)
    }
}
