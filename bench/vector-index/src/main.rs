//! See README.md.

use std::error::Error;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Instant;

use humemdb_vector::{Metric, Tuning, create_index, register_tuned};
use rusqlite::{Connection, params};

type Res<T> = Result<T, Box<dyn Error>>;

const QUERIES: usize = 500;
/// Single-row transactions timed at each size.
const TIMED: usize = 1_000;
const EFFORTS: [usize; 5] = [20, 50, 100, 200, 400];

/// `n` vectors of a `.bin` file, from row `from` on, as blobs.
fn read(path: &Path, from: usize, n: usize) -> Res<(usize, Vec<Vec<u8>>)> {
    let mut f = File::open(path)?;
    let mut head = [0u8; 8];
    f.read_exact(&mut head)?;
    let dim = u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize;
    f.seek(SeekFrom::Current((from * dim * 4) as i64))?;
    let mut rows = Vec::with_capacity(n);
    for _ in 0..n {
        let mut v = vec![0u8; dim * 4];
        f.read_exact(&mut v)?;
        rows.push(v);
    }
    Ok((dim, rows))
}

fn open(path: &Path, exact_up_to: usize, effort: usize) -> Res<Connection> {
    let c = Connection::open(path)?;
    c.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))?;
    c.execute_batch("PRAGMA synchronous = NORMAL")?;
    register_tuned(
        &c,
        Tuning {
            exact_up_to,
            effort,
        },
    )?;
    Ok(c)
}

/// Anonymous resident memory of this process, in bytes (Linux).
fn memory() -> Res<u64> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let kb = status
        .lines()
        .find_map(|l| l.strip_prefix("RssAnon:"))
        .ok_or("no RssAnon")?;
    Ok(kb.trim().trim_end_matches(" kB").parse::<u64>()? * 1024)
}

fn at(sorted: &[f64], share: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * share) as usize]
}

/// Inserts `rows` one in each transaction. Returns p50 and p99 in milliseconds, and the log bytes per row.
fn timed(c: &Connection, path: &Path, rows: &[Vec<u8>], first: i64) -> Res<(f64, f64, u64)> {
    c.execute_batch("PRAGMA wal_autocheckpoint = 0")?;
    c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
    let mut ms = Vec::with_capacity(rows.len());
    let mut insert = c.prepare("INSERT INTO t(id, v) VALUES(?1, ?2)")?;
    for (i, v) in rows.iter().enumerate() {
        let start = Instant::now();
        insert.execute(params![first + i as i64, v])?;
        ms.push(start.elapsed().as_secs_f64() * 1e3);
    }
    let mut log = path.as_os_str().to_owned();
    log.push("-wal");
    let bytes = std::fs::metadata(log)?.len() / rows.len() as u64;
    c.execute_batch("PRAGMA wal_autocheckpoint = 1000")?;
    ms.sort_by(f64::total_cmp);
    Ok((at(&ms, 0.5), at(&ms, 0.99), bytes))
}

fn load(c: &Connection, rows: &[Vec<u8>], first: i64) -> Res<()> {
    let tx = c.unchecked_transaction()?;
    let mut insert = c.prepare("INSERT INTO t(id, v) VALUES(?1, ?2)")?;
    for (i, v) in rows.iter().enumerate() {
        insert.execute(params![first + i as i64, v])?;
    }
    tx.commit()?;
    Ok(())
}

fn answers(c: &Connection, queries: &[Vec<u8>]) -> Res<(Vec<Vec<i64>>, f64)> {
    let mut search = c.prepare("SELECT rowid FROM humemdb_vector_search('i', ?1, 10)")?;
    let mut all = Vec::new();
    let mut ms = Vec::new();
    for q in queries {
        let start = Instant::now();
        let found = search
            .query_map([q], |r| r.get(0))?
            .collect::<Result<Vec<i64>, _>>()?;
        ms.push(start.elapsed().as_secs_f64() * 1e3);
        all.push(found);
    }
    ms.sort_by(f64::total_cmp);
    Ok((all, at(&ms, 0.5)))
}

/// The memory that the first walk of the graph adds to a new process: the load of the copy.
fn graph_memory(path: &Path, query: &Path, n: u64) -> Res<()> {
    let (dim, q) = read(query, 0, 1)?;
    // everything that is not the graph is in use already: an exact search of another, unindexed connection
    let c = open(path, 0, 10)?;
    c.query_row("SELECT count(v) FROM t", [], |_| Ok(()))?;
    let before = memory()?;
    answers(&c, &q)?;
    println!(
        "memory of the graph: {} bytes per row ({dim} dimensions)",
        memory()?.saturating_sub(before) / n
    );
    Ok(())
}

fn main() -> Res<()> {
    let args: Vec<PathBuf> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    if let [flag, path, query, n] = args.as_slice()
        && flag.as_os_str() == "--memory"
    {
        return graph_memory(path, query, n.to_str().ok_or("ROWS")?.parse()?);
    }
    let [base, queries, n, dir] = args.as_slice() else {
        return Err("BASE.bin QUERIES.bin ROWS DIRECTORY".into());
    };
    let n: usize = n.to_str().ok_or("ROWS")?.parse()?;
    if n < 2_000 {
        return Err("ROWS: at least 2000".into());
    }
    let small = 10_000.min(n / 2);
    let (dim, rows) = read(base, 0, n)?;
    let (_, queries) = read(queries, 0, QUERIES)?;
    std::fs::create_dir_all(dir)?;
    for with_index in [false, true] {
        let path = dir.join(if with_index {
            "indexed.sqlite"
        } else {
            "plain.sqlite"
        });
        for suffix in ["", "-wal", "-shm"] {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
        let c = open(&path, usize::MAX, 0)?;
        c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")?;
        if with_index {
            create_index(&c, "i", "t", "v", dim, Metric::Cosine)?;
        }
        let mut done = 0;
        for size in [small, n] {
            let upto = size - TIMED;
            load(&c, &rows[done..upto], done as i64 + 1)?;
            let (p50, p99, log) = timed(&c, &path, &rows[upto..size], upto as i64 + 1)?;
            println!(
                "{} insert at {size} rows: p50 {p50:.3} ms, p99 {p99:.3} ms, {log} log bytes per row",
                if with_index { "indexed" } else { "plain  " }
            );
            done = size;
        }
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        println!(
            "{} bytes of file per row",
            std::fs::metadata(&path)?.len() / n as u64
        );
    }

    let path = dir.join("indexed.sqlite");
    let (exact, p50) = answers(&open(&path, usize::MAX, 0)?, &queries)?;
    println!("exact search p50 {p50:.2} ms");
    // in a process of its own, whose allocator holds nothing of the writes above
    let status = std::process::Command::new(std::env::current_exe()?)
        .arg("--memory")
        .args([&path, args[1].as_path()])
        .arg(n.to_string())
        .status()?;
    if !status.success() {
        return Err("the memory run failed".into());
    }
    for effort in EFFORTS {
        let (found, p50) = answers(&open(&path, 0, effort)?, &queries)?;
        let right: usize = found
            .iter()
            .zip(&exact)
            .map(|(f, e)| f.iter().filter(|id| e.contains(id)).count())
            .sum();
        println!(
            "effort {effort}: recall@10 {:.4}, search p50 {p50:.3} ms",
            right as f64 / (10 * queries.len()) as f64
        );
    }
    Ok(())
}
