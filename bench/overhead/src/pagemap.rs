//! The cost of the page map (#418) of a file that HumemDB creates: what the checksum VFS does
//! beyond the checksum itself (an 8-byte entry written for each page that a checkpoint writes,
//! one more sync of a small file before the database file's sync, and a compare on each page read
//! from the file). One case per run, so that `perf stat` counts one thing; `pagemap.sh` runs the
//! cases for two builds, alternating, and `pagemap.py` takes the medians. The cases use only the
//! public `Database` API, so the same file builds against a tree that has no page map.
//!
//! Cases (`--part pagemap-<case>`, `--dir` on a disk, not on tmpfs):
//! `setup` (200,000 rows, about 25 MB, checkpointed), `scan` (5 scans of the table, every page
//! read from the file: the cache is 2 MB), `lookup` (100,000 random key lookups, a page read from
//! the file for most), `commit` (5,000 commits of 4 row updates each, strict durability, with the
//! default automatic checkpoint), `checkpoint` (5 rounds: 5,000 random row updates in one
//! transaction, then `wal_checkpoint(TRUNCATE)`, which is timed alone), and `size` (the same rows
//! with and without checksums: how much larger a file is).

use std::path::Path;
use std::time::Instant;

use humemdb::{Database, Value};
use serde_json::{Value as Json, json};

const ROWS: i64 = 200_000;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn id(&mut self) -> i64 {
        1 + (self.next() % ROWS as u64) as i64
    }
}

fn body(i: i64, version: u64) -> String {
    format!("note {i} version {version} {}", "x".repeat(80))
}

pub fn run(case: &str, dir: &Path) -> Result<Json, String> {
    let file = dir.join("pagemap.db");
    let e = |e: humemdb::Error| e.to_string();
    if case == "setup" {
        for ext in ["", "-wal", "-shm", "-pages"] {
            let _ = std::fs::remove_file(dir.join(format!("pagemap.db{ext}")));
        }
        let db = Database::open(&file).map_err(e)?;
        db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)")
            .map_err(e)?;
        for start in (1..=ROWS).step_by(5_000) {
            db.transaction(|tx| {
                for i in start..start + 5_000 {
                    tx.execute(
                        "INSERT INTO note VALUES (?1, ?2)",
                        &[Value::Integer(i), Value::Text(body(i, 0))],
                    )?;
                }
                Ok(())
            })
            .map_err(e)?;
        }
        db.query("PRAGMA wal_checkpoint(TRUNCATE)", &[])
            .map_err(e)?;
        drop(db);
        let pages = std::fs::metadata(&file).map_err(|x| x.to_string())?.len() / 4096;
        return Ok(json!({"case": case, "pages": pages}));
    }
    if case == "size" {
        // the same rows with and without checksums: the 8 bytes of each page leave 4088 of 4096
        // for data, so a file needs up to 8 / 4088 (0.196 percent) more pages
        let mut sizes = Vec::new();
        for (name, rows, pad) in [
            ("small rows", 200_000i64, 80usize),
            ("rows of 1 KB", 20_000, 1_000),
        ] {
            let mut on_off = Vec::new();
            for checksums in [true, false] {
                let f = dir.join(format!("size-{checksums}.db"));
                for ext in ["", "-wal", "-shm", "-pages"] {
                    let _ = std::fs::remove_file(dir.join(format!("size-{checksums}.db{ext}")));
                }
                let db =
                    Database::open_with(&f, humemdb::Options::default().with_checksums(checksums))
                        .map_err(e)?;
                db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)")
                    .map_err(e)?;
                for start in (1..=rows).step_by(5_000) {
                    db.transaction(|tx| {
                        for i in start..(start + 5_000).min(rows + 1) {
                            tx.execute(
                                "INSERT INTO note VALUES (?1, ?2)",
                                &[
                                    Value::Integer(i),
                                    Value::Text(format!("note {i} {}", "x".repeat(pad))),
                                ],
                            )?;
                        }
                        Ok(())
                    })
                    .map_err(e)?;
                }
                db.query("PRAGMA wal_checkpoint(TRUNCATE)", &[])
                    .map_err(e)?;
                drop(db);
                on_off.push(std::fs::metadata(&f).map_err(|x| x.to_string())?.len());
            }
            sizes.push(
                json!({"workload": name, "rows": rows, "with_checksums_bytes": on_off[0],
                              "without_bytes": on_off[1]}),
            );
        }
        return Ok(json!({"case": case, "sizes": sizes}));
    }
    let pages = std::fs::metadata(&file).map_err(|x| x.to_string())?.len() / 4096;
    let db = Database::open(&file).map_err(e)?;
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let started = Instant::now();
    let (ops, extra) = match case {
        "scan" => {
            for _ in 0..5 {
                db.query("SELECT sum(length(body)) FROM note", &[])
                    .map_err(e)?;
            }
            (5, json!({"page_reads_expected": 5 * pages}))
        }
        "lookup" => {
            for _ in 0..100_000 {
                db.query(
                    "SELECT body FROM note WHERE id = ?1",
                    &[Value::Integer(rng.id())],
                )
                .map_err(e)?;
            }
            (100_000, json!({}))
        }
        "commit" => {
            for n in 0..5_000u64 {
                db.transaction(|tx| {
                    for _ in 0..4 {
                        let id = rng.id();
                        tx.execute(
                            "UPDATE note SET body = ?2 WHERE id = ?1",
                            &[Value::Integer(id), Value::Text(body(id, n + 1))],
                        )?;
                    }
                    Ok(())
                })
                .map_err(e)?;
            }
            (5_000, json!({}))
        }
        "checkpoint" => {
            let mut times = Vec::new();
            let mut written = Vec::new();
            let mut frames = Vec::new();
            for round in 0..5u64 {
                // the automatic checkpoint is off for the round, so that the timed one has all of it
                db.execute_batch("PRAGMA wal_autocheckpoint = 0")
                    .map_err(e)?;
                db.transaction(|tx| {
                    for _ in 0..5_000 {
                        let id = rng.id();
                        tx.execute(
                            "UPDATE note SET body = ?2 WHERE id = ?1",
                            &[Value::Integer(id), Value::Text(body(id, round + 1))],
                        )?;
                    }
                    Ok(())
                })
                .map_err(e)?;
                // frames in the log before the checkpoint (a TRUNCATE checkpoint answers 0, 0, 0)
                let wal = std::fs::metadata(dir.join("pagemap.db-wal"))
                    .map_err(|x| x.to_string())?
                    .len();
                if wal < (32 + 1000 * (4096 + 24)) as u64 {
                    return Err(format!(
                        "the automatic checkpoint ran first: {wal} bytes of log"
                    ));
                }
                frames.push((wal - 32) / (4096 + 24));
                let t = Instant::now();
                let r = db
                    .query("PRAGMA wal_checkpoint(TRUNCATE)", &[])
                    .map_err(e)?
                    .to_values();
                times.push(t.elapsed().as_nanos() as u64);
                written.push(format!("{:?}", r[0]));
            }
            return Ok(json!({"case": case, "pages": pages, "checkpoint_ns": times,
                             "checkpoints": written, "log_frames": frames, "wall_ns": started.elapsed().as_nanos() as u64}));
        }
        other => return Err(format!("unknown pagemap case {other}")),
    };
    let wall = started.elapsed().as_nanos() as u64;
    drop(db);
    let mut r = json!({"case": case, "pages": pages, "ops": ops, "wall_ns": wall});
    r.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    Ok(r)
}
