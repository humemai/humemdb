//! One fixed-10 pass over consecutive float32 query blobs from stdin.
use std::error::Error;
use std::io::{self, Read};
use std::time::Instant;

use humemdb_vector::{Tuning, compared_all, register_tuned};
use rusqlite::{Connection, OpenFlags};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (path, effort, mode, floor) = match args.as_slice() {
        [path, effort, mode] => (path, effort, mode, None),
        [path, effort, mode, floor] => (path, effort, mode, Some(floor)),
        _ => return Err("usage: fixed_k DB EFFORT smoke|timed [MISS_FLOOR]".into()),
    };
    let timed = match mode.as_str() {
        "smoke" => false,
        "timed" => true,
        _ => return Err("expected smoke or timed".into()),
    };
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut tuning = Tuning {
        // 200 is the default, which runs unset, as the SQL query that the smoke run compares with
        search_list_size: Some(effort.parse()?).filter(|&n| n != 200),
        ..Tuning::default()
    };
    if let Some(floor) = floor {
        tuning.miss_floor = floor.parse()?;
        if tuning.miss_floor == 0 {
            return Err("expected a positive miss floor".into());
        }
    }
    register_tuned(&db, tuning)?;
    let dim: u32 = db.query_row(
        "SELECT v FROM humemdb_vector_ix_meta WHERE k='dimensions'",
        [],
        |row| row.get(0),
    )?;
    let mut bytes = Vec::new();
    io::stdin().read_to_end(&mut bytes)?;
    let width = (dim as usize).checked_mul(4).ok_or("invalid dimension")?;
    if width == 0 || bytes.len() <= width || !bytes.len().is_multiple_of(width) {
        return Err("expected a warm-up query and at least one complete query".into());
    }
    let mut search = db.prepare("SELECT rowid FROM humemdb_vector_search('ix', ?1, 10)")?;
    let mut samples = Vec::new();
    for (i, q) in bytes.chunks_exact(width).enumerate() {
        let start = timed.then(Instant::now);
        let ids = search
            .query_map([q], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let ns = start.map(|t| t.elapsed().as_nanos());
        if ids.len() != 10 {
            return Err(format!("expected 10 IDs, received {}", ids.len()).into());
        }
        if i > 0 {
            samples.push((ids, ns));
        }
    }
    if floor.is_some() && compared_all() != 0 {
        return Err("search fell back to comparing every row".into());
    }
    for (ids, ns) in samples {
        print!("{}", ns.map_or_else(|| "-".into(), |n| n.to_string()));
        for id in ids {
            print!(" {id}");
        }
        println!();
    }
    Ok(())
}
