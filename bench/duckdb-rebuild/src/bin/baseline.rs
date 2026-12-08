//! humemdb alone, without DuckDB: the binary size and resident memory to subtract from the rebuild
//! program's (humemdb#22). Opens the SQLite file given and counts its tables.
use humemdb::Database;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: baseline <sqlite-file>")?;
    let db = Database::open(path)?;
    let rows = db.query(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table'",
        &[],
    )?;
    println!("tables {:?}", rows.row(0).to_values());
    let kib: u64 = std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .unwrap_or(0);
    println!("peak_rss_kib {kib}");
    Ok(())
}
