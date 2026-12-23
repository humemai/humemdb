use fallible_iterator::FallibleIterator as _;
use sqlite3_parser::{Bump, lexer::sql::Parser};
fn main() {
    let sql = std::env::args().nth(1).unwrap_or_default();
    let bump = Bump::new();
    let mut p = Parser::new(&bump, sql.as_bytes());
    loop {
        match p.next() {
            Ok(Some(c)) => println!("{c:?}"),
            Ok(None) => break,
            Err(e) => { println!("{e}"); break }
        }
    }
}
