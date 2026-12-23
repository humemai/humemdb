fn main() {
    let sql = std::env::args().nth(1).unwrap_or_default();
    let p = syntaqlite_syntax::Parser::new();
    let mut s = p.parse(&sql);
    loop {
        match s.next() {
            syntaqlite_syntax::ParseOutcome::Ok(st) => println!("{:?}", st.root()),
            syntaqlite_syntax::ParseOutcome::Err(e) => { println!("{e}"); break }
            syntaqlite_syntax::ParseOutcome::Done => break,
        }
    }
}
