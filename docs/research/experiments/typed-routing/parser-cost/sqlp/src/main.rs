fn main() {
    let sql = std::env::args().nth(1).unwrap_or_default();
    let d = sqlparser::dialect::SQLiteDialect {};
    match sqlparser::parser::Parser::parse_sql(&d, &sql) {
        Ok(s) => println!("{s:?}"),
        Err(e) => println!("{e}"),
    }
}
