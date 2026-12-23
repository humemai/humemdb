//! Does a parser read a statement as SQLite does? See `../README.md`.
//!
//!   harness tree WORKDIR RESULTS    (WORKDIR holds what `inputs.py` wrote)
//!   harness show PARSER SQL         print one tree
//!   harness depth RESULTS           nesting depth each parser survives (each try in a child process)

mod depth;
mod generator;
mod parsers;
mod texts;
mod tree;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["tree", work, results] => tree::run(work, results),
        ["show", parser, sql] => println!("{:?}", parsers::print(parser, sql)),
        ["depth", results] => depth::run(results),
        ["depth-child", parser, shape, n, action, stack] => depth::child(
            parser,
            shape,
            n.parse().unwrap(),
            action,
            stack.parse().unwrap(),
        ),
        _ => eprintln!("usage: harness tree WORKDIR RESULTS | show PARSER SQL | depth RESULTS"),
    }
}
