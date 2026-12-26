//! `humemdb serve FILE` without Python. The same server is in the Python package.

use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    if args.next().as_deref() != Some("serve") {
        eprintln!("{}", humemdb_server::USAGE);
        return ExitCode::from(2);
    }
    ExitCode::from(humemdb_server::run(args.collect()))
}
