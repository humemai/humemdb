//! The input of the target `compile`: the first byte picks a fixture, the rest is the statement.

use humemdb_conformance::Suite;
use humemdb_conformance::cypher::{Adapted, adapt};
use humemdb_conformance::Fixture;

/// The fixtures of the suites that read, in a fixed order: the first byte of an input is an index
/// into this list.
pub fn fixtures() -> Vec<(String, Fixture, Adapted)> {
    let mut out = Vec::new();
    for suite in Suite::all().expect("suites load") {
        for (name, fx) in &suite.fixtures {
            let ad = adapt(&fx.mapping);
            out.push((format!("{}/{name}", suite.name), fx.clone(), ad));
        }
    }
    out
}
