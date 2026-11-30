//! humemdb-cypher: Cypher reads over your own SQLite tables, through a mapping, compiled to SQL.
//!
//! Pre-alpha. The crate does no I/O: it takes text and a mapping and returns SQL. The design is in
//! `docs/research/cypher-architecture.md`, and the decisions are on the state page, `docs/README.md`.

pub mod mapping;
pub mod syntax;

/// The crate name, so that the workspace has something to build and test.
pub const NAME: &str = "humemdb-cypher";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crate_has_its_name() {
        assert_eq!(NAME, "humemdb-cypher");
    }
}
