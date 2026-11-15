//! humemdb: placeholder crate. The design is being researched, see `docs/research` and the open issues.

/// The crate name, so that the workspace has something to build and test.
pub const NAME: &str = "humemdb";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crate_has_its_name() {
        assert_eq!(NAME, "humemdb");
    }
}
