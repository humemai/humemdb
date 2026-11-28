//! cypherglot: placeholder crate. The design is being researched, see `docs/research/cypherglot-prior-art.md` in the repository and the open issues.

/// The crate name, so that the workspace has something to build and test.
pub const NAME: &str = "cypherglot";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crate_has_its_name() {
        assert_eq!(NAME, "cypherglot");
    }
}
