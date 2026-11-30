//! The stub compiler: it refuses every statement, so every case is refused until the compiler of
//! `humemdb-cypher` plugs in.

use rusqlite::Connection;

use crate::{Case, Fixture, Response, Subject};

/// Refuses everything with the same named fix.
#[derive(Debug, Default, Clone, Copy)]
pub struct RefuseAll;

impl RefuseAll {
    pub const FEATURE: &'static str = "compiler";
    pub const FIX: &'static str =
        "humemdb-cypher has no compiler yet; milestone M1 builds `compile` and its adapter here";

    pub fn response(&self) -> Response {
        Response::Refused {
            feature: Self::FEATURE.into(),
            fix: Self::FIX.into(),
        }
    }
}

impl Subject for RefuseAll {
    fn name(&self) -> &str {
        "stub (refuses everything)"
    }

    fn run(&mut self, _case: &Case, _fixture: &Fixture, _db: &Connection) -> Response {
        self.response()
    }
}
