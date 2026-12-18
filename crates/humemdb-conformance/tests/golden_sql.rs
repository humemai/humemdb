//! The SQL that `humemdb-cypher` compiles for every conformance case, kept in
//! `tests/golden-sql/<suite>.sql`, so that a change of the renderer or the planner shows as a
//! reviewed diff. After such a change, write the files again with
//! `HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test golden_sql` and review the diff.
//! The answers are held by `tests/compiler.rs`; this test holds the text.

use std::fmt::Write as _;
use std::path::Path;

use humemdb_conformance::Suite;
use humemdb_conformance::cypher::{adapt, declare_types, parameter_types};
use humemdb_cypher::{Dialect, Error, Options, Step, compile_with_types};

fn render(
    statement: &str,
    mapping: &humemdb_cypher::mapping::Mapping,
    params: &serde_json::Value,
) -> String {
    let types = parameter_types(params);
    match compile_with_types(
        statement,
        mapping,
        Dialect::Sqlite,
        &Options::default(),
        &types,
    ) {
        Ok(p) => {
            let mut s = String::new();
            // a filtered vector search: the probe, then the two plans it picks between
            let mut flat: Vec<(&str, &String, &Vec<humemdb_cypher::plan::Bind>)> = Vec::new();
            for step in &p.steps {
                if let Step::Choose(c) = step {
                    flat.push(("probe", &c.probe, &c.probe_binds));
                    flat.push(("scan", &c.scan, &c.scan_binds));
                    flat.push(("index", &c.index, &c.index_binds));
                }
            }
            let mut choices = flat.into_iter();
            for step in &p.steps {
                let (kind, sql, binds) = match step {
                    Step::Query { sql, binds } => ("query", sql, binds),
                    Step::Execute { sql, binds } => ("execute", sql, binds),
                    Step::Choose(_) => match (choices.next(), choices.next(), choices.next()) {
                        (Some(a), Some(b), Some(c)) => {
                            for (kind, sql, binds) in [a, b, c] {
                                let names: Vec<String> = binds
                                    .iter()
                                    .enumerate()
                                    .map(|(i, b)| {
                                        format!(
                                            "?{}=${}{}",
                                            i + 1,
                                            b.parameter,
                                            if b.json { " (json)" } else { "" }
                                        )
                                    })
                                    .collect();
                                let _ = writeln!(
                                    s,
                                    "-- choose {kind}{}",
                                    if names.is_empty() {
                                        String::new()
                                    } else {
                                        format!(", binds {}", names.join(", "))
                                    }
                                );
                                let _ = writeln!(s, "{};", sql.trim_end());
                            }
                            continue;
                        }
                        _ => unreachable!("three statements for each choice"),
                    },
                    other => {
                        let _ = writeln!(s, "-- step {other:?}");
                        continue;
                    }
                };
                let names: Vec<String> = binds
                    .iter()
                    .enumerate()
                    .map(|(i, b)| {
                        format!(
                            "?{}=${}{}",
                            i + 1,
                            b.parameter,
                            if b.json { " (json)" } else { "" }
                        )
                    })
                    .collect();
                let _ = writeln!(s, "-- {kind}{}", {
                    if names.is_empty() {
                        String::new()
                    } else {
                        format!(", binds {}", names.join(", "))
                    }
                });
                let _ = writeln!(s, "{};", sql.trim_end());
            }
            s
        }
        Err(Error::Unsupported(u)) => format!("-- refused: {}\n", u.feature),
        Err(Error::Syntax(_)) => "-- error: SyntaxError\n".into(),
        Err(Error::Semantic(e)) => format!("-- error: {}\n", e.code),
        Err(Error::Mapping(_)) => "-- error: mapping\n".into(),
    }
}

#[test]
fn the_compiled_sql_of_every_case_is_unchanged() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden-sql");
    let bless = std::env::var_os("HUMEMDB_BLESS").is_some();
    let mut changed = Vec::new();
    for suite in Suite::all().unwrap() {
        let mut text = String::new();
        for case in &suite.cases {
            let mut ad = adapt(&suite.fixtures[&case.fixture].mapping);
            if let Ok(db) = suite.fixtures[&case.fixture].open() {
                declare_types(&mut ad, &db);
            }
            let _ = writeln!(text, "-- case {} (fixture {})", case.id, case.fixture);
            for (n, s) in case.setup.iter().enumerate() {
                let _ = writeln!(text, "-- setup {}", n + 1);
                text.push_str(&render(s, &ad.mapping, &serde_json::Value::Null));
            }
            text.push_str(&render(&case.statement, &ad.mapping, &case.params));
            text.push('\n');
        }
        let path = dir.join(format!("{}.sql", suite.name));
        if bless {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(&path, &text).unwrap();
        }
        let want = std::fs::read_to_string(&path).unwrap_or_default();
        if want != text {
            let first = want
                .lines()
                .zip(text.lines())
                .position(|(a, b)| a != b)
                .unwrap_or(want.lines().count().min(text.lines().count()));
            changed.push(format!(
                "{}: first difference at line {}",
                path.display(),
                first + 1
            ));
        }
    }
    assert!(
        changed.is_empty(),
        "the compiled SQL changed (bless with HUMEMDB_BLESS=1 and review the diff):\n{}",
        changed.join("\n")
    );
}
