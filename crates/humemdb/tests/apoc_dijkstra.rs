//! `CALL apoc.algo.dijkstra(a, b, 'T>', 'weight') YIELD weight`, the minimum total cost along a
//! weighted path (#1179, `docs/research/weighted-path.md`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use humemdb::{Database, Limits, Options, Progress, Value};

const SCHEMA: &str = "CREATE TABLE person(id INTEGER PRIMARY KEY);
    CREATE TABLE knows(k INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id),
                       dst INTEGER REFERENCES person(id), weight REAL, note TEXT);
    CREATE TABLE likes(k INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id),
                       dst INTEGER REFERENCES person(id), weight);
    CREATE INDEX knows_src ON knows(src);
    CREATE INDEX knows_dst ON knows(dst);
    CREATE INDEX likes_src ON likes(src);
    CREATE INDEX likes_dst ON likes(dst);";

const GRAPH: &str = "CREATE PROPERTY GRAPH g
    VERTEX TABLES (person)
    EDGE TABLES (
        knows SOURCE KEY (src) REFERENCES person (id)
              DESTINATION KEY (dst) REFERENCES person (id),
        likes SOURCE KEY (src) REFERENCES person (id)
              DESTINATION KEY (dst) REFERENCES person (id))";

const COST: &str = "MATCH (a:person {id: $a}), (b:person {id: $b}) \
     CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight RETURN weight";

fn made(db: Database, data: &str) -> Database {
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch(data).unwrap();
    db.execute(GRAPH, &[]).unwrap();
    db
}

fn db(data: &str) -> Database {
    made(Database::open_in_memory().unwrap(), data)
}

/// Nodes 1 to 6; 6 is on no relationship.
fn example() -> Database {
    db("INSERT INTO person VALUES (1), (2), (3), (4), (5), (6);
        INSERT INTO knows(src, dst, weight) VALUES (1, 2, 9), (1, 3, 1), (3, 2, 1), (2, 4, 0),
            (4, 2, 0), (4, 4, 0), (1, 3, 7), (5, 1, 2);
        INSERT INTO likes(src, dst, weight) VALUES (2, 5, 3), (1, 5, 100);")
}

/// The weights that the statement gives from `a` to `b`: none, or one.
fn cost(db: &Database, types: &str, a: i64, b: i64) -> Vec<f64> {
    let q = COST.replace("knows>", types);
    let rows = db
        .cypher(&q, &[("a", Value::Integer(a)), ("b", Value::Integer(b))])
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    rows.to_values()
        .iter()
        .map(|r| match r[0] {
            Value::Real(w) => w,
            ref other => panic!("{other:?}"),
        })
        .collect()
}

fn values(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
}

#[test]
fn the_cheapest_way_and_not_the_shortest() {
    let db = example();
    assert_eq!(cost(&db, "knows>", 1, 2), [2.0]);
    let hops = "MATCH p = shortestPath((a:person {id: 1})-[:knows*]->(b:person {id: 2})) \
                RETURN length(p)";
    assert_eq!(values(&db, hops), [[Value::Integer(1)]]);
}

#[test]
fn directions_types_cycles_ties_and_ends() {
    let db = example();
    for (types, a, b, want) in [
        ("knows>", 1, 4, Some(2.0)),
        ("knows>", 4, 1, None),
        ("<knows", 4, 1, Some(2.0)),
        ("<knows", 1, 4, None),
        ("knows", 4, 5, Some(4.0)),
        ("knows>", 1, 6, None),
        ("knows>", 6, 1, None),
        ("knows>", 6, 6, Some(0.0)),
        ("knows>", 1, 1, Some(0.0)),
        ("knows>|likes>", 1, 5, Some(5.0)),
        ("likes>", 1, 5, Some(100.0)),
        ("<likes|knows>", 4, 1, None),
        ("knows>|<likes", 5, 4, Some(3.0)),
        ("knows>|knows>|<knows", 4, 5, Some(4.0)),
        ("owes>", 1, 2, None),
        ("owes>", 1, 1, Some(0.0)),
        ("owes>|knows>", 1, 2, Some(2.0)),
    ] {
        assert_eq!(
            cost(&db, types, a, b),
            want.into_iter().collect::<Vec<_>>(),
            "{types} {a} {b}"
        );
    }
}

#[test]
fn the_result_composes_with_the_statement() {
    let db = example();
    let q = "MATCH (a:person {id: 1}), (b:person) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight AS cost WHERE cost > 0 \
             RETURN b.id AS id, cost ORDER BY cost, id";
    let row = |id, w| vec![Value::Integer(id), Value::Real(w)];
    assert_eq!(values(&db, q), [row(3, 1.0), row(2, 2.0), row(4, 2.0)]);
    let q = "MATCH (a:person {id: 1}), (b:person) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight \
             WITH count(*) AS n, sum(weight) AS total RETURN n, total";
    assert_eq!(values(&db, q), [[Value::Integer(4), Value::Real(5.0)]]);
    // a node that an OPTIONAL MATCH did not find gives no row, as an end that is not reached
    let q = "MATCH (a:person {id: 1}) OPTIONAL MATCH (b:person {id: 99}) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight RETURN weight";
    assert!(values(&db, q).is_empty());
    let q = "MATCH (a:person {id: 1}), (b:person {id: 2}) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight \
             CALL apoc.algo.dijkstra(b, a, 'knows', 'weight') YIELD weight AS back \
             RETURN weight, back";
    assert_eq!(values(&db, q), [[Value::Real(2.0), Value::Real(2.0)]]);
}

#[test]
fn it_reads_the_open_transaction_and_a_read_that_cannot_write() {
    let db = example();
    db.transaction(|t| {
        t.execute(
            "UPDATE knows SET weight = 0.5 WHERE src = 1 AND weight = 9",
            &[],
        )?;
        let rows = t.cypher(COST, &[("a", Value::Integer(1)), ("b", Value::Integer(2))])?;
        assert_eq!(rows.to_values(), [[Value::Real(0.5)]]);
        Ok(())
    })
    .unwrap();
    let rows = db
        .read_cypher(COST, &[("a", Value::Integer(1)), ("b", Value::Integer(4))])
        .unwrap();
    assert_eq!(rows.to_values(), [[Value::Real(0.5)]]);
}

#[test]
fn a_weight_without_a_minimum_fails_the_statement() {
    // the bad relationship is behind the end, where the search does not go
    for bad in ["NULL", "-1", "9e999", "-9e999", "'3'", "'x'", "x'00'"] {
        for (table, types) in [("knows", "knows>"), ("likes", "knows>|likes>")] {
            let db = example();
            db.execute_batch(&format!(
                "INSERT INTO {table}(src, dst, weight) VALUES (6, 5, {bad})"
            ))
            .unwrap();
            // a REAL column turns the text '3' into the number
            let fine = bad == "'3'" && table == "knows";
            let q = COST.replace("knows>", types);
            let got = db.cypher(&q, &[("a", Value::Integer(1)), ("b", Value::Integer(2))]);
            if fine {
                assert_eq!(got.unwrap().to_values(), [[Value::Real(2.0)]]);
                continue;
            }
            let e = got.expect_err(bad);
            let text = e.to_string();
            assert!(
                text.contains("not a finite number of 0 or more")
                    && text.contains(&format!("SELECT * FROM \"{table}\" WHERE")),
                "{bad} {table}: {text}"
            );
            assert_eq!(e.code(), "invalid", "{bad}: {text}");
            // a type that is not listed is not read
            if table == "likes" {
                assert_eq!(cost(&db, "knows>", 1, 2), [2.0]);
            }
        }
    }
    // a relationship without one of its ends is none
    let db = example();
    db.execute_batch("INSERT INTO knows(src, dst, weight) VALUES (NULL, 2, -1), (1, NULL, NULL)")
        .unwrap();
    assert_eq!(cost(&db, "knows>", 1, 2), [2.0]);
    let db = example();
    db.execute_batch("UPDATE knows SET weight = 1.7e308")
        .unwrap();
    let e = db
        .cypher(COST, &[("a", Value::Integer(1)), ("b", Value::Integer(4))])
        .unwrap_err();
    assert!(e.to_string().contains("add up to infinity"), "{e}");
}

#[test]
fn a_text_weight_behind_a_cast_fails_the_statement() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY);
         CREATE TABLE knows(k INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id),
                            dst INTEGER REFERENCES person(id), cost TEXT);
         INSERT INTO person VALUES (1), (2), (3);
         INSERT INTO knows(src, dst, cost) VALUES (3, 1, '3');",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (person)
             EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                                DESTINATION KEY (dst) REFERENCES person (id)
                                PROPERTIES (CAST(cost AS DOUBLE) AS weight))",
        &[],
    )
    .unwrap();
    let e = db
        .cypher(COST, &[("a", Value::Integer(1)), ("b", Value::Integer(2))])
        .expect_err("a text weight");
    assert!(e.to_string().contains("not a finite number"), "{e}");
}

#[test]
fn what_is_refused_says_what_to_write() {
    let db = example();
    let call = |args: &str, tail: &str| {
        format!(
            "MATCH (a:person {{id: 1}}), (b:person {{id: 2}}) CALL apoc.algo.dijkstra({args}) {tail}"
        )
    };
    let good = "a, b, 'knows>', 'weight'";
    let end = "YIELD weight RETURN weight";
    for (q, want) in [
        (call("a, 2, 'knows>', 'weight'", end), "node variables"),
        (call("a, b, $t, 'weight'", end), "string literal"),
        (call("a, b, '', 'weight'", end), "string literal"),
        (call("a, b, '<knows>', 'weight'", end), "string literal"),
        (call("a, b, 'knows>|', 'weight'", end), "string literal"),
        (call("a, b, 'knows>', $w", end), "weight property"),
        (call("a, b, 'knows>', 'cost'", end), "has no property cost"),
        (
            call("a, b, 'knows>', 'note'", end),
            "does not declare as a number",
        ),
        (
            call("a, b, 'knows>', 'weight', 1.0", end),
            "leave out the default weight",
        ),
        (call(good, "YIELD path RETURN path"), "YIELD weight alone"),
        (
            call(good, "YIELD path, weight RETURN weight"),
            "YIELD weight alone",
        ),
        (
            call(good, "YIELD cost RETURN cost"),
            "Unknown procedure output",
        ),
        (call("a, b, 'knows>'", end), "required number of arguments"),
        (
            "MATCH (a:person) CALL apoc.path.expand(a, 'knows>', '', 1, 2) YIELD path RETURN path"
                .to_owned(),
            "apoc.algo.dijkstra for a minimum total cost",
        ),
        (
            "MATCH (a:person) CALL apoc.algo.aStar(a, a, 'knows>', 'w', 'x', 'y') YIELD path \
             RETURN path"
                .to_owned(),
            "no other APOC",
        ),
    ] {
        let e = db.cypher(&q, &[]).expect_err(&q);
        let text = format!("{e} {}", e.fix().unwrap_or_default());
        assert!(text.contains(want), "{q}: {text}");
    }
}

#[test]
fn keys_of_text_of_blobs_and_of_two_columns_and_nodes_of_two_tables() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(country TEXT, name TEXT, PRIMARY KEY (country, name));
         CREATE TABLE port(code BLOB PRIMARY KEY);
         CREATE TABLE road(k INTEGER PRIMARY KEY, c1 TEXT, n1 TEXT, c2 TEXT, n2 TEXT, km INTEGER,
             FOREIGN KEY (c1, n1) REFERENCES city, FOREIGN KEY (c2, n2) REFERENCES city);
         CREATE TABLE ferry(k INTEGER PRIMARY KEY, c TEXT, n TEXT, code BLOB REFERENCES port, km,
             FOREIGN KEY (c, n) REFERENCES city);
         INSERT INTO city VALUES ('nl', 'a'), ('nl', 'b'), ('be', 'a');
         INSERT INTO port VALUES (x'01'), (x'02');
         INSERT INTO road(c1, n1, c2, n2, km) VALUES ('nl', 'a', 'nl', 'b', 5),
             ('nl', 'b', 'be', 'a', 5);
         INSERT INTO ferry(c, n, code, km) VALUES ('nl', 'a', x'01', 2), ('be', 'a', x'01', 3),
             ('be', 'a', x'02', 1.5);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g
             VERTEX TABLES (city LABEL place, port LABEL place)
             EDGE TABLES (
                 road SOURCE KEY (c1, n1) REFERENCES city (country, name)
                      DESTINATION KEY (c2, n2) REFERENCES city (country, name),
                 ferry SOURCE KEY (c, n) REFERENCES city (country, name)
                       DESTINATION KEY (code) REFERENCES port (code))",
        &[],
    )
    .unwrap();
    let q = "MATCH (a:place {country: 'nl', name: 'a'}), (b:place {country: 'be'}) \
             CALL apoc.algo.dijkstra(a, b, 'road|ferry', 'km') YIELD weight RETURN weight";
    assert_eq!(values(&db, q), [[Value::Real(5.0)]]);
    // the start and the end are of either table
    let q = "MATCH (a:place), (b:place) \
             CALL apoc.algo.dijkstra(a, b, 'ferry', 'km') YIELD weight \
             WITH count(*) AS n, max(weight) AS most RETURN n, most";
    // the city nl/a, be/a, and both ports reach each other; nl/b only itself
    assert_eq!(values(&db, q), [[Value::Integer(17), Value::Real(6.5)]]);
}

/// A step of the generator of the random graphs (xorshift), with a fixed seed.
fn next(state: &mut u64, below: u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state % below
}

/// Bellman-Ford over `(from, to, weight)`, which keeps no queue.
fn exact(edges: &[(usize, usize, f64)], nodes: usize, start: usize) -> Vec<f64> {
    let mut best = vec![f64::INFINITY; nodes];
    best[start] = 0.0;
    for _ in 0..nodes {
        for &(a, b, w) in edges {
            best[b] = best[b].min(best[a] + w);
        }
    }
    best
}

#[test]
fn random_graphs_give_the_exact_minimum() {
    let mut state = 0x1179_u64;
    for graph in 0..60 {
        let nodes = 2 + next(&mut state, 6) as usize;
        let mut data = String::new();
        for i in 0..nodes {
            data.push_str(&format!("INSERT INTO person VALUES ({i});"));
        }
        // self loops, parallel relationships, cycles, and weights of zero all come up
        let mut edges = [Vec::new(), Vec::new()];
        for _ in 0..next(&mut state, 16) {
            let t = next(&mut state, 2) as usize;
            let (a, b) = (
                next(&mut state, nodes as u64) as usize,
                next(&mut state, nodes as u64) as usize,
            );
            let w = next(&mut state, 5) as f64 / 2.0;
            edges[t].push((a, b, w));
            let table = ["knows", "likes"][t];
            data.push_str(&format!(
                "INSERT INTO {table}(src, dst, weight) VALUES ({a}, {b}, {w});"
            ));
        }
        let db = db(&data);
        for (types, follow) in [
            ("knows>", [(true, false), (false, false)]),
            ("<knows", [(false, true), (false, false)]),
            ("knows", [(true, true), (false, false)]),
            ("knows>|<likes", [(true, false), (false, true)]),
            ("knows|likes", [(true, true), (true, true)]),
        ] {
            let mut steps = Vec::new();
            for (t, (out, back)) in follow.into_iter().enumerate() {
                for &(a, b, w) in &edges[t] {
                    if out {
                        steps.push((a, b, w));
                    }
                    if back {
                        steps.push((b, a, w));
                    }
                }
            }
            let q = format!(
                "MATCH (a:person), (b:person) \
                 CALL apoc.algo.dijkstra(a, b, '{types}', 'weight') YIELD weight \
                 RETURN a.id, b.id, weight ORDER BY a.id, b.id"
            );
            let mut want = Vec::new();
            for a in 0..nodes {
                for (b, &w) in exact(&steps, nodes, a).iter().enumerate() {
                    if w.is_finite() {
                        want.push(vec![
                            Value::Integer(a as i64),
                            Value::Integer(b as i64),
                            Value::Real(w),
                        ]);
                    }
                }
            }
            assert_eq!(values(&db, &q), want, "graph {graph} {types}: {data}");
        }
    }
}

/// A database whose statements count the calls of the progress handler, one for each instruction
/// of SQLite, and stop after `stop` of them.
fn counted(data: &str, stop: Arc<AtomicU64>) -> (Database, Arc<AtomicU64>) {
    let calls = Arc::new(AtomicU64::new(0));
    let seen = calls.clone();
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 1,
        check: Arc::new(move || {
            seen.fetch_add(1, Ordering::Relaxed) >= stop.load(Ordering::Relaxed)
        }),
    });
    let db = made(Database::open_in_memory_with(options).unwrap(), data);
    (db, calls)
}

/// `layers` layers of two nodes, each joined to both of the next, so that `2^layers` paths lead
/// from node 0 to the last node, and each path has its own cost.
fn layered(layers: u64) -> String {
    let mut data = String::from("INSERT INTO person VALUES (0);");
    for l in 1..=layers {
        data.push_str(&format!(
            "INSERT INTO person VALUES ({}), ({});",
            2 * l - 1,
            2 * l
        ));
    }
    for l in 0..layers {
        let from: &[u64] = &if l == 0 {
            vec![0]
        } else {
            vec![2 * l - 1, 2 * l]
        };
        for &a in from {
            for side in 0..2 {
                let b = 2 * l + 1 + side;
                let w = 1.0 + side as f64 / (1u64 << (l + 1)) as f64;
                data.push_str(&format!(
                    "INSERT INTO knows(src, dst, weight) VALUES ({a}, {b}, {w});"
                ));
            }
        }
    }
    data
}

#[test]
fn the_work_grows_with_the_relationships_and_not_with_the_paths() {
    let work: Vec<u64> = [5, 10, 15]
        .into_iter()
        .map(|layers| {
            let (db, calls) = counted(&layered(layers), Arc::new(AtomicU64::new(u64::MAX)));
            let before = calls.load(Ordering::Relaxed);
            let last = 2 * layers as i64;
            assert_eq!(cost(&db, "knows>", 0, last).len(), 1);
            calls.load(Ordering::Relaxed) - before
        })
        .collect();
    // five more layers are 32 times the paths, and about as much more work as the five before
    assert!(work[2] - work[1] < 2 * (work[1] - work[0]), "{work:?}");
    assert!(work[2] < 4 * work[0], "{work:?}");
}

#[test]
fn a_check_and_a_time_limit_stop_a_running_search() {
    // a chain whose end nothing reaches, so that the search reads all of it
    let chain = "INSERT INTO person WITH RECURSIVE n(i) AS
            (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 20000) SELECT i FROM n;
         INSERT INTO person VALUES (-1);
         INSERT INTO knows(src, dst, weight) SELECT id, id + 1, 1 FROM person
            WHERE id >= 0 AND id < 20000;";
    let stop = Arc::new(AtomicU64::new(u64::MAX));
    let (db, calls) = counted(chain, stop.clone());
    let run = || db.cypher(COST, &[("a", Value::Integer(0)), ("b", Value::Integer(-1))]);
    let before = calls.load(Ordering::Relaxed);
    assert!(run().unwrap().is_empty());
    let whole = calls.load(Ordering::Relaxed) - before;
    // the check of the weights is a small part of it: this stop is in the search
    stop.store(
        calls.load(Ordering::Relaxed) + whole * 3 / 4,
        Ordering::Relaxed,
    );
    let e = run().unwrap_err();
    assert_eq!(e.code(), "interrupted", "{e}");
    let after = calls.load(Ordering::Relaxed);
    stop.store(u64::MAX, Ordering::Relaxed);
    assert!(after < before + 2 * whole, "{before} {whole} {after}");
    // the statement and its connection are good for the next search
    assert!(run().unwrap().is_empty());

    let mut limits = Limits::default();
    limits.time = Some(Duration::from_millis(5));
    let e = limits.run(run).unwrap_err();
    assert_eq!(e.code(), "timeout", "{e}");
    assert!(run().unwrap().is_empty());
}

#[test]
fn the_function_takes_no_statement_that_writes_and_no_view() {
    let db = example();
    for statement in ["COMMIT", "DELETE FROM knows", "SELECT 1"] {
        let q = format!(
            "SELECT * FROM humemdb_cheapest('{statement}', humemdb_state(0, 1), humemdb_state(0, 2))"
        );
        let e = db.query(&q, &[]).expect_err(statement);
        assert!(e.to_string().contains("humemdb_cheapest"), "{e}");
    }
    db.execute_batch(
        "CREATE VIEW v AS SELECT * FROM humemdb_cheapest('SELECT 0, 1, 1 WHERE 0', NULL, NULL)",
    )
    .ok();
    assert!(db.query("SELECT * FROM v", &[]).is_err());
}

#[test]
fn a_key_of_many_columns() {
    let db = Database::open_in_memory().unwrap();
    let columns: Vec<String> = (1..=9).map(|i| format!("k{i}")).collect();
    let list = |p: &str| {
        columns
            .iter()
            .map(|c| format!("{p}{c}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let (keys, src, dst) = (list(""), list("s"), list("d"));
    let typed = |p: &str| list(p).replace(", ", " INTEGER, ") + " INTEGER";
    let ones = |last: u8| format!("1, 1, 1, 1, 1, 1, 1, 1, {last}");
    db.execute_batch(&format!(
        "CREATE TABLE n({}, PRIMARY KEY ({keys}));
         CREATE TABLE e(k INTEGER PRIMARY KEY, {}, {}, w REAL,
             FOREIGN KEY ({src}) REFERENCES n, FOREIGN KEY ({dst}) REFERENCES n);
         INSERT INTO n VALUES ({}), ({});
         INSERT INTO e({src}, {dst}, w) VALUES ({}, {}, 4);",
        typed(""),
        typed("s"),
        typed("d"),
        ones(1),
        ones(2),
        ones(1),
        ones(2)
    ))
    .unwrap();
    db.execute(
        &format!(
            "CREATE PROPERTY GRAPH g VERTEX TABLES (n)
             EDGE TABLES (e SOURCE KEY ({src}) REFERENCES n ({keys})
                            DESTINATION KEY ({dst}) REFERENCES n ({keys}))"
        ),
        &[],
    )
    .unwrap();
    let q = "MATCH (a:n), (b:n) CALL apoc.algo.dijkstra(a, b, 'e>', 'w') YIELD weight \
             RETURN weight ORDER BY weight";
    let row = |w| vec![Value::Real(w)];
    assert_eq!(values(&db, q), [row(0.0), row(0.0), row(4.0)]);
}

#[test]
fn a_statement_too_wide_for_sqlite_is_refused() {
    let db = example();
    let calls: String = (0..70)
        .map(|i| format!("CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight AS w{i} "))
        .collect();
    let q = format!("MATCH (a:person {{id: 1}}), (b:person {{id: 2}}) {calls}RETURN w0");
    let e = db.cypher(&q, &[]).unwrap_err();
    assert_eq!(e.code(), "refused", "{e}");
}

#[cfg(feature = "analytics")]
#[test]
fn it_stays_on_sqlite_with_a_reason() {
    use humemdb::Engine;
    let db = example();
    let routed = db
        .cypher_on(
            "MATCH (a:person), (b:person) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight \
             RETURN count(*) AS n, sum(weight) AS total",
            &[],
            Engine::DuckDb,
        )
        .unwrap();
    assert_eq!(routed.engine, Engine::Sqlite);
    assert_eq!(routed.reason, "the program is not one query");
    assert_eq!(
        routed.rows.to_values(),
        db.cypher(
            "MATCH (a:person), (b:person) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight \
             RETURN count(*) AS n, sum(weight) AS total",
            &[]
        )
        .unwrap()
        .to_values()
    );
}

/// A row that refers to a node that does not exist is there while foreign keys are off, stays
/// after they are on again, and can be there in a transaction that defers them. No path crosses
/// it (#1306).
#[test]
fn a_path_does_not_cross_a_node_that_does_not_exist() {
    let searches = [
        "MATCH p = shortestPath((a:person {id: 1})-[:knows*]->(b:person {id: 2})) RETURN length(p)",
        "MATCH p = shortestPath((a:person {id: 2})<-[:knows*]-(b:person {id: 1})) RETURN length(p)",
        "MATCH p = shortestPath((a:person {id: 1})-[:knows*]-(b:person {id: 2})) RETURN length(p)",
        // from the other end, whose test is the narrower one
        "MATCH p = shortestPath((a:person)-[:knows*]->(b:person {id: 2})) WHERE a.id < 2 \
         RETURN length(p)",
        "MATCH (a:person {id: 1}), (b:person {id: 2}) \
         MATCH p = shortestPath((a)-[:knows*]->(b)) RETURN length(p)",
        "MATCH p = (a:person {id: 1})-[:knows*]->(b:person {id: 2}) RETURN min(length(p)) AS n \
         ORDER BY n LIMIT 1",
    ];
    let dangling = "INSERT INTO knows(src, dst, weight) VALUES (1, 99, 1), (99, 2, 1)";
    let check = |run: &dyn Fn(&str) -> Vec<Vec<Value>>, context: &str| {
        for q in searches {
            let found = run(q);
            assert!(
                found.is_empty() || found == [[Value::Null]],
                "{context}: {q}: {found:?}"
            );
        }
        let cheapest = "MATCH (a:person {id: 1}), (b:person {id: 2}) \
             CALL apoc.algo.dijkstra(a, b, 'knows>', 'weight') YIELD weight RETURN weight";
        assert!(run(cheapest).is_empty(), "{context}");
    };

    let db = db("INSERT INTO person VALUES (1), (2)");
    db.execute_batch(&format!(
        "PRAGMA foreign_keys = OFF; {dangling}; PRAGMA foreign_keys = ON"
    ))
    .unwrap();
    check(&|q| values(&db, q), "off");

    let db = self::db("INSERT INTO person VALUES (1), (2)");
    let out: humemdb::Result<()> = db.transaction(|tx| {
        tx.execute("PRAGMA defer_foreign_keys = ON", &[])?;
        tx.execute(dangling, &[])?;
        check(&|q| tx.cypher(q, &[]).unwrap().to_values(), "deferred");
        // once the node is there, the way through it is a path
        tx.execute("INSERT INTO person VALUES (99)", &[])?;
        for q in searches {
            assert_eq!(tx.cypher(q, &[])?.to_values(), [[Value::Integer(2)]], "{q}");
        }
        Ok(())
    });
    out.unwrap();
}
