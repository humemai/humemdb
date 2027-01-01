//! The direct insert of a `CREATE` of nodes (#575) against the program's own steps: random
//! statements run on two copies of a database, one with the direct path on and one with it off,
//! and every result must be the same: the error text, the counters, the notices, and every row
//! of every table with the type of every value. The switch is the failpoints feature's, so that
//! the library that is published has none.
#![cfg(feature = "failpoints")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use humemdb::{Database, Mapping, Options, Value, failpoints};
use humemdb_cypher::mapping::{
    End, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

/// The switch is for the whole process: one test at a time.
static ONE: Mutex<()> = Mutex::new(());

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
}

struct World {
    name: &'static str,
    /// The schema, the same on both copies.
    schema: &'static str,
    /// Statements with the parameters they take: `$a` columns by kind, `$rows` as a list.
    single: &'static [&'static str],
    unwind: &'static [&'static str],
    /// `(table, columns)` to compare.
    tables: &'static [(&'static str, &'static [&'static str])],
    /// The keys of the maps a row has, and what kind of value each takes.
    keys: &'static [&'static str],
    /// Statements that change the schema between two calls, run on another connection.
    changes: &'static [&'static str],
    /// Rows that both copies hold before the first statement, so that a key finds one.
    seed: &'static str,
    /// A `MERGE` or `SET` world: keys often name a row that is there, and half of the lists hold
    /// no key twice.
    merging: bool,
    /// The tables are compared sorted by their columns, not by rowid: a key that the table
    /// generates is random.
    sorted: bool,
    /// The mapping given at open, for a schema whose tables do not infer it.
    given: Option<Given>,
}

/// Node tables as `(table, label, key)`, and the relationship tables.
#[derive(Clone, Copy)]
struct Given {
    nodes: &'static [(&'static str, &'static str, &'static str)],
    edges: &'static [Edge],
}

/// A relationship table with a key of its own (columns separated by commas), which inference
/// would map as a node. Each end is `(column, node table, key column)`.
struct Edge {
    table: &'static str,
    label: &'static str,
    key: &'static str,
    from: (&'static str, &'static str, &'static str),
    to: (&'static str, &'static str, &'static str),
}

/// Makes the tables of `schema` in the file at `path`, and the options that open it with the
/// mapping of `given`, every column a property.
fn given(path: &Path, schema: &str, given: Given) -> Options {
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(schema).unwrap();
    let properties = |table: &str| -> Vec<Property> {
        db.prepare("SELECT name, type FROM pragma_table_info(?1)")
            .unwrap()
            .query_map([table], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap()
            .map(|c| {
                let (name, declared) = c.unwrap();
                Property {
                    column: name.clone(),
                    value_type: ValueType::from_declared(&declared),
                    name,
                }
            })
            .collect()
    };
    let end = |(column, table, referenced): (&str, &str, &str)| End {
        table: table.to_owned(),
        columns: vec![column.to_owned()],
        referenced: vec![referenced.to_owned()],
    };
    Options::with_mapping(Mapping {
        nodes: given
            .nodes
            .iter()
            .map(|&(table, label, key)| NodeSource {
                labels: vec![label.to_owned()],
                table: table.to_owned(),
                key: vec![key.to_owned()],
                properties: properties(table),
            })
            .collect(),
        relationships: given
            .edges
            .iter()
            .map(|e| RelationshipSource {
                rel_type: e.label.to_owned(),
                origin: RelationshipOrigin::Table {
                    table: e.table.to_owned(),
                    key: e.key.split(',').map(str::to_owned).collect(),
                },
                from: end(e.from),
                to: end(e.to),
                properties: properties(e.table),
                enforced: true,
            })
            .collect(),
        ..Mapping::default()
    })
}

/// A new database in a temporary file with the tables of `schema` and the mapping of `g`.
fn open_given(tag: &str, schema: &str, g: Given) -> (Database, PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "humemdb-direct-given-{}-{tag}.db",
        std::process::id()
    ));
    for s in ["", "-wal", "-shm"] {
        let mut q = path.clone().into_os_string();
        q.push(s);
        let _ = std::fs::remove_file(q);
    }
    let options = given(&path, schema, g);
    (Database::open_with(&path, options).unwrap(), path)
}

const WORLDS: &[World] = &[
    World {
        name: "plain",
        schema: "CREATE TABLE M(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT)",
        single: &[
            "CREATE (:M {id: $id, a: $a, b: $b, s: $s})",
            "CREATE (:M {id: $id, a: 1, b: 1.5, s: 'x'})",
            "CREATE (:M {id: $id, a: $a})",
            "CREATE (:M {id: 7, a: $a})",
        ],
        unwind: &[
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: r.a, b: r.b, s: r.s})",
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: 1, s: $s})",
        ],
        tables: &[("m", &["id", "a", "b", "s"])],
        keys: &["id", "a", "b", "s"],
        changes: &[
            "CREATE TRIGGER mt AFTER INSERT ON m BEGIN UPDATE m SET a = a + 1 WHERE id = new.id; END",
            "DROP TRIGGER IF EXISTS mt",
            "CREATE TEMP TRIGGER mtt AFTER INSERT ON main.m BEGIN UPDATE m SET s = 't' WHERE id = new.id; END",
            "DROP TRIGGER IF EXISTS temp.mtt",
            "CREATE TEMP TABLE m(id)",
            "DROP TABLE IF EXISTS temp.m",
        ],
        seed: "",
        merging: false,
        sorted: false,
        given: None,
    },
    World {
        name: "defaults",
        schema: "CREATE TABLE D(id INTEGER PRIMARY KEY, a INTEGER, prev INTEGER DEFAULT (last_insert_rowid()), \
                 lit TEXT DEFAULT 'z', n INTEGER DEFAULT 5, g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        single: &[
            "CREATE (:D {id: $id, a: $a})",
            "CREATE (:D {id: $id, a: $a, lit: $s})",
        ],
        unwind: &["UNWIND $rows AS r CREATE (:D {id: r.id, a: r.a})"],
        tables: &[("d", &["id", "a", "prev", "lit", "n", "g"])],
        keys: &["id", "a"],
        changes: &[],
        seed: "",
        merging: false,
        sorted: false,
        given: None,
    },
    World {
        name: "strict",
        schema: "CREATE TABLE S(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT, x BLOB) STRICT",
        single: &["CREATE (:S {id: $id, a: $a, b: $b, s: $s, x: $x})"],
        unwind: &["UNWIND $rows AS r CREATE (:S {id: r.id, a: r.a, b: r.b, s: r.s, x: r.x})"],
        tables: &[("S", &["id", "a", "b", "s", "x"])],
        keys: &["id", "a", "b", "s", "x"],
        changes: &[
            "CREATE TRIGGER stt AFTER INSERT ON S BEGIN SELECT 1; END",
            "DROP TRIGGER IF EXISTS stt",
        ],
        seed: "",
        merging: false,
        sorted: false,
        given: None,
    },
    World {
        name: "text key nocase",
        schema: "CREATE TABLE T(k TEXT PRIMARY KEY COLLATE NOCASE, v INTEGER)",
        single: &["CREATE (:T {k: $s, v: $a})"],
        unwind: &["UNWIND $rows AS r CREATE (:T {k: r.s, v: r.a})"],
        tables: &[("t", &["k", "v"])],
        keys: &["a", "s"],
        changes: &[],
        seed: "",
        merging: false,
        sorted: false,
        given: None,
    },
    World {
        name: "composite key and affinity",
        schema: "CREATE TABLE C(a INTEGER, b TEXT, v REAL, n NUMERIC, u, PRIMARY KEY(a, b))",
        single: &["CREATE (:C {a: $a, b: $s, v: $b, n: $a, u: $x})"],
        unwind: &["UNWIND $rows AS r CREATE (:C {a: r.a, b: r.s, v: r.b, n: r.n, u: r.x})"],
        tables: &[("c", &["a", "b", "v", "n", "u"])],
        keys: &["a", "s", "b", "n", "x"],
        changes: &[],
        seed: "",
        merging: false,
        sorted: false,
        given: None,
    },
    World {
        name: "referring rows",
        schema: "CREATE TABLE P(id INTEGER PRIMARY KEY, v INTEGER); \
                 CREATE TABLE CH(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES P(id)); \
                 CREATE INDEX ch_pid ON CH(pid)",
        single: &["CREATE (:P {id: $id, v: $a})"],
        unwind: &["UNWIND $rows AS r CREATE (:P {id: r.id, v: r.a})"],
        tables: &[("p", &["id", "v"]), ("ch", &["id", "pid"])],
        keys: &["id", "a"],
        changes: &[
            "INSERT INTO ch(id, pid) VALUES (100, 5)",
            "INSERT INTO ch(id, pid) VALUES (101, 6)",
            "DELETE FROM ch",
        ],
        seed: "",
        merging: false,
        sorted: false,
        given: None,
    },
    World {
        name: "merge and set by key",
        schema: "CREATE TABLE M(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT)",
        single: &[
            "MERGE (n:M {id: $id}) SET n.a = $a",
            "MERGE (n:M {id: $id}) SET n.a = $a, n.s = $s",
            "MERGE (n:M {id: $id}) ON CREATE SET n.a = $a ON MATCH SET n.b = $b",
            "MERGE (n:M {id: $id}) ON CREATE SET n.a = 1, n.s = 'new' SET n.b = $b",
            "MERGE (n:M {id: $id}) ON MATCH SET n.a = $a SET n.s = $s",
            "MERGE (n:M {id: $id})",
            "MERGE (n:M {id: 3}) SET n.a = $a",
            "MATCH (n:M {id: $id}) SET n.a = $a",
            "MATCH (n:M {id: $id}) SET n.a = $a, n.b = $b, n.s = $s",
            "MATCH (n:M {id: 2}) SET n.s = $s",
            "MATCH (n:M {id: $id}) SET n.id = $a",
        ],
        unwind: &[
            "UNWIND $rows AS r MERGE (n:M {id: r.id}) SET n.a = r.a",
            "UNWIND $rows AS r MERGE (n:M {id: r.id}) SET n.a = r.a, n.b = r.b, n.s = r.s",
            "UNWIND $rows AS r MERGE (n:M {id: r.id}) ON CREATE SET n.a = r.a ON MATCH SET n.b = r.b",
            "UNWIND $rows AS r MERGE (n:M {id: r.id})",
            "UNWIND $rows AS r MATCH (n:M {id: r.id}) SET n.a = r.a, n.s = r.s",
        ],
        tables: &[("m", &["id", "a", "b", "s"])],
        keys: &["id", "a", "b", "s"],
        changes: &[
            "CREATE TRIGGER mt AFTER UPDATE ON m BEGIN UPDATE m SET s = 'u' WHERE id = new.id AND s IS NOT 'u'; END",
            "DROP TRIGGER IF EXISTS mt",
            "CREATE TRIGGER mi AFTER INSERT ON m BEGIN UPDATE m SET a = 9 WHERE id = new.id; END",
            "DROP TRIGGER IF EXISTS mi",
            "CREATE TEMP TRIGGER mtt AFTER UPDATE ON main.m BEGIN UPDATE m SET s = 't' WHERE id = new.id AND s IS NOT 't'; END",
            "DROP TRIGGER IF EXISTS temp.mtt",
            "DROP TRIGGER IF EXISTS mt",
            "DROP TRIGGER IF EXISTS mi",
            "CREATE TEMP TABLE m(id)",
            "DROP TABLE IF EXISTS temp.m",
            "DROP TABLE IF EXISTS temp.m",
            "DROP TRIGGER IF EXISTS temp.mtt",
            "ALTER TABLE m ADD COLUMN extra TEXT DEFAULT 'd'",
        ],
        seed: "INSERT INTO m VALUES (0, 0, 0.5, 'x'), (1, 1, 1.5, 'y'), (2, 2, 2.5, NULL), (3, NULL, NULL, NULL), \
               (4, 4, 4.5, '5'), (5, 5, 5.5, ''), (6, 6, 6.5, 'z'), (7, 7, 7.5, 'w')",
        merging: true,
        sorted: false,
        given: None,
    },
    World {
        name: "merge on a text key under nocase, a strict table",
        schema: "CREATE TABLE T(k TEXT PRIMARY KEY COLLATE NOCASE, v INTEGER, w REAL, x BLOB) STRICT; \
                 CREATE TABLE U(k TEXT PRIMARY KEY, v NUMERIC, w)",
        single: &[
            "MERGE (n:T {k: $s}) SET n.v = $a",
            "MERGE (n:T {k: $s}) ON CREATE SET n.v = $a, n.w = $b ON MATCH SET n.x = $x",
            "MATCH (n:T {k: $s}) SET n.v = $a, n.w = $b",
            "MERGE (n:U {k: $s}) SET n.v = $a, n.w = $b",
            "MERGE (n:U {k: $s}) ON CREATE SET n.v = $s ON MATCH SET n.w = $x",
            "MATCH (n:U {k: $s}) SET n.v = $s, n.w = $a",
        ],
        unwind: &[
            "UNWIND $rows AS r MERGE (n:T {k: r.s}) SET n.v = r.a, n.w = r.b",
            "UNWIND $rows AS r MATCH (n:T {k: r.s}) SET n.v = r.a",
            "UNWIND $rows AS r MERGE (n:U {k: r.s}) SET n.v = r.a, n.w = r.x",
            "UNWIND $rows AS r MATCH (n:U {k: r.s}) SET n.v = r.s",
        ],
        tables: &[("t", &["k", "v", "w", "x"]), ("u", &["k", "v", "w"])],
        keys: &["a", "s", "b", "x"],
        changes: &[],
        seed: "INSERT INTO t VALUES ('abc', 1, 0.5, x'00'), ('K', 2, 1.5, NULL), ('x', 3, 2.5, NULL); \
               INSERT INTO u VALUES ('abc', 1, 'p'), ('5', 5, 5), ('', 2, NULL)",
        merging: true,
        sorted: false,
        given: None,
    },
    World {
        name: "merge on a unique column, defaults, required columns",
        schema: "CREATE TABLE E(id INTEGER PRIMARY KEY, email TEXT UNIQUE, a INTEGER DEFAULT 5, n INTEGER NOT NULL DEFAULT 0, r TEXT NOT NULL DEFAULT 'q'); \
                 CREATE TABLE F(k TEXT PRIMARY KEY, req INTEGER NOT NULL, a INTEGER)",
        single: &[
            "MERGE (n:E {email: $s}) SET n.a = $a",
            "MERGE (n:E {id: $id}) ON CREATE SET n.email = $s SET n.a = $a",
            "MERGE (n:E {id: $id}) ON CREATE SET n.a = $a, n.n = $a",
            "MERGE (n:F {k: $s}) ON CREATE SET n.req = $a SET n.a = $a",
            "MERGE (n:F {k: $s}) SET n.a = $a",
            "MATCH (n:F {k: $s}) SET n.req = $a",
            "MATCH (n:E {id: $id}) SET n.a = $a, n.n = $a, n.r = $s",
        ],
        unwind: &[
            "UNWIND $rows AS r MERGE (n:E {email: r.s}) SET n.a = r.a",
            "UNWIND $rows AS r MERGE (n:E {id: r.id}) ON CREATE SET n.email = r.s SET n.a = r.a",
            "UNWIND $rows AS r MERGE (n:F {k: r.s}) ON CREATE SET n.req = r.a SET n.a = r.a",
        ],
        tables: &[("e", &["email", "a", "n", "r"]), ("f", &["k", "req", "a"])],
        keys: &["id", "a", "s"],
        changes: &[],
        seed: "INSERT INTO e VALUES (1, 'x', 1, 1, 'r'), (2, '', 2, 2, 'r'), (3, 'K', 3, 3, 'r'), (4, NULL, 4, 4, 'r'); \
               INSERT INTO f VALUES ('x', 1, 1), ('', 2, 2)",
        merging: true,
        sorted: true,
        given: None,
    },
    World {
        name: "merge into a table that others refer to",
        schema: "CREATE TABLE P(id INTEGER PRIMARY KEY, v INTEGER); \
                 CREATE TABLE CH(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES P(id))",
        single: &[
            "MERGE (n:P {id: $id}) SET n.v = $a",
            "MATCH (n:P {id: $id}) SET n.v = $a",
        ],
        unwind: &[
            "UNWIND $rows AS r MERGE (n:P {id: r.id}) SET n.v = r.a",
            "UNWIND $rows AS r MATCH (n:P {id: r.id}) SET n.v = r.a",
        ],
        tables: &[("p", &["id", "v"]), ("ch", &["id", "pid"])],
        keys: &["id", "a"],
        changes: &[
            "PRAGMA foreign_keys = OFF",
            "INSERT INTO ch(id, pid) VALUES (100, 5)",
            "INSERT INTO ch(id, pid) VALUES (101, 1002)",
            "DELETE FROM ch",
        ],
        seed: "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)",
        merging: true,
        sorted: false,
        given: None,
    },
    World {
        name: "batches into a node table that two tables refer to",
        schema: "CREATE TABLE P(id INTEGER PRIMARY KEY, v INTEGER, t TEXT UNIQUE); \
                 CREATE TABLE R1(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES P(id), w TEXT); \
                 CREATE INDEX r1_pid ON R1(pid); \
                 CREATE TABLE R2(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES P(id)); \
                 CREATE TABLE R3(pid INTEGER PRIMARY KEY REFERENCES P(id)); \
                 CREATE TABLE R4(id INTEGER PRIMARY KEY, pt TEXT REFERENCES P(t))",
        single: &[
            "CREATE (:P {id: $id, v: $a})",
            "MERGE (n:P {id: $id}) SET n.v = $a",
            "MERGE (n:P {t: $s}) ON CREATE SET n.v = $a",
        ],
        unwind: &[
            "UNWIND $rows AS r CREATE (:P {id: r.id, v: r.a})",
            "UNWIND $rows AS r MERGE (n:P {id: r.id}) ON CREATE SET n.v = r.a",
            "UNWIND $rows AS r MERGE (n:P {id: r.id}) SET n.v = r.a",
            "UNWIND $rows AS r MERGE (n:P {t: r.s}) ON CREATE SET n.v = r.a",
        ],
        tables: &[("p", &["v", "t"])],
        keys: &["id", "a", "s"],
        changes: &[
            "PRAGMA foreign_keys = OFF",
            "INSERT INTO r1(id, pid) VALUES (1, 5)",
            "INSERT INTO r2(id, pid) VALUES (1, 6)",
            "INSERT INTO r3(pid) VALUES (7)",
            "INSERT INTO r4(id, pt) VALUES (1, 's1')",
            "DELETE FROM r1",
            "DELETE FROM r2",
            "DELETE FROM r3",
            "DELETE FROM r4",
            "INSERT INTO r1(id, pid) VALUES (2, 8)",
            "INSERT INTO r2(id, pid) VALUES (2, 1)",
            "DELETE FROM r1",
            "DELETE FROM r2",
        ],
        seed: "INSERT INTO p VALUES (1, 1, 'x'), (2, 2, 'y'); \
               INSERT INTO r1(id, pid) VALUES (10, 1); INSERT INTO r2(id, pid) VALUES (10, 2)",
        merging: true,
        sorted: true,
        given: None,
    },
    World {
        name: "delete by key",
        schema: "CREATE TABLE M(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT)",
        single: &[
            "MATCH (n:M {id: $id}) DELETE n",
            "MATCH (n:M {id: $id}) DETACH DELETE n",
            "MATCH (n:M {id: 3}) DELETE n",
            "MATCH (n:M {id: $s}) DELETE n",
            "MATCH (n:M {id: $id}) DELETE n RETURN 1 AS one",
            "CREATE (:M {id: $id, a: $a})",
            "MERGE (n:M {id: $id}) SET n.a = $a",
        ],
        unwind: &[
            "UNWIND $rows AS r MATCH (n:M {id: r.id}) DELETE n",
            "UNWIND $rows AS r MATCH (n:M {id: r.id}) DETACH DELETE n",
            "UNWIND $rows AS r MERGE (n:M {id: r.id}) SET n.a = r.a",
        ],
        tables: &[("m", &["id", "a", "b", "s"])],
        keys: &["id", "a", "b", "s"],
        changes: &[
            "CREATE TRIGGER md AFTER DELETE ON m BEGIN INSERT INTO m VALUES (old.id + 100, 1, 1.0, 'r'); END",
            "DROP TRIGGER IF EXISTS md",
            "CREATE TRIGGER mi BEFORE DELETE ON m BEGIN SELECT RAISE(IGNORE); END",
            "DROP TRIGGER IF EXISTS mi",
            "CREATE TEMP TRIGGER mtt AFTER DELETE ON main.m BEGIN UPDATE m SET s = 't'; END",
            "DROP TRIGGER IF EXISTS temp.mtt",
            "CREATE TEMP TABLE m(id)",
            "DROP TABLE IF EXISTS temp.m",
        ],
        seed: "INSERT INTO m VALUES (0, 0, 0.5, 'x'), (1, 1, 1.5, 'y'), (2, 2, 2.5, NULL), (3, NULL, NULL, NULL), \
               (4, 4, 4.5, '5'), (5, 5, 5.5, ''), (6, 6, 6.5, 'z'), (7, 7, 7.5, 'w')",
        merging: true,
        sorted: false,
        given: None,
    },
    World {
        name: "delete a node that others refer to",
        schema: "CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER); \
                 CREATE TABLE ch(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id)); \
                 CREATE INDEX ch_pid ON ch(pid); \
                 CREATE TABLE q(id INTEGER PRIMARY KEY, v INTEGER); \
                 CREATE TABLE link(id INTEGER PRIMARY KEY, a INTEGER REFERENCES q(id), b INTEGER REFERENCES q(id))",
        single: &[
            "MATCH (n:P {id: $id}) DELETE n",
            "MATCH (n:P {id: $id}) DETACH DELETE n",
            "MATCH (n:CH {id: $id}) DELETE n",
            "MATCH (n:CH {id: $id}) DETACH DELETE n",
            "MATCH (n:Q {id: $id}) DELETE n",
            "MATCH (n:Q {id: $id}) DETACH DELETE n",
            "CREATE (:P {id: $id, v: $a})",
            "CREATE (:Q {id: $id, v: $a})",
        ],
        unwind: &[
            "UNWIND $rows AS r MATCH (n:P {id: r.id}) DELETE n",
            "UNWIND $rows AS r MATCH (n:P {id: r.id}) DETACH DELETE n",
            "UNWIND $rows AS r MATCH (n:Q {id: r.id}) DELETE n",
            "UNWIND $rows AS r MATCH (n:CH {id: r.id}) DELETE n",
            "UNWIND $rows AS r CREATE (:P {id: r.id, v: r.a})",
            "UNWIND $rows AS r CREATE (:Q {id: r.id, v: r.a})",
        ],
        tables: &[
            ("p", &["id", "v"]),
            ("ch", &["id", "pid"]),
            ("q", &["id", "v"]),
            ("link", &["id", "a", "b"]),
        ],
        keys: &["id", "a"],
        changes: &[
            "PRAGMA foreign_keys = OFF",
            "INSERT INTO ch(id, pid) VALUES (100, 5)",
            "INSERT INTO ch(id, pid) VALUES (101, 1002)",
            "DELETE FROM ch WHERE id > 99",
            "INSERT INTO link(id, a, b) VALUES (100, 5, 6)",
            "INSERT INTO link(id, a, b) VALUES (101, 1003, 1)",
            "DELETE FROM link WHERE id > 99",
            "PRAGMA foreign_keys = ON",
        ],
        seed: "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3), (4, 4); \
               INSERT INTO ch VALUES (10, 1), (11, 2), (12, NULL); \
               INSERT INTO q VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5); \
               INSERT INTO link VALUES (10, 1, 2), (11, 2, 3)",
        merging: true,
        sorted: false,
        given: Some(Given {
            nodes: &[("p", "P", "id"), ("ch", "CH", "id"), ("q", "Q", "id")],
            edges: &[Edge {
                table: "link",
                label: "LINK",
                key: "id",
                from: ("a", "q", "id"),
                to: ("b", "q", "id"),
            }],
        }),
    },
    World {
        name: "relate two nodes",
        schema: "CREATE TABLE P(id INTEGER PRIMARY KEY, v INTEGER); \
                 CREATE TABLE K(a INTEGER REFERENCES P(id), b INTEGER REFERENCES P(id), w REAL, s TEXT DEFAULT 'd', PRIMARY KEY(a, b))",
        single: &[
            "MATCH (x:P {id: $id}), (y:P {id: $a}) CREATE (x)-[:K]->(y)",
            "MATCH (x:P {id: $id}), (y:P {id: $a}) CREATE (x)<-[:K {w: $b, s: $s}]-(y)",
            "MATCH (x:P {id: $id}) MATCH (y:P {id: $a}) MERGE (x)-[:K]->(y)",
            "MATCH (x:P), (y:P) WHERE y.id = $a AND x.id = $id MERGE (x)-[:K {w: $b}]->(y)",
            "MATCH (x:P {id: $id}), (y:P {id: $a}) MERGE (x)-[r:K]->(y) ON CREATE SET r.s = $s",
            "MATCH (x:P {id: $id}), (y:P {id: 2}) CREATE (x)-[:K {s: 'lit'}]->(y)",
        ],
        unwind: &[
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:P {id: r.a}) CREATE (x)-[:K]->(y)",
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:P {id: r.a}) CREATE (x)-[:K {w: r.b, s: r.s}]->(y)",
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:P {id: r.a}) MERGE (x)-[:K]->(y)",
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:P {id: r.a}) MERGE (x)-[:K {w: r.b}]->(y)",
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:P {id: r.a}) MERGE (x)-[e:K]->(y) ON CREATE SET e.s = r.s",
        ],
        tables: &[("k", &["a", "b", "w", "s"])],
        keys: &["id", "a", "b", "s"],
        changes: &[
            "CREATE TRIGGER kt AFTER INSERT ON k BEGIN UPDATE k SET s = 't' WHERE a = new.a AND b = new.b; END",
            "DROP TRIGGER IF EXISTS kt",
            "CREATE TEMP TRIGGER ktt AFTER INSERT ON main.k BEGIN UPDATE k SET w = 1 WHERE a = new.a AND b = new.b; END",
            "DROP TRIGGER IF EXISTS temp.ktt",
            "CREATE TEMP TABLE p(id)",
            "DROP TABLE IF EXISTS temp.p",
            "DELETE FROM k",
            "DELETE FROM k",
            "DELETE FROM k",
        ],
        seed: "INSERT INTO p VALUES (0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7)",
        merging: true,
        sorted: false,
        given: None,
    },
    World {
        name: "relate by text keys, a generated relationship key",
        schema: "CREATE TABLE p(id INTEGER PRIMARY KEY); \
                 CREATE TABLE m(t TEXT PRIMARY KEY COLLATE NOCASE); \
                 CREATE TABLE l(id INTEGER PRIMARY KEY, p INTEGER REFERENCES p(id), m TEXT REFERENCES m(t), n INTEGER, c TEXT NOT NULL DEFAULT 'c')",
        single: &[
            "MATCH (x:P {id: $id}), (y:M {t: $s}) CREATE (x)-[:L]->(y)",
            "MATCH (x:P {id: $id}), (y:M {t: $s}) CREATE (x)-[:L {n: $a}]->(y)",
            "MATCH (x:P {id: $id}), (y:M {t: $s}) MERGE (x)-[:L]->(y)",
            "MATCH (x:P {id: $id}), (y:M {t: $s}) MERGE (x)-[:L {n: $a}]->(y)",
            "MATCH (x:P {id: $id}), (y:M {t: $s}) MERGE (x)-[r:L]->(y) ON CREATE SET r.c = $s",
        ],
        unwind: &[
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:M {t: r.s}) CREATE (x)-[:L {n: r.a}]->(y)",
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:M {t: r.s}) MERGE (x)-[:L]->(y)",
            "UNWIND $rows AS r MATCH (x:P {id: r.id}), (y:M {t: r.s}) MERGE (x)-[:L {n: r.a}]->(y)",
        ],
        tables: &[("l", &["id", "p", "m", "n", "c"])],
        keys: &["id", "a", "s"],
        changes: &["DELETE FROM l"],
        seed: "INSERT INTO p VALUES (0), (1), (2), (3), (4), (5), (6), (7); \
               INSERT INTO m VALUES ('abc'), ('K'), (''), ('x'), ('5')",
        merging: true,
        sorted: false,
        given: Some(Given {
            nodes: &[("p", "P", "id"), ("m", "M", "t")],
            edges: &[Edge {
                table: "l",
                label: "L",
                key: "id",
                from: ("p", "p", "id"),
                to: ("m", "m", "t"),
            }],
        }),
    },
    World {
        name: "delete with ON DELETE actions and a nocase text key",
        schema: "CREATE TABLE A(k TEXT PRIMARY KEY COLLATE NOCASE, v INTEGER); \
                 CREATE TABLE B(k TEXT PRIMARY KEY, v INTEGER) STRICT; \
                 CREATE TABLE C(id INTEGER PRIMARY KEY, bk TEXT REFERENCES B(k) ON DELETE CASCADE); \
                 CREATE TABLE U(id INTEGER PRIMARY KEY, w INTEGER) WITHOUT ROWID",
        single: &[
            "MATCH (n:A {k: $s}) DELETE n",
            "MATCH (n:B {k: $s}) DELETE n",
            "MATCH (n:B {k: $s}) DETACH DELETE n",
            "MATCH (n:U {id: $id}) DELETE n",
            "CREATE (:A {k: $s, v: $a})",
            "CREATE (:B {k: $s, v: $a})",
            "CREATE (:U {id: $id, w: $a})",
        ],
        unwind: &[
            "UNWIND $rows AS r MATCH (n:A {k: r.s}) DELETE n",
            "UNWIND $rows AS r MATCH (n:B {k: r.s}) DELETE n",
            "UNWIND $rows AS r MATCH (n:U {id: r.id}) DELETE n",
            "UNWIND $rows AS r CREATE (:A {k: r.s, v: r.a})",
            "UNWIND $rows AS r CREATE (:U {id: r.id, w: r.a})",
        ],
        tables: &[
            ("a", &["k", "v"]),
            ("b", &["k", "v"]),
            ("c", &["id", "bk"]),
            ("u", &["id", "w"]),
        ],
        keys: &["id", "a", "s"],
        changes: &[
            "INSERT INTO a VALUES (NULL, 9)",
            "DELETE FROM a WHERE k IS NULL",
        ],
        seed: "INSERT INTO a VALUES ('abc', 1), ('K', 2), ('x', 3), ('', 4); \
               INSERT INTO b VALUES ('abc', 1), ('K', 2), ('5', 5); \
               INSERT INTO c VALUES (1, 'abc'), (2, 'K'); \
               INSERT INTO u VALUES (1, 1), (2, 2), (3, 3), (4, 4)",
        merging: true,
        sorted: true,
        given: None,
    },
    World {
        name: "create a node with its relationship",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT); \
                 CREATE TABLE m(id INTEGER PRIMARY KEY, s TEXT, b REAL, n INTEGER DEFAULT 5); \
                 CREATE TABLE about(e INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES m(id), dst INTEGER NOT NULL REFERENCES t(id), w REAL); \
                 CREATE INDEX about_src ON about(src); CREATE INDEX about_dst ON about(dst); \
                 CREATE TABLE nx(src INTEGER REFERENCES m(id), dst INTEGER REFERENCES m(id), PRIMARY KEY(src, dst)); \
                 CREATE INDEX nx_dst ON nx(dst)",
        single: &[
            "MATCH (x:T {id: $a}) CREATE (:M {id: $id, s: $s})-[:ABOUT]->(x)",
            "MATCH (x:T {id: $a}) CREATE (x)<-[:ABOUT {w: $b}]-(:M {id: $id, s: $s, b: $b})",
            "CREATE (:M {id: $id, s: $s})-[:ABOUT]->(:T {id: $id, name: $s})",
            "CREATE (x:T {id: $id}), (y:M {id: $id}), (y)-[:ABOUT {w: 0.5}]->(x)",
            "MATCH (p:M {id: $a}) CREATE (:M {id: $id, s: $s})-[:NX]->(p)",
            "MATCH (p:M {id: $a}) CREATE (p)-[:NX]->(:M {id: $id})",
            "CREATE (:M {id: $id, s: $s})-[:NX]->(:M {id: $a})",
            "MATCH (x:T {id: 1}) CREATE (:M {id: $id})-[:ABOUT]->(x)",
            "MATCH (x:T {id: $a}) CREATE (:M {id: $id, b: $b})-[:ABOUT]->(x) RETURN 1 AS one",
        ],
        unwind: &[
            "UNWIND $rows AS r MATCH (x:T {id: r.a}) CREATE (:M {id: r.id, s: r.s})-[:ABOUT]->(x)",
            "UNWIND $rows AS r MATCH (x:T {id: r.a}) CREATE (:M {id: r.id, b: r.b})-[:ABOUT {w: r.b}]->(x)",
            "UNWIND $rows AS r CREATE (:M {id: r.id, s: r.s})-[:ABOUT]->(:T {id: r.id, name: r.s})",
            "UNWIND $rows AS r MATCH (p:M {id: r.a}) CREATE (:M {id: r.id, s: r.s})-[:NX]->(p)",
            "UNWIND $rows AS r CREATE (:M {id: r.id})-[:NX]->(:M {id: r.a, s: r.s})",
        ],
        tables: &[
            ("t", &["id", "name"]),
            ("m", &["id", "s", "b", "n"]),
            ("about", &["e", "src", "dst", "w"]),
            ("nx", &["src", "dst"]),
        ],
        keys: &["id", "a", "b", "s"],
        changes: &[
            "PRAGMA foreign_keys = OFF",
            "INSERT INTO about(src, dst) VALUES (1002, 1)",
            "INSERT INTO nx(src, dst) VALUES (1005, 1006)",
            "DELETE FROM about",
            "DELETE FROM nx",
            "PRAGMA foreign_keys = ON",
            "CREATE TRIGGER mt AFTER INSERT ON m BEGIN UPDATE m SET s = 'u' WHERE id = new.id; END",
            "DROP TRIGGER IF EXISTS mt",
            "CREATE TRIGGER et AFTER INSERT ON about BEGIN UPDATE about SET w = 9 WHERE e = new.e; END",
            "DROP TRIGGER IF EXISTS et",
            "CREATE TEMP TRIGGER tt AFTER INSERT ON main.t BEGIN SELECT 1; END",
            "DROP TRIGGER IF EXISTS temp.tt",
            "CREATE TEMP TABLE t(id)",
            "DROP TABLE IF EXISTS temp.t",
            "DROP TRIGGER IF EXISTS mt",
            "DROP TRIGGER IF EXISTS et",
            "DROP TRIGGER IF EXISTS temp.tt",
            "DROP TABLE IF EXISTS temp.t",
        ],
        seed: "INSERT INTO t VALUES (0, 'z'), (1, 'o'), (2, NULL), (3, 'x'); \
               INSERT INTO m(id) VALUES (0), (1), (2), (3), (7)",
        merging: true,
        sorted: false,
        given: Some(Given {
            nodes: &[("t", "T", "id"), ("m", "M", "id")],
            edges: &[
                Edge {
                    table: "about",
                    label: "ABOUT",
                    key: "e",
                    from: ("src", "m", "id"),
                    to: ("dst", "t", "id"),
                },
                Edge {
                    table: "nx",
                    label: "NX",
                    key: "src,dst",
                    from: ("src", "m", "id"),
                    to: ("dst", "m", "id"),
                },
            ],
        }),
    },
];

/// Twenty tables refer to the node's table: more than the sixteen that the first direct insert
/// looked up, and the case of #575 where one statement over all of them was the cost.
fn many_referring() -> World {
    let mut schema = String::from("CREATE TABLE P(id INTEGER PRIMARY KEY, v INTEGER); ");
    let mut changes = vec!["PRAGMA foreign_keys = OFF".to_owned()];
    for k in 0..20 {
        schema +=
            &format!("CREATE TABLE C{k}(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES P(id)); ");
        changes.push(format!(
            "INSERT INTO c{k}(id, pid) VALUES (1, {})",
            1001 + k
        ));
        changes.push(format!("DELETE FROM c{k}"));
    }
    let leak = |s: String| -> &'static str { Box::leak(s.into_boxed_str()) };
    World {
        name: "many tables refer to the node",
        schema: leak(schema),
        single: &[
            "CREATE (:P {id: $id, v: $a})",
            "MERGE (n:P {id: $id}) SET n.v = $a",
            "MATCH (n:P {id: $id}) SET n.v = $a",
            "MATCH (n:P {id: $id}) DELETE n",
        ],
        unwind: &["UNWIND $rows AS r CREATE (:P {id: r.id, v: r.a})"],
        tables: &[("p", &["id", "v"]), ("c3", &["id", "pid"])],
        keys: &["id", "a"],
        changes: Box::leak(
            changes
                .into_iter()
                .map(leak)
                .collect::<Vec<&'static str>>()
                .into_boxed_slice(),
        ),
        seed: "INSERT INTO p VALUES (1, 1), (2, 2)",
        merging: true,
        sorted: false,
        given: None,
    }
}

fn scalar(rng: &mut Rng, kind: usize, odd: usize) -> Value {
    // kind: 0 integer-ish, 1 real-ish, 2 text-ish, 3 blob-ish; most draws are of the kind
    let ints = [
        0i64,
        1,
        -1,
        2,
        3,
        7,
        1 << 53,
        (1 << 53) + 1,
        i64::MAX,
        i64::MIN,
        -(1 << 53),
    ];
    let reals = [
        0.5,
        -0.0,
        0.0,
        1e300,
        5e-324,
        2.0,
        -1.5,
        1e22,
        0.1,
        f64::NAN,
        f64::INFINITY,
    ];
    // a merging world leaves out the two that the parameter check refuses before anything runs
    let reals = if odd > 14 { &reals[..9] } else { &reals[..] };
    let texts = [
        "", "x", "5", "5.0", "é", "a\u{0}b", "K", "k", "Abc", "abc", " 7",
    ];
    if rng.below(odd) == 0 {
        return match rng.below(5) {
            0 => Value::Null,
            1 => Value::Boolean(rng.below(2) == 0),
            2 => Value::Integer(*rng.pick(&ints)),
            3 => Value::Real(*rng.pick(reals)),
            _ => Value::Text((*rng.pick(&texts)).to_owned()),
        };
    }
    match kind {
        0 => Value::Integer(*rng.pick(&ints)),
        1 => Value::Real(*rng.pick(reals)),
        2 => Value::Text((*rng.pick(&texts)).to_owned()),
        _ => Value::Blob(vec![rng.below(256) as u8; rng.below(4)]),
    }
}

/// The kind a key of a row mostly takes.
fn kind_of(key: &str) -> usize {
    match key {
        "b" => 1,
        "s" => 2,
        "x" => 3,
        _ => 0,
    }
}

fn key_value(rng: &mut Rng, key: &str, next: &mut i64, world: &World) -> Value {
    match drawn(rng, key, next, world) {
        // after a row with the largest key, SQLite draws a random one for a row without a key
        Value::Integer(i64::MAX) if world.name == "create a node with its relationship" => {
            Value::Integer(i64::MAX - 1_000_000)
        }
        v => v,
    }
}

fn drawn(rng: &mut Rng, key: &str, next: &mut i64, world: &World) -> Value {
    let merging = world.merging;
    let world = world.name;
    // the key of the matched node: mostly one that is there, so that the statement makes something
    if world == "create a node with its relationship" && key == "a" && rng.below(10) != 0 {
        return Value::Integer(rng.below(4) as i64);
    }
    let key_like = matches!(key, "id") || (world == "composite key and affinity" && key == "a");
    if key_like {
        // a new node of the linked world mostly takes a key that is not there
        let linked = world == "create a node with its relationship";
        return match rng.below(if merging && !linked { 3 } else { 10 }) {
            0 => Value::Integer(rng.below(8) as i64),
            1 => match scalar(rng, 0, 14) {
                Value::Null => Value::Text("n".into()),
                v => v,
            },
            _ => {
                *next += 1;
                Value::Integer(*next)
            }
        };
    }
    scalar(rng, kind_of(key), if merging { 80 } else { 14 })
}

struct Pair {
    direct: Database,
    steps: Database,
    other_direct: Database,
    other_steps: Database,
    paths: Vec<PathBuf>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        for p in &self.paths {
            for s in ["", "-wal", "-shm"] {
                let mut q = p.clone().into_os_string();
                q.push(s);
                let _ = std::fs::remove_file(q);
            }
        }
    }
}

fn pair(world: &World, seed: u64) -> Pair {
    let mut paths = Vec::new();
    let mut open = |tag: &str| {
        let p = std::env::temp_dir().join(format!(
            "humemdb-direct-{}-{seed}-{tag}.db",
            std::process::id()
        ));
        paths.push(p.clone());
        let open = || match world.given {
            Some(g) => {
                // the tables are there already, so only the mapping is made
                Database::open_with(&p, given(&p, "", g)).unwrap()
            }
            None => Database::open(&p).unwrap(),
        };
        let a = match world.given {
            Some(g) => Database::open_with(&p, given(&p, world.schema, g)).unwrap(),
            None => {
                let a = Database::open(&p).unwrap();
                a.execute_batch(world.schema).unwrap();
                a
            }
        };
        if !world.seed.is_empty() {
            a.execute_batch(world.seed).unwrap();
        }
        let b = open();
        (a, b)
    };
    let (direct, other_direct) = open("d");
    let (steps, other_steps) = open("s");
    Pair {
        direct,
        steps,
        other_direct,
        other_steps,
        paths,
    }
}

fn dump(db: &Database, world: &World) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    for (table, columns) in world.tables {
        let list: Vec<String> = columns
            .iter()
            .map(|c| format!("typeof({c}), {c}"))
            .collect();
        let rows = db
            .query(
                &format!(
                    "SELECT {} FROM main.{table} ORDER BY {}",
                    list.join(", "),
                    if world.sorted {
                        columns.join(", ")
                    } else {
                        "rowid".to_owned()
                    }
                ),
                &[],
            )
            .unwrap_or_else(|e| panic!("{} {table}: {e}", world.name));
        out.extend(rows.to_values());
    }
    out
}

fn run(db: &Database, q: &str, p: &[(&str, Value)]) -> Result<String, String> {
    match db.cypher(q, p) {
        Ok(r) => Ok(format!(
            "{:?} {:?} {:?}",
            r.counters,
            r.notices,
            r.to_values()
        )),
        Err(e) => Err(format!("{e}")),
    }
}

fn one_world(world: &World, seed: u64, cases: usize) -> (usize, usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    let pair = pair(world, seed);
    let mut next = 1000i64;
    let (mut ok, mut failed) = (0, 0);
    for case in 0..cases {
        if !world.changes.is_empty() && rng.below(if world.merging { 25 } else { 12 }) == 0 {
            let change = *rng.pick(world.changes);
            // on the other connection, between two calls; a change that does not fit the state is
            // refused the same way on both
            // a temporary object belongs to the connection that makes it: the one that writes
            let temp = change.to_ascii_uppercase().contains("TEMP");
            failpoints::set_direct(true);
            let a = if temp {
                &pair.direct
            } else {
                &pair.other_direct
            };
            let a = a.execute_batch(change).map_err(|e| e.to_string());
            failpoints::set_direct(false);
            let b = if temp { &pair.steps } else { &pair.other_steps };
            let b = b.execute_batch(change).map_err(|e| e.to_string());
            assert_eq!(a, b, "{} change {change}", world.name);
        }
        let in_block = rng.below(4) == 0;
        let rollback = rng.below(3) == 0;
        let batch = rng.below(3) != 0;
        let mut statements: Vec<(String, Vec<(&str, Value)>)> = Vec::new();
        for _ in 0..if in_block { 1 + rng.below(3) } else { 1 } {
            if batch && !world.unwind.is_empty() {
                let q = *rng.pick(world.unwind);
                let n = if rng.below(6) == 0 {
                    0
                } else {
                    1 + rng.below(6)
                };
                let rows: Vec<Value> = (0..n)
                    .map(|_| {
                        let mut m = BTreeMap::new();
                        for k in world.keys {
                            if *k == "id" || rng.below(25) != 0 {
                                m.insert((*k).to_owned(), key_value(&mut rng, k, &mut next, world));
                            }
                        }
                        if rng.below(30) == 0 {
                            Value::Integer(1)
                        } else {
                            Value::Map(m)
                        }
                    })
                    .collect();
                // half of the lists of a merging world hold no key twice, so that they can run
                let rows = if world.merging && rng.below(2) == 0 {
                    let mut seen = std::collections::BTreeSet::new();
                    rows.into_iter()
                        .map(|row| match row {
                            Value::Map(mut m) => {
                                for k in ["id", "s"] {
                                    let Some(v) = m.get(k).cloned() else { continue };
                                    let tag = format!("{v:?}").to_lowercase();
                                    if !seen.insert((k, tag)) {
                                        next += 1;
                                        let fresh = if k == "id" {
                                            Value::Integer(next)
                                        } else {
                                            Value::Text(format!("fresh{next}"))
                                        };
                                        m.insert(k.to_owned(), fresh);
                                    }
                                }
                                Value::Map(m)
                            }
                            other => other,
                        })
                        .collect()
                } else {
                    rows
                };
                statements.push((
                    q.to_owned(),
                    vec![("rows", Value::List(rows)), ("s", scalar(&mut rng, 2, 14))],
                ));
            } else {
                let q = *rng.pick(world.single);
                let mut p = Vec::new();
                for (name, key) in [("id", "id"), ("a", "a"), ("b", "b"), ("s", "s"), ("x", "x")] {
                    if q.contains(&format!("${name}")) {
                        let k = if name == "a" && world.name == "composite key and affinity" {
                            "a"
                        } else {
                            key
                        };
                        p.push((name, key_value(&mut rng, k, &mut next, world)));
                    }
                }
                statements.push((q.to_owned(), p));
            }
        }
        let mut results = Vec::new();
        for (direct, db) in [(true, &pair.direct), (false, &pair.steps)] {
            failpoints::set_direct(direct);
            let mut out = Vec::new();
            if in_block {
                let t = db.begin().unwrap();
                for (q, p) in &statements {
                    let r = match t.cypher(q, p) {
                        Ok(r) => Ok(format!(
                            "{:?} {:?} {:?}",
                            r.counters,
                            r.notices,
                            r.to_values()
                        )),
                        Err(e) => Err(format!("{e}")),
                    };
                    out.push(r);
                }
                // a block that a statement failed in is rolled back whole by the caller
                let end = if out.iter().any(Result::is_err) || rollback {
                    t.rollback()
                } else {
                    t.commit()
                };
                out.push(Ok(format!(
                    "end {}",
                    end.map_err(|e| e.to_string()).err().unwrap_or_default()
                )));
            } else {
                for (q, p) in &statements {
                    out.push(run(db, q, p));
                }
            }
            results.push(out);
        }
        failpoints::set_direct(false);
        assert_eq!(
            results[0], results[1],
            "{} case {case}: {statements:?}",
            world.name
        );
        let (da, db_) = (dump(&pair.direct, world), dump(&pair.steps, world));
        if da != db_ {
            let diff: Vec<_> = da
                .iter()
                .zip(&db_)
                .filter(|(x, y)| x != y)
                .take(3)
                .collect();
            panic!(
                "{} case {case}: {} rows against {}, first differing {diff:?}: {statements:?}",
                world.name,
                da.len(),
                db_.len()
            );
        }
        for r in &results[0] {
            if r.is_ok() {
                ok += 1
            } else {
                failed += 1
            }
            if let (Err(e), true) = (r, std::env::var("HIST").is_ok()) {
                eprintln!(
                    "HIST {} :: {}",
                    world.name,
                    e.chars().take(110).collect::<String>()
                );
            }
        }
    }
    (ok, failed)
}

#[test]
fn direct_and_steps_agree_on_random_statements() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (mut ok, mut failed) = (0, 0);
    let many = many_referring();
    for (i, world) in WORLDS.iter().chain(std::iter::once(&many)).enumerate() {
        let before = failpoints::direct_runs();
        let (mut o_w, mut f_w) = (0, 0);
        for seed in 0..4 {
            let (o, f) = one_world(world, 1 + seed + 100 * i as u64, 400);
            ok += o;
            failed += f;
            o_w += o;
            f_w += f;
        }
        let ran = failpoints::direct_runs() - before;
        eprintln!("{}: {o_w} ran, {f_w} failed, {ran} direct", world.name);
        // a merging world must run direct often enough for the comparison to mean something
        if world.merging {
            assert!(ran > 150, "{}: only {ran} direct runs", world.name);
        }
    }
    eprintln!("direct vs steps: {ok} statements ran, {failed} failed the same way on both");
    let ran = failpoints::direct_runs();
    eprintln!("the direct insert ran {ran} statements");
    assert!(
        ok > 1000 && failed > 100 && ran > 500,
        "{ok} {failed} {ran}"
    );
}

fn small(path_tag: &str) -> (Database, Database, PathBuf) {
    let p = std::env::temp_dir().join(format!(
        "humemdb-direct-{}-{path_tag}.db",
        std::process::id()
    ));
    for s in ["", "-wal", "-shm"] {
        let mut q = p.clone().into_os_string();
        q.push(s);
        let _ = std::fs::remove_file(q);
    }
    let a = Database::open(&p).unwrap();
    a.execute_batch("CREATE TABLE M(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT)")
        .unwrap();
    let b = Database::open(&p).unwrap();
    (a, b, p)
}

fn rows(list: &[(i64, Value)]) -> Value {
    Value::List(
        list.iter()
            .map(|(id, a)| {
                Value::Map(BTreeMap::from([
                    ("id".to_owned(), Value::Integer(*id)),
                    ("a".to_owned(), a.clone()),
                ]))
            })
            .collect(),
    )
}

const BATCH: &str = "UNWIND $rows AS r CREATE (:M {id: r.id, a: r.a})";

#[test]
fn a_bad_row_in_a_batch_leaves_nothing_and_gives_the_error_of_the_steps() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (db, _other, _p) = small("bad-row");
    let bad = [
        // the third row has the key of the first: a duplicate inside the batch
        rows(&[(1, 1.into()), (2, 2.into()), (1, 3.into())]),
        // the fourth row has a text where the column stores integers
        rows(&[(1, 1.into()), (2, 2.into()), (3, 3.into()), (4, "x".into())]),
        // a value beyond what an integer column keeps unchanged is a real
        rows(&[(1, 1.into()), (2, Value::Real(2.0))]),
    ];
    for list in bad {
        let mut errors = Vec::new();
        for direct in [true, false] {
            failpoints::set_direct(direct);
            let ran = failpoints::direct_runs();
            errors.push(
                db.cypher(BATCH, &[("rows", list.clone())])
                    .unwrap_err()
                    .to_string(),
            );
            assert_eq!(
                failpoints::direct_runs(),
                ran,
                "a failing batch is not a direct run"
            );
            let n = db.query("SELECT count(*) FROM m", &[]).unwrap().to_values();
            assert_eq!(n, vec![vec![Value::Integer(0)]], "nothing is left behind");
        }
        assert_eq!(errors[0], errors[1]);
    }
    failpoints::set_direct(true);
    let ran = failpoints::direct_runs();
    let good = rows(&[(1, 1.into()), (2, 2.into()), (3, 3.into())]);
    let out = db.cypher(BATCH, &[("rows", good)]).unwrap();
    assert_eq!(
        failpoints::direct_runs(),
        ran + 1,
        "a good batch is a direct run"
    );
    assert_eq!(out.counters.unwrap().nodes_created, 3);
    failpoints::set_direct(false);
}

#[test]
fn a_trigger_or_a_schema_change_of_another_connection_is_seen_by_the_next_call() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (db, other, _p) = small("trigger");
    failpoints::set_direct(true);
    let one = |id: i64| {
        db.cypher("CREATE (:M {id: $id, a: 1})", &[("id", Value::Integer(id))])
            .map(|_| ())
    };
    let ran = failpoints::direct_runs();
    one(1).unwrap();
    assert_eq!(failpoints::direct_runs(), ran + 1);
    // another connection adds a trigger that changes the row: the next call is not direct, and
    // the trigger's work is there (and the read-back refuses, as it does without the direct path)
    other
        .execute_batch(
            "CREATE TRIGGER mt AFTER INSERT ON m BEGIN UPDATE m SET a = 5 WHERE id = new.id; END",
        )
        .unwrap();
    let ran = failpoints::direct_runs();
    let first = one(2).map_err(|e| e.to_string());
    assert_eq!(
        failpoints::direct_runs(),
        ran,
        "a table with a trigger takes the steps"
    );
    failpoints::set_direct(false);
    let again = one(3).map_err(|e| e.to_string());
    assert_eq!(first.is_err(), again.is_err());
    // the trigger goes, and the direct insert is back
    other.execute_batch("DROP TRIGGER mt").unwrap();
    failpoints::set_direct(true);
    let ran = failpoints::direct_runs();
    one(10).unwrap();
    assert_eq!(failpoints::direct_runs(), ran + 1);
    // a temporary trigger of the connection that writes: the steps, and the same rows
    failpoints::set_direct(true);
    db.execute_batch(
        "CREATE TEMP TRIGGER tt AFTER INSERT ON main.m BEGIN UPDATE m SET s = 't' WHERE id = new.id AND s IS NOT 't'; END",
    )
    .unwrap();
    let ran = failpoints::direct_runs();
    one(12).unwrap();
    assert_eq!(
        failpoints::direct_runs(),
        ran,
        "a temporary trigger takes the steps"
    );
    assert_eq!(
        db.query("SELECT s FROM m WHERE id = 12", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::Text("t".into())]]
    );
    db.execute_batch("DROP TRIGGER temp.tt").unwrap();
    // a column is added by another connection: the program is compiled again, and still agrees
    other
        .execute_batch("ALTER TABLE m ADD COLUMN extra TEXT DEFAULT 'd'")
        .unwrap();
    one(11).unwrap();
    let t = db
        .query("SELECT extra FROM m WHERE id = 11", &[])
        .unwrap()
        .to_values();
    assert_eq!(t, vec![vec![Value::Text("d".into())]]);
    failpoints::set_direct(false);
}

#[test]
fn a_set_keeps_its_item_boundaries_and_leaves_what_a_foreign_key_references_to_the_steps() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE K(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, code TEXT UNIQUE, CHECK (a = b)); \
         CREATE TABLE kid(id INTEGER PRIMARY KEY, c TEXT REFERENCES K(code) ON UPDATE CASCADE); \
         INSERT INTO K VALUES (1, 1, 1, 'x'); INSERT INTO kid VALUES (1, 'x')",
    )
    .unwrap();
    for q in [
        "MATCH (n:K {id: 1}) SET n.a = 2, n.b = 2",
        "MERGE (n:K {id: 1}) SET n.a = 3, n.b = 3",
        "MATCH (n:K {id: 1}) SET n.code = 'y'",
    ] {
        let mut out = Vec::new();
        for direct in [true, false] {
            failpoints::set_direct(direct);
            out.push(
                db.cypher(q, &[])
                    .map(|r| format!("{:?}", r.counters))
                    .map_err(|e| e.to_string()),
            );
        }
        failpoints::set_direct(false);
        assert_eq!(out[0], out[1], "{q}");
        // the steps refuse each of them, so the direct path must not run them
        assert!(out[0].is_err(), "{q}: {out:?}");
    }
    let rows = db
        .query(
            "SELECT a, b, code FROM k UNION ALL SELECT id, 0, c FROM kid",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][2], Value::Text("x".into()));
}

fn quoted_row(entries: &[(&str, Option<Value>)]) -> Value {
    Value::Map(
        entries
            .iter()
            .filter_map(|(k, v)| v.clone().map(|v| ((*k).to_owned(), v)))
            .collect(),
    )
}

#[test]
fn keys_of_list_rows_that_need_quoting_read_the_same_on_both_paths() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (steps, _o1, _p1) = small("quoting-steps");
    let (direct, _o2, _p2) = small("quoting-direct");
    let seed = "INSERT INTO m VALUES (1, 10, 0.5, 'x'), (2, 20, 0.5, 'y'), (7, 70, 0.5, 'z')";
    steps.execute_batch(seed).unwrap();
    direct.execute_batch(seed).unwrap();
    let int = |i: i64| Some(Value::Integer(i));
    let lists = [
        // every row has the keys
        vec![
            quoted_row(&[("a\"b", int(7)), ("a b", int(1)), ("", int(2))]),
            quoted_row(&[("a\"b", int(8)), ("a b", int(2)), ("", int(3))]),
        ],
        // a key that is missing in the second row, a null in the third
        vec![
            quoted_row(&[("a\"b", int(1)), ("a b", int(5)), ("", int(5))]),
            quoted_row(&[("a\"b", int(2)), ("", int(6))]),
            quoted_row(&[("a\"b", Some(Value::Null)), ("a b", int(6)), ("", int(7))]),
        ],
        // a key that no row has
        vec![quoted_row(&[("a b", int(1))])],
        // a key with a quote written two ways, and one with a dot
        vec![quoted_row(&[
            ("a\"b", int(7)),
            ("a.b", int(3)),
            ("a b", int(9)),
        ])],
    ];
    let statements = [
        "UNWIND $rows AS r MERGE (n:M {id: r['a\"b']}) SET n.a = r.`a b`",
        "UNWIND $rows AS r MERGE (n:M {id: r['']}) SET n.a = r['a b']",
        "UNWIND $rows AS r MATCH (n:M {id: r['a\"b']}) SET n.a = r.`a b`, n.s = 'q'",
        "UNWIND $rows AS r MATCH (n:M {id: r.`a b`}) SET n.a = r['']",
        "UNWIND $rows AS r CREATE (:M {id: r['a.b'], a: r.`a b`})",
        "UNWIND $rows AS r MERGE (n:M {id: r['a\"b']}) ON CREATE SET n.s = 'new' ON MATCH SET n.s = 'old'",
    ];
    let mut direct_ran = 0;
    for q in statements {
        for list in &lists {
            let mut out = Vec::new();
            for (on, db) in [(true, &direct), (false, &steps)] {
                failpoints::set_direct(on);
                let before = failpoints::direct_runs();
                let r = db
                    .cypher(q, &[("rows", Value::List(list.clone()))])
                    .map(|r| format!("{:?} {:?}", r.counters, r.notices))
                    .map_err(|e| e.to_string());
                if on {
                    direct_ran += failpoints::direct_runs() - before;
                }
                let rows = db
                    .query(
                        "SELECT typeof(id), id, typeof(a), a, s FROM m ORDER BY id",
                        &[],
                    )
                    .unwrap()
                    .to_values();
                out.push(format!("{r:?} {rows:?}"));
            }
            failpoints::set_direct(false);
            assert_eq!(out[0], out[1], "{q} over {list:?}");
        }
    }
    assert!(direct_ran > 0, "none of the statements ran direct");
}

#[test]
fn a_set_after_a_merge_of_a_list_waits_for_the_whole_merge_where_a_unique_column_is_set() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let mut seen = Vec::new();
    for direct in [true, false] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE U(id INTEGER PRIMARY KEY, a INTEGER UNIQUE DEFAULT 10); \
             INSERT INTO U VALUES (1, 10)",
        )
        .unwrap();
        failpoints::set_direct(direct);
        let before = failpoints::direct_runs();
        let r = db
            .cypher(
                "UNWIND $rows AS r MERGE (n:U {id: r.id}) SET n.a = r.a",
                &[(
                    "rows",
                    rows(&[(1, Value::Integer(20)), (2, Value::Integer(30))]),
                )],
            )
            .map(|r| format!("{:?}", r.counters))
            .map_err(|e| e.to_string());
        assert_eq!(
            failpoints::direct_runs(),
            before,
            "a list that sets a unique column"
        );
        failpoints::set_direct(false);
        let stored = db
            .query("SELECT id, a FROM u ORDER BY id", &[])
            .unwrap()
            .to_values();
        seen.push((r, stored));
    }
    assert_eq!(seen[0], seen[1]);
    assert!(
        seen[0].0.is_err(),
        "the steps refuse the insert of the default: {seen:?}"
    );
}

/// The steps SET (and ON MATCH SET) one held row after the other, items in order, held rows in
/// the order of the list: the direct path does the same, so a unique constraint sees the same
/// states. This compares them for lists that swap or free values, in list and reverse key order.
#[test]
fn a_set_or_on_match_set_of_a_list_meets_a_unique_constraint_in_the_order_of_the_steps() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let row = |id: i64, a: i64, b: i64| {
        Value::Map(BTreeMap::from([
            ("id".to_owned(), Value::Integer(id)),
            ("a".to_owned(), Value::Integer(a)),
            ("b".to_owned(), Value::Integer(b)),
        ]))
    };
    let lists = [
        vec![row(1, 2, 2), row(2, 1, 1)],
        vec![row(2, 1, 1), row(1, 2, 2)],
        vec![row(1, 2, 1), row(2, 1, 2), row(3, 3, 3)],
        vec![row(3, 4, 4), row(2, 3, 3), row(1, 2, 2)],
        vec![row(1, 4, 4), row(2, 1, 1), row(3, 2, 2)],
        vec![row(3, 2, 2), row(2, 1, 1), row(1, 4, 4)],
        vec![row(1, 2, 1), row(2, 2, 2)],
    ];
    let queries = [
        "UNWIND $rows AS r MATCH (n:V {id: r.id}) SET n.a = r.a, n.b = r.b",
        "UNWIND $rows AS r MATCH (n:V {id: r.id}) SET n.b = r.b, n.a = r.a",
        "UNWIND $rows AS r MERGE (n:V {id: r.id}) ON MATCH SET n.a = r.a, n.b = r.b",
        "UNWIND $rows AS r MERGE (n:V {id: r.id}) ON MATCH SET n.a = r.a ON CREATE SET n.a = 0",
        "UNWIND $rows AS r MATCH (n:V {id: r.id}) SET n.a = r.a",
    ];
    let mut direct_total = 0;
    for unique in ["UNIQUE (a, b)", "UNIQUE (a)", "UNIQUE (b)"] {
        for q in queries {
            for list in &lists {
                let mut seen = Vec::new();
                for direct in [true, false] {
                    let db = Database::open_in_memory().unwrap();
                    db.execute_batch(&format!(
                        "CREATE TABLE V(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, {unique}); \
                         INSERT INTO V VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)"
                    ))
                    .unwrap();
                    failpoints::set_direct(direct);
                    let before = failpoints::direct_runs();
                    let r = db
                        .cypher(q, &[("rows", Value::List(list.clone()))])
                        .map(|r| format!("{:?}", r.counters))
                        .map_err(|e| e.to_string());
                    if direct {
                        direct_total += failpoints::direct_runs() - before;
                    }
                    failpoints::set_direct(false);
                    let stored = db
                        .query("SELECT id, a, b FROM v ORDER BY id", &[])
                        .unwrap()
                        .to_values();
                    seen.push((r, stored));
                }
                assert_eq!(seen[0], seen[1], "{unique} {q} {list:?}");
            }
        }
    }
    assert!(
        direct_total > 20,
        "the direct path ran {direct_total} times"
    );
}

#[test]
fn mixed_reference_keeps_direct_batches_only_for_an_empty_edge_table() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    // `fact` has no foreign keys, so the tables alone give no relationship
    let (db, path) = open_given(
        "mixed-reference",
        "CREATE TABLE entity(id TEXT PRIMARY KEY NOT NULL);
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER);
         CREATE INDEX fact_src ON fact(src);
         CREATE INDEX fact_dst ON fact(dst);",
        Given {
            nodes: &[("entity", "Entity", "id")],
            edges: &[Edge {
                table: "fact",
                label: "FACT",
                key: "id",
                from: ("src", "entity", "id"),
                to: ("dst", "entity", "id"),
            }],
        },
    );
    for (keys, direct) in [(["1", "2"], true), (["3", "4"], false)] {
        let rows = keys.map(|s| quoted_row(&[("id", Some(s.into()))]));
        failpoints::set_direct(true);
        let before = failpoints::direct_runs();
        let result = db.cypher(
            "UNWIND $rows AS r CREATE (:Entity {id: r.id})",
            &[("rows", Value::List(rows.to_vec()))],
        );
        let used = failpoints::direct_runs() > before;
        failpoints::set_direct(false);
        result.unwrap();
        assert_eq!(used, direct);
        if direct {
            db.execute_batch("INSERT INTO fact VALUES (1,1,2)").unwrap();
        }
    }
    drop(db);
    let _ = std::fs::remove_file(path);
}

/// The keys of a batch are handed to the check of the referring tables as JSON: a text key with a
/// zero byte, a quote, or a character outside of ASCII that a dangling row already names must be
/// refused as the steps refuse it.
#[test]
fn a_batch_of_text_keys_that_json_escapes_finds_the_rows_that_name_them() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    for key in ["a\0b", "\0", "a\"b", "a\\b", "\u{1}", "é\u{1F600}", ""] {
        for q in [
            "UNWIND $rows AS r CREATE (:P {t: r.t})",
            "UNWIND $rows AS r MERGE (n:P {t: r.t})",
        ] {
            let mut seen = Vec::new();
            for direct in [true, false] {
                let db = Database::open_in_memory().unwrap();
                db.execute_batch(
                    "CREATE TABLE P(t TEXT PRIMARY KEY NOT NULL); \
                     CREATE TABLE C(id INTEGER PRIMARY KEY, pt TEXT REFERENCES P(t)); \
                     CREATE INDEX c_pt ON C(pt)",
                )
                .unwrap();
                db.execute("PRAGMA foreign_keys = OFF", &[]).unwrap();
                db.execute(
                    "INSERT INTO c(id, pt) VALUES (1, ?1)",
                    &[Value::Text(key.to_owned())],
                )
                .unwrap();
                db.execute("PRAGMA foreign_keys = ON", &[]).unwrap();
                let rows = ["other", key]
                    .map(|t| {
                        Value::Map(BTreeMap::from([(
                            "t".to_owned(),
                            Value::Text(t.to_owned()),
                        )]))
                    })
                    .to_vec();
                failpoints::set_direct(direct);
                let r = db
                    .cypher(q, &[("rows", Value::List(rows))])
                    .map(|r| format!("{:?}", r.counters))
                    .map_err(|e| e.to_string());
                failpoints::set_direct(false);
                let stored = db
                    .query("SELECT hex(t) FROM p ORDER BY t", &[])
                    .unwrap()
                    .to_values();
                seen.push((r, stored));
            }
            assert_eq!(seen[0], seen[1], "{q} with the key {key:?}");
        }
    }
}

#[test]
fn a_delete_by_key_is_direct_only_where_no_relationship_is_attached() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let seed = "CREATE TABLE P(id INTEGER PRIMARY KEY, v INTEGER); \
                CREATE TABLE CH(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES P(id)); \
                CREATE TABLE U(id INTEGER PRIMARY KEY, t TEXT UNIQUE); \
                CREATE TABLE R(id INTEGER PRIMARY KEY, ut TEXT REFERENCES U(t)); \
                INSERT INTO p VALUES (1, 1), (2, 2), (3, 3), (4, 4); \
                INSERT INTO ch VALUES (10, 1); \
                INSERT INTO u VALUES (1, 'x'), (2, 'y'); \
                INSERT INTO r VALUES (10, 'x')";
    let open = |tag: &str| {
        let p = std::env::temp_dir().join(format!(
            "humemdb-direct-{}-delete-{tag}.db",
            std::process::id()
        ));
        for s in ["", "-wal", "-shm"] {
            let mut q = p.clone().into_os_string();
            q.push(s);
            let _ = std::fs::remove_file(q);
        }
        let db = Database::open(&p).unwrap();
        db.execute_batch(seed).unwrap();
        (db, p)
    };
    let (direct, p1) = open("d");
    let (steps, p2) = open("s");
    let list = |ids: &[i64]| {
        Value::List(
            ids.iter()
                .map(|i| Value::Map(BTreeMap::from([("id".to_owned(), Value::Integer(*i))])))
                .collect(),
        )
    };
    let one = |id: Value| vec![("id", id)];
    type Case<'a> = (&'a str, Vec<(&'a str, Value)>, bool);
    let cases: Vec<Case<'_>> = vec![
        // found and alone: direct
        ("MATCH (n:P {id: $id}) DELETE n", one(2.into()), true),
        ("MATCH (n:P {id: $id}) DETACH DELETE n", one(3.into()), true),
        // no row has the key: direct, and nothing is counted
        ("MATCH (n:P {id: $id}) DELETE n", one(99.into()), true),
        // a relationship is attached: the refusal, and DETACH DELETE, are the steps'
        ("MATCH (n:P {id: $id}) DELETE n", one(1.into()), false),
        (
            "MATCH (n:P {id: $id}) DETACH DELETE n",
            one(1.into()),
            false,
        ),
        // a row refers to a unique column that is not the key
        ("MATCH (n:U {id: $id}) DELETE n", one(1.into()), false),
        ("MATCH (n:U {id: $id}) DELETE n", one(2.into()), true),
        // the row holds a foreign key relationship of its own
        ("MATCH (n:CH {id: $id}) DELETE n", one(10.into()), false),
        // null, another type, and a key that the list holds twice
        ("MATCH (n:P {id: $id}) DELETE n", one(Value::Null), false),
        ("MATCH (n:P {id: $id}) DELETE n", one("x".into()), false),
        (
            "UNWIND $rows AS r MATCH (n:P {id: r.id}) DELETE n",
            vec![("rows", list(&[4, 4]))],
            false,
        ),
        (
            "UNWIND $rows AS r MATCH (n:P {id: r.id}) DELETE n",
            vec![("rows", list(&[4, 5]))],
            true,
        ),
    ];
    for (q, params, expect_direct) in cases {
        failpoints::set_direct(true);
        let before = failpoints::direct_runs();
        let a = run(&direct, q, &params);
        let ran = failpoints::direct_runs() - before;
        failpoints::set_direct(false);
        let b = run(&steps, q, &params);
        assert_eq!(a, b, "{q} {params:?}");
        assert_eq!(ran, u64::from(expect_direct), "{q} {params:?}: {a:?}");
    }
    let dump = |db: &Database| {
        db.query("SELECT id, v FROM p ORDER BY id", &[])
            .unwrap()
            .to_values()
    };
    assert_eq!(dump(&direct), dump(&steps));
    drop((direct, steps));
    for p in [p1, p2] {
        for s in ["", "-wal", "-shm"] {
            let mut q = p.clone().into_os_string();
            q.push(s);
            let _ = std::fs::remove_file(q);
        }
    }
}

#[test]
fn relationships_between_nodes_found_by_key_keep_their_meaning_on_the_direct_path() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let path = std::env::temp_dir().join(format!("humemdb-relate-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE P(id INTEGER PRIMARY KEY); \
         CREATE TABLE K(a INTEGER REFERENCES P(id), b INTEGER REFERENCES P(id), w INTEGER, PRIMARY KEY(a, b)); \
         INSERT INTO P VALUES (1), (2), (3)",
    )
    .unwrap();
    let pairs = |list: &[(i64, i64)]| {
        Value::List(
            list.iter()
                .map(|&(i, j)| {
                    Value::Map(BTreeMap::from([
                        ("i".to_owned(), Value::Integer(i)),
                        ("j".to_owned(), Value::Integer(j)),
                    ]))
                })
                .collect(),
        )
    };
    let count = || db.query("SELECT count(*) FROM k", &[]).unwrap().to_values()[0][0].clone();
    failpoints::set_direct(true);
    let before = failpoints::direct_runs();
    let q = "UNWIND $rows AS r MATCH (a:P {id: r.i}), (b:P {id: r.j}) ";
    // the same pair twice in one list is one relationship; a node that is not there gives nothing
    let r = db
        .cypher(
            &format!("{q}MERGE (a)-[:K]->(b)"),
            &[("rows", pairs(&[(1, 2), (1, 2), (1, 9), (2, 3)]))],
        )
        .unwrap();
    assert_eq!(r.counters.unwrap().relationships_created, 2);
    assert_eq!(count(), Value::Integer(2));
    let r = db
        .cypher(
            "MATCH (a:P {id: $i}), (b:P {id: $j}) CREATE (a)-[:K {w: 7}]->(b)",
            &[("i", Value::Integer(9)), ("j", Value::Integer(1))],
        )
        .unwrap();
    assert_eq!(r.counters.unwrap().relationships_created, 0);
    let r = db
        .cypher(
            &format!("{q}CREATE (a)-[:K {{w: 5}}]->(b)"),
            &[("rows", pairs(&[(3, 1), (3, 2)]))],
        )
        .unwrap();
    let c = r.counters.unwrap();
    assert_eq!((c.relationships_created, c.properties_set), (2, 2));
    assert_eq!(failpoints::direct_runs() - before, 3);
    // a row that fails leaves nothing of the statement
    assert!(
        db.cypher(
            &format!("{q}CREATE (a)-[:K]->(b)"),
            &[("rows", pairs(&[(2, 1), (1, 2)]))],
        )
        .is_err()
    );
    assert_eq!(count(), Value::Integer(4));
    failpoints::set_direct(false);
    drop(db);
    let _ = std::fs::remove_file(path);
}

/// `k` from `p` to `p`, with the columns `a` and `b` and the key `id`.
const K_BY_ID: Edge = Edge {
    table: "k",
    label: "K",
    key: "id",
    from: ("a", "p", "id"),
    to: ("b", "p", "id"),
};

/// Bytes under a key of a row arrive in a relationship as they are, on the
/// direct path and on the steps.
#[test]
fn bytes_of_a_row_are_written_to_a_relationship_as_they_are_on_both_paths() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    for direct in [true, false] {
        let (db, path) = open_given(
            &format!("bytes-{direct}"),
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(id INTEGER PRIMARY KEY, a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), h BLOB)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[K_BY_ID],
            },
        );
        let rows = |i: i64, j: i64| {
            Value::List(vec![Value::Map(BTreeMap::from([
                ("i".to_owned(), Value::Integer(i)),
                ("j".to_owned(), Value::Integer(j)),
                ("h".to_owned(), Value::Blob(vec![0, 1, 254])),
            ]))])
        };
        failpoints::set_direct(direct);
        let q = "UNWIND $rows AS r MATCH (x:P {id: r.i}), (y:P {id: r.j}) ";
        let create = db.cypher(
            &format!("{q}CREATE (x)-[:K {{h: r.h}}]->(y)"),
            &[("rows", rows(1, 2))],
        );
        let merge = db.cypher(
            &format!("{q}MERGE (x)-[e:K]->(y) ON CREATE SET e.h = r.h"),
            &[("rows", rows(2, 1))],
        );
        // here the bytes are compared, which the text of a row cannot carry
        let compared = db.cypher(
            &format!("{q}MERGE (x)-[:K {{h: r.h}}]->(y)"),
            &[("rows", rows(1, 1))],
        );
        failpoints::set_direct(false);
        create.unwrap();
        merge.unwrap();
        assert!(compared.unwrap_err().to_string().contains("read.params"));
        let held = db
            .query("SELECT a, typeof(h), hex(h) FROM k ORDER BY a", &[])
            .unwrap()
            .to_values();
        let row = |a: i64| {
            vec![
                Value::Integer(a),
                Value::Text("blob".to_owned()),
                Value::Text("0001FE".to_owned()),
            ]
        };
        assert_eq!(held, [row(1), row(2)], "direct {direct}");
        drop(db);
        let _ = std::fs::remove_file(path);
    }
}

/// What the direct path of a relationship must hand to the steps: each statement is refused, and
/// leaves nothing.
#[test]
fn relationships_that_the_steps_refuse_are_refused_on_the_direct_path_too() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let list = |rows: &[(i64, Value, &str)]| {
        Value::List(
            rows.iter()
                .map(|(i, w, s)| {
                    Value::Map(BTreeMap::from([
                        ("i".to_owned(), Value::Integer(*i)),
                        ("w".to_owned(), w.clone()),
                        ("s".to_owned(), Value::Text((*s).to_owned())),
                    ]))
                })
                .collect(),
        )
    };
    // (name, schema and rows, mapping, statement, parameters)
    let cases = [
        (
            "one-and-one-point-zero",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(id INTEGER PRIMARY KEY, a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), w, s TEXT)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[K_BY_ID],
            },
            "UNWIND $rows AS r MATCH (x:P {id: r.i}), (y:P {id: 2}) MERGE (x)-[e:K {w: r.w}]->(y) ON CREATE SET e.s = r.s",
            vec![(
                "rows",
                list(&[(1, Value::Integer(1), "x"), (1, Value::Real(1.0), "y")]),
            )],
        ),
        (
            "a-huge-integer-and-its-real",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(id INTEGER PRIMARY KEY, a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), w)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[K_BY_ID],
            },
            "UNWIND $rows AS r MATCH (x:P {id: r.i}), (y:P {id: 2}) MERGE (x)-[:K {w: r.w}]->(y)",
            vec![(
                "rows",
                list(&[
                    (1, Value::Integer(9_223_000_000_000_000_000), "x"),
                    (1, Value::Real(9.223e18), "x"),
                ]),
            )],
        ),
        (
            "the-smallest-integer-and-its-real",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(id INTEGER PRIMARY KEY, a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), w)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[K_BY_ID],
            },
            "UNWIND $rows AS r MATCH (x:P {id: r.i}), (y:P {id: 2}) MERGE (x)-[:K {w: r.w}]->(y)",
            vec![(
                "rows",
                list(&[
                    (1, Value::Integer(i64::MIN), "x"),
                    (1, Value::Real(i64::MIN as f64), "x"),
                ]),
            )],
        ),
        (
            "one-and-one-point-zero-in-the-pattern",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(id INTEGER PRIMARY KEY, a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), w, s TEXT)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[K_BY_ID],
            },
            "UNWIND $rows AS r MATCH (x:P {id: r.i}), (y:P {id: 2}) MERGE (x)-[:K {w: r.w}]->(y)",
            vec![(
                "rows",
                list(&[(1, Value::Integer(1), "x"), (1, Value::Real(1.0), "x")]),
            )],
        ),
        (
            "a-null-key-elsewhere",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(uid TEXT PRIMARY KEY, a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id)); \
             INSERT INTO k VALUES (NULL, 2, 1)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[Edge {
                    table: "k",
                    label: "K",
                    key: "uid",
                    from: ("a", "p", "id"),
                    to: ("b", "p", "id"),
                }],
            },
            "MATCH (x:P {id: 1}), (y:P {id: 2}) MERGE (x)-[:K {uid: $s}]->(y)",
            vec![("s", Value::Text("u1".to_owned()))],
        ),
        (
            "null-in-the-key",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); \
             CREATE TABLE k(a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), seq INTEGER, PRIMARY KEY(a, b, seq)); \
             INSERT INTO k VALUES (1, 2, NULL)",
            Given {
                nodes: &[("p", "P", "id")],
                edges: &[Edge {
                    table: "k",
                    label: "K",
                    key: "a,b,seq",
                    from: ("a", "p", "id"),
                    to: ("b", "p", "id"),
                }],
            },
            "MATCH (x:P {id: 1}), (y:P {id: 2}) MERGE (x)-[e:K]->(y) ON CREATE SET e.seq = $s",
            vec![("s", Value::Integer(3))],
        ),
        (
            "index-under-another-collation",
            "CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1); \
             CREATE TABLE m(t TEXT COLLATE NOCASE NOT NULL); CREATE UNIQUE INDEX m_t ON m(t COLLATE BINARY); \
             INSERT INTO m VALUES ('abc'), ('ABC'); \
             CREATE TABLE l(id INTEGER PRIMARY KEY, p INTEGER, m TEXT)",
            Given {
                nodes: &[("p", "P", "id"), ("m", "M", "t")],
                edges: &[Edge {
                    table: "l",
                    label: "L",
                    key: "id",
                    from: ("p", "p", "id"),
                    to: ("m", "m", "t"),
                }],
            },
            "MATCH (x:P {id: 1}), (y:M {t: 'abc'}) CREATE (x)-[:L]->(y)",
            vec![],
        ),
    ];
    for (name, schema, g, statement, params) in cases {
        let (db, path) = open_given(name, schema, g);
        let edge = if name == "index-under-another-collation" {
            "l"
        } else {
            "k"
        };
        let rows = || {
            db.query(&format!("SELECT * FROM {edge}"), &[])
                .unwrap()
                .to_values()
        };
        let before = rows();
        failpoints::set_direct(false);
        let steps = run(&db, statement, &params);
        failpoints::set_direct(true);
        let direct = run(&db, statement, &params);
        failpoints::set_direct(false);
        assert!(steps.is_err(), "{name}: {steps:?}");
        assert_eq!(direct, steps, "{name}");
        assert_eq!(rows(), before, "{name}");
        drop(db);
        let _ = std::fs::remove_file(path);
    }
}

/// The shapes of #987 by hand: a node and its relationship in one statement, to a matched node or
/// a new one, give the answer, counters, error, and rows of the steps, and the cases that are
/// meant to run direct do.
#[test]
fn a_node_created_with_its_relationship_agrees_with_the_steps() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let row =
        |i: Value, t: Value| Value::Map(BTreeMap::from([("i".to_owned(), i), ("t".to_owned(), t)]));
    let int = Value::Integer;
    const SINGLE: &str =
        "MATCH (t:topic {id: $t}) CREATE (:memory {id: $i, text: $s})-[:about]->(t)";
    const TWO: &str = "CREATE (:memory {id: $i, text: $s})-[:about]->(:topic {id: $t, name: $s})";
    const BATCH: &str =
        "UNWIND $rows AS r MATCH (t:topic {id: r.t}) CREATE (:memory {id: r.i})-[:about]->(t)";
    const BOTH: &str = "UNWIND $rows AS r CREATE (:memory {id: r.i})-[:about]->(:topic {id: r.t})";
    const NEXT: &str = "MATCH (p:memory {id: $t}) CREATE (:memory {id: $i})-[:next]->(p)";
    const NEXTS: &str =
        "UNWIND $rows AS r MATCH (p:memory {id: r.t}) CREATE (:memory {id: r.i})-[:next]->(p)";
    let p = |i: Value, t: Value| vec![("i", i), ("t", t), ("s", Value::Text("x".into()))];
    let list = |rows: Vec<Value>| vec![("rows", Value::List(rows))];
    // (statement, parameters, whether it runs direct)
    type Case<'a> = (&'a str, Vec<(&'a str, Value)>, bool);
    let cases: Vec<Case<'_>> = vec![
        (SINGLE, p(int(1), int(1)), true),
        // a missing matched node, a duplicate key, a value of another type, a null
        (SINGLE, p(int(2), int(9)), false),
        (SINGLE, p(int(1), int(1)), false),
        (SINGLE, p(Value::Text("k".into()), int(1)), false),
        (SINGLE, p(int(3), Value::Real(1.0)), false),
        (SINGLE, p(Value::Null, int(1)), false),
        (TWO, p(int(40), int(40)), true),
        (TWO, p(int(41), int(1)), false),
        (
            BATCH,
            list(vec![row(int(10), int(1)), row(int(11), int(1))]),
            true,
        ),
        (
            BATCH,
            list(vec![row(int(12), int(1)), row(int(13), int(9))]),
            false,
        ),
        (
            BATCH,
            list(vec![row(int(14), int(1)), row(int(14), int(1))]),
            false,
        ),
        (BATCH, list(vec![]), false),
        (
            BOTH,
            list(vec![row(int(20), int(20)), row(int(21), int(21))]),
            true,
        ),
        (
            BOTH,
            list(vec![row(int(22), int(22)), row(int(23), int(22))]),
            false,
        ),
        // the matched node is in the table of the new one: it is read before anything is written
        (NEXT, p(int(30), int(1)), true),
        (NEXT, p(int(31), int(31)), false),
        (
            NEXTS,
            list(vec![row(int(32), int(1)), row(int(33), int(30))]),
            true,
        ),
        (
            NEXTS,
            list(vec![row(int(34), int(1)), row(int(35), int(34))]),
            false,
        ),
    ];
    let mut seen = Vec::new();
    for direct in [true, false] {
        failpoints::set_direct(direct);
        let db = Database::open_in_memory().unwrap();
        for q in [
            "CREATE NODE TABLE topic(id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE NODE TABLE memory(id INTEGER PRIMARY KEY, text TEXT)",
            "CREATE REL TABLE about(FROM memory TO topic)",
            "CREATE REL TABLE next(FROM memory TO memory)",
            "CREATE (:topic {id: 1})",
        ] {
            db.cypher(q, &[]).unwrap();
        }
        let mut out = Vec::new();
        for (q, params, runs) in &cases {
            let before = failpoints::direct_runs();
            let r = run(&db, q, params);
            if direct {
                assert_eq!(
                    failpoints::direct_runs() - before,
                    u64::from(*runs),
                    "{q} {params:?}: {r:?}"
                );
            }
            let rows: Vec<_> = [
                "SELECT * FROM topic ORDER BY id",
                "SELECT * FROM memory ORDER BY id",
                "SELECT * FROM about ORDER BY rowid",
                "SELECT * FROM next ORDER BY rowid",
            ]
            .iter()
            .map(|sql| db.query(sql, &[]).unwrap().to_values())
            .collect();
            out.push((r, rows));
        }
        seen.push(out);
    }
    failpoints::set_direct(false);
    for ((a, b), (q, params, _)) in seen[0].iter().zip(&seen[1]).zip(&cases) {
        assert_eq!(a, b, "{q} {params:?}");
    }
}
