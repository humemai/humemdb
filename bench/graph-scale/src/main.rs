//! Latency at scale of the graph storage designs on SQLite (humemdb#429, part of #430).
//!
//! Designs (docs/research/graph-storage-designs.md): `a` a table per label and per relationship
//! type (what HumemDB maps today), `b-*` generic tables `node`, `node_label`, `edge` with the
//! properties stored five ways, `c` typed tables behind a registry `_node`, `c2` typed node tables
//! behind `_node` with one `_edge` table and a property table per type.
//!
//! Subcommands:
//!   make <design> <nodes> <out.db>            deterministic fixture (not timed)
//!   run <db> <design> <nodes> <sql|hdb> <rep> <out.jsonl> [--k-scale F]
//!   make-growth <design> <types> <out.db>     the schema-growth fixture (many types)
//!   growth <db> <design> <types> <rep> <out.jsonl>
//! `run` takes a fresh copy of a fixture: it writes the file it opens. `hdb` is design `a` through
//! `humemdb::Database::cypher`; `sql` is hand-written SQL through rusqlite, which counts VM steps.

use humemdb::{CellRef, Database, Value};
use rusqlite::{
    Connection, StatementStatus, params_from_iter, types::Value as SV, types::ValueRef,
};
use std::fmt::Write as _;
use std::io::Write as _;
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error>>;

const LABELS: [&str; 5] = ["person", "session", "message", "fact", "tool"];
// (type, source label index, destination label index)
const TYPES: [(&str, usize, usize); 6] = [
    ("sent", 0, 2),
    ("in_session", 2, 1),
    ("mentions", 2, 3),
    ("uses", 1, 4),
    ("knows", 0, 0),
    ("supersedes", 3, 3),
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum D {
    A,
    BJson,
    BJsonb,
    BGenStored,
    BGenVirtual,
    BTyped,
    C,
    C2,
}

impl D {
    fn parse(s: &str) -> R<D> {
        Ok(match s {
            "a" => D::A,
            "b-json" => D::BJson,
            "b-jsonb" => D::BJsonb,
            "b-genstored" => D::BGenStored,
            "b-genvirtual" => D::BGenVirtual,
            "b-typed" => D::BTyped,
            "c" => D::C,
            "c2" => D::C2,
            _ => return Err(format!("unknown design {s}").into()),
        })
    }
    fn json_props(self) -> bool {
        matches!(self, D::BJson | D::BJsonb)
    }
    /// Node tables of their own, keyed by a per-table key behind the registry.
    fn registry(self) -> bool {
        matches!(self, D::C | D::C2)
    }
}

/// splitmix64 of (x, salt): the one source of every generated value.
fn mix(x: i64, salt: u64) -> u64 {
    let mut z = (x as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(salt.wrapping_mul(0xD1B5_4A32_D192_ED03));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Clone, Copy)]
struct Layout {
    cnt: [i64; 5],
    base: [i64; 5],
}

impl Layout {
    fn new(n: i64) -> Layout {
        let cnt = [n / 20, n / 20, n / 2, n * 3 / 10, n / 10];
        let mut base = [0; 5];
        for i in 1..5 {
            base[i] = base[i - 1] + cnt[i - 1];
        }
        Layout { cnt, base }
    }
    fn total(&self) -> i64 {
        self.cnt.iter().sum()
    }
    /// The global id of the `j`-th (0-based) node of label `li`.
    fn g(&self, li: usize, j: i64) -> i64 {
        self.base[li] + 1 + j
    }
    /// The 1-based key of a node in the table of its label (design C and C2).
    fn key(&self, li: usize, g: i64) -> i64 {
        g - self.base[li]
    }
}

struct NodeRow {
    g: i64,
    name: String,
    alias: String,
    kind: String,
    ts: i64,
    conf: f64,
    tags: String,
}

fn node_row(label: &str, g: i64) -> NodeRow {
    let t1 = mix(g, 8) % 20;
    let t2 = mix(g, 10) % 20;
    NodeRow {
        g,
        name: format!("{label}-{g}"),
        alias: format!("a{:012x}", mix(g, 9) & 0xffff_ffff_ffff),
        kind: format!("k{}", mix(g, 5) % 10),
        ts: 1_700_000_000 + (mix(g, 6) % 100_000_000) as i64,
        conf: (mix(g, 7) % 1000) as f64 / 1000.0,
        tags: format!("[\"t{t1}\",\"t{t2}\"]"),
    }
}

fn node_json(r: &NodeRow) -> String {
    format!(
        "{{\"name\":\"{}\",\"alias\":\"{}\",\"kind\":\"{}\",\"ts\":{},\"conf\":{},\"tags\":{}}}",
        r.name, r.alias, r.kind, r.ts, r.conf, r.tags
    )
}

/// Every relationship of type `t`, as (source g, destination g, weight, ts), in a fixed order.
fn edges(l: &Layout, t: usize, mut f: impl FnMut(i64, i64, f64, i64) -> R<()>) -> R<()> {
    let (name, sl, dl) = TYPES[t];
    let salt = 100 + t as u64;
    let w = |e: i64| (mix(e, salt) % 1000) as f64 / 1000.0;
    let ts = |e: i64| 1_700_000_000 + (mix(e, salt + 50) % 10_000_000) as i64;
    let (s, d) = (l.cnt[sl], l.cnt[dl]);
    let mut e = 0i64;
    let mut emit = |sj: i64, dj: i64, f: &mut dyn FnMut(i64, i64, f64, i64) -> R<()>| -> R<()> {
        e += 1;
        f(l.g(sl, sj), l.g(dl, dj), w(e), ts(e))
    };
    match name {
        "sent" | "in_session" => {
            // every message has one sender and one session
            let salt2 = if name == "sent" { 1 } else { 2 };
            let (from, to) = if name == "sent" { (0, 2) } else { (2, 1) };
            for m in 0..l.cnt[2] {
                let o = (mix(m, salt2) % l.cnt[if name == "sent" { 0 } else { 1 }] as u64) as i64;
                let _ = (from, to);
                if name == "sent" {
                    emit(o, m, &mut f)?;
                } else {
                    emit(m, o, &mut f)?;
                }
            }
        }
        "mentions" => {
            for m in 0..s {
                let f1 = (mix(m, 3) % d as u64) as i64;
                let f2 = (f1 + 1 + (mix(m, 4) % (d as u64 - 1)) as i64) % d;
                emit(m, f1, &mut f)?;
                emit(m, f2, &mut f)?;
            }
        }
        "uses" => {
            for x in 0..s {
                let t0 = (mix(x, 11) % d as u64) as i64;
                for j in 0..6 {
                    emit(x, (t0 + j) % d, &mut f)?;
                }
            }
        }
        "knows" => {
            for p in 0..s {
                let mut seen: Vec<i64> = Vec::with_capacity(8);
                let mut k = 0u64;
                while seen.len() < 8 {
                    let q = (p + 1 + (mix(p, 20 + k) % (s as u64 - 1)) as i64) % s;
                    k += 1;
                    if !seen.contains(&q) {
                        seen.push(q);
                        emit(p, q, &mut f)?;
                    }
                }
            }
        }
        _ => {
            // supersedes: one successor for every fact
            for x in 0..s {
                let y = (x + 1 + (mix(x, 12) % (d as u64 - 1)) as i64) % d;
                emit(x, y, &mut f)?;
            }
        }
    }
    Ok(())
}

fn jprops(w: f64, ts: i64) -> String {
    format!("{{\"weight\":{w},\"ts\":{ts}}}")
}

fn make(d: D, n: i64, out: &str) -> R<()> {
    for sfx in ["", "-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(format!("{out}{sfx}"));
    }
    let l = Layout::new(n);
    let c = Connection::open(out)?;
    c.execute_batch("PRAGMA journal_mode = DELETE; PRAGMA synchronous = OFF; PRAGMA foreign_keys = OFF; PRAGMA page_size = 4096")?;
    let cols = "name TEXT, alias TEXT, kind TEXT, ts INTEGER, conf REAL, tags TEXT";
    let mut ddl = String::new();
    let mut idx = String::new();
    match d {
        D::A | D::C | D::C2 => {
            if d != D::A {
                ddl += "CREATE TABLE _node (nid INTEGER PRIMARY KEY, tbl TEXT NOT NULL, key INTEGER NOT NULL, UNIQUE (tbl, key));";
            }
            for lb in LABELS {
                let pk = if d == D::A { "id" } else { "_id" };
                write!(ddl, "CREATE TABLE {lb} ({pk} INTEGER PRIMARY KEY, {cols});")?;
                write!(idx, "CREATE INDEX {lb}_name ON {lb}(name);")?;
            }
            if d == D::A {
                for (t, s, dd) in TYPES {
                    write!(
                        ddl,
                        "CREATE TABLE {t} (src INTEGER NOT NULL REFERENCES {} (id), dst INTEGER NOT NULL REFERENCES {} (id), weight REAL, ts INTEGER, PRIMARY KEY (src, dst));",
                        LABELS[s], LABELS[dd]
                    )?;
                    write!(idx, "CREATE INDEX {t}_dst ON {t}(dst, src);")?;
                }
            } else if d == D::C {
                for (t, _, _) in TYPES {
                    write!(
                        ddl,
                        "CREATE TABLE {t} (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES _node (nid), dst INTEGER NOT NULL REFERENCES _node (nid), weight REAL, ts INTEGER);"
                    )?;
                    write!(
                        idx,
                        "CREATE INDEX {t}_src ON {t}(src, dst); CREATE INDEX {t}_dst ON {t}(dst, src);"
                    )?;
                }
            } else {
                ddl += "CREATE TABLE _edge (eid INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES _node (nid), dst INTEGER NOT NULL REFERENCES _node (nid));";
                idx += "CREATE INDEX _edge_src ON _edge(src, type, dst); CREATE INDEX _edge_dst ON _edge(dst, type, src);";
                for (t, _, _) in TYPES {
                    write!(
                        ddl,
                        "CREATE TABLE {t}_p (eid INTEGER PRIMARY KEY REFERENCES _edge (eid), weight REAL, ts INTEGER);"
                    )?;
                }
            }
        }
        _ => {
            let nodecols = match d {
                D::BJson => "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props))".to_owned(),
                D::BJsonb => "id INTEGER PRIMARY KEY, props BLOB NOT NULL CHECK (json_valid(props, 8))".to_owned(),
                D::BGenStored => "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props)), name TEXT GENERATED ALWAYS AS (props ->> 'name') STORED".to_owned(),
                D::BGenVirtual => "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props)), name TEXT GENERATED ALWAYS AS (props ->> 'name') VIRTUAL".to_owned(),
                _ => format!("id INTEGER PRIMARY KEY, {cols}"),
            };
            let (ecols, jtype) = if d == D::BTyped {
                ("weight REAL, ts INTEGER", "")
            } else if d == D::BJsonb {
                ("props BLOB NOT NULL", "")
            } else {
                ("props TEXT NOT NULL", "")
            };
            let _ = jtype;
            write!(
                ddl,
                "CREATE TABLE node ({nodecols}); CREATE TABLE node_label (node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL, PRIMARY KEY (node_id, label)) WITHOUT ROWID; CREATE TABLE edge (id INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), {ecols});"
            )?;
            idx += "CREATE INDEX node_label_label ON node_label(label, node_id); CREATE INDEX edge_src ON edge(src, type, dst); CREATE INDEX edge_dst ON edge(dst, type, src);";
            idx += match d {
                D::BJson | D::BJsonb => "CREATE INDEX node_name ON node(props ->> 'name');",
                _ => "CREATE INDEX node_name ON node(name);",
            };
        }
    }
    c.execute_batch(&ddl)?;
    c.execute_batch("BEGIN")?;
    // nodes
    for (li, lb) in LABELS.iter().enumerate() {
        for j in 0..l.cnt[li] {
            let g = l.g(li, j);
            let r = node_row(lb, g);
            match d {
                D::A => {
                    c.prepare_cached(&format!("INSERT INTO {lb} VALUES (?1,?2,?3,?4,?5,?6,?7)"))?
                        .execute((r.g, &r.name, &r.alias, &r.kind, r.ts, r.conf, &r.tags))?;
                }
                D::C | D::C2 => {
                    let key = l.key(li, g);
                    c.prepare_cached("INSERT INTO _node VALUES (?1,?2,?3)")?
                        .execute((g, lb, key))?;
                    c.prepare_cached(&format!("INSERT INTO {lb} VALUES (?1,?2,?3,?4,?5,?6,?7)"))?
                        .execute((key, &r.name, &r.alias, &r.kind, r.ts, r.conf, &r.tags))?;
                }
                _ => {
                    match d {
                        D::BTyped => c
                            .prepare_cached("INSERT INTO node VALUES (?1,?2,?3,?4,?5,?6,?7)")?
                            .execute((r.g, &r.name, &r.alias, &r.kind, r.ts, r.conf, &r.tags))?,
                        D::BJsonb => c
                            .prepare_cached("INSERT INTO node (id, props) VALUES (?1, jsonb(?2))")?
                            .execute((r.g, node_json(&r)))?,
                        _ => c
                            .prepare_cached("INSERT INTO node (id, props) VALUES (?1, ?2)")?
                            .execute((r.g, node_json(&r)))?,
                    };
                    c.prepare_cached("INSERT INTO node_label VALUES (?1,?2)")?
                        .execute((g, lb))?;
                }
            }
        }
    }
    // relationships
    let mut eid = 0i64;
    for (t, (tn, _, _)) in TYPES.iter().enumerate() {
        edges(&l, t, |s, dd, w, ts| {
            eid += 1;
            match d {
                D::A => {
                    c.prepare_cached(&format!("INSERT INTO {tn} VALUES (?1,?2,?3,?4)"))?
                        .execute((s, dd, w, ts))?;
                }
                D::C => {
                    c.prepare_cached(&format!("INSERT INTO {tn} VALUES (?1,?2,?3,?4,?5)"))?
                        .execute((eid, s, dd, w, ts))?;
                }
                D::C2 => {
                    c.prepare_cached("INSERT INTO _edge VALUES (?1,?2,?3,?4)")?
                        .execute((eid, tn, s, dd))?;
                    c.prepare_cached(&format!("INSERT INTO {tn}_p VALUES (?1,?2,?3)"))?
                        .execute((eid, w, ts))?;
                }
                D::BTyped => {
                    c.prepare_cached("INSERT INTO edge VALUES (?1,?2,?3,?4,?5,?6)")?
                        .execute((eid, tn, s, dd, w, ts))?;
                }
                D::BJsonb => {
                    c.prepare_cached("INSERT INTO edge VALUES (?1,?2,?3,?4,jsonb(?5))")?
                        .execute((eid, tn, s, dd, jprops(w, ts)))?;
                }
                _ => {
                    c.prepare_cached("INSERT INTO edge VALUES (?1,?2,?3,?4,?5)")?
                        .execute((eid, tn, s, dd, jprops(w, ts)))?;
                }
            }
            Ok(())
        })?;
    }
    c.execute_batch("COMMIT")?;
    c.execute_batch(&idx)?;
    // the foreign keys hold: checked once here, off during the load
    let bad: i64 = c.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
        r.get(0)
    })?;
    if bad != 0 {
        return Err(format!("{bad} foreign key violations in the fixture").into());
    }
    c.execute_batch("PRAGMA journal_mode = DELETE")?;
    drop(c);
    let c = Connection::open(out)?;
    c.execute_batch("VACUUM")?;
    // the file stays in WAL mode, as HumemDB leaves it: opening it does not convert it
    let _: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    drop(c);
    for sfx in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{out}{sfx}"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// queries

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Q {
    Point,
    LabelCount,
    FilterIdx,
    FilterNoIdx,
    FilterJx,
    Hop1,
    Hop2,
    AnyHop,
    Path13,
    Insert,
    Update,
}

const ALL_Q: [Q; 11] = [
    Q::Point,
    Q::LabelCount,
    Q::FilterIdx,
    Q::FilterNoIdx,
    Q::FilterJx,
    Q::Hop1,
    Q::Hop2,
    Q::AnyHop,
    Q::Path13,
    Q::Insert,
    Q::Update,
];

impl Q {
    fn name(self) -> &'static str {
        match self {
            Q::Point => "point",
            Q::LabelCount => "label_count",
            Q::FilterIdx => "filter_idx",
            Q::FilterNoIdx => "filter_noidx",
            Q::FilterJx => "filter_jx",
            Q::Hop1 => "hop1",
            Q::Hop2 => "hop2",
            Q::AnyHop => "anyhop",
            Q::Path13 => "path13",
            Q::Insert => "insert",
            Q::Update => "update",
        }
    }
    /// Samples per repetition at k-scale 1.
    fn k(self) -> usize {
        match self {
            Q::Point | Q::FilterIdx | Q::Hop1 | Q::Hop2 | Q::AnyHop => 300,
            Q::LabelCount => 20,
            Q::FilterNoIdx => 10,
            Q::FilterJx => 5,
            Q::Path13 => 30,
            Q::Insert | Q::Update => 100,
        }
    }
    fn write(self) -> bool {
        matches!(self, Q::Insert | Q::Update)
    }
    fn applies(self, d: D) -> bool {
        self != Q::FilterJx || d.json_props()
    }
}

/// A property of a node of design B as an expression: a JSON path, the generated column, or a column.
fn pe(d: D, t: &str, col: &str) -> String {
    match d {
        D::BJson | D::BJsonb => format!("{t}.props ->> '{col}'"),
        D::BGenStored | D::BGenVirtual if col != "name" => format!("{t}.props ->> '{col}'"),
        _ => format!("{t}.{col}"),
    }
}

fn read_sql(d: D, q: Q) -> String {
    let n = |t: &str| pe(d, t, "name");
    let lbl = |t: &str, label: &str| {
        format!("JOIN node_label l{t} ON l{t}.node_id = {t}.id AND l{t}.label = '{label}'")
    };
    match (d, q) {
        (D::A, Q::Point) => "SELECT name, ts, kind FROM message WHERE id = ?1".into(),
        (D::C | D::C2, Q::Point) => "SELECT name, ts, kind FROM message WHERE _id = ?1".into(),
        (_, Q::Point) => format!("SELECT {}, {}, {} FROM node n {} WHERE n.id = ?1", pe(d, "n", "name"), pe(d, "n", "ts"), pe(d, "n", "kind"), lbl("n", "message")),
        (D::A | D::C | D::C2, Q::LabelCount) => "SELECT count(*) FROM fact".into(),
        (_, Q::LabelCount) => "SELECT count(*) FROM node_label WHERE label = 'fact'".into(),
        (D::A | D::C | D::C2, Q::FilterIdx | Q::FilterNoIdx) => {
            format!("SELECT ts FROM message WHERE {} = ?1", if q == Q::FilterIdx { "name" } else { "alias" })
        }
        (_, Q::FilterIdx | Q::FilterNoIdx) => {
            let col = if q == Q::FilterIdx { "name" } else { "alias" };
            format!("SELECT {} FROM node n {} WHERE {} = ?1", pe(d, "n", "ts"), lbl("n", "message"), pe(d, "n", col))
        }
        (_, Q::FilterJx) => format!("SELECT {} FROM node n {} WHERE json_extract(n.props, '$.name') = ?1", pe(d, "n", "ts"), lbl("n", "message")),
        (D::A, Q::Hop1) => "SELECT m.name FROM sent e JOIN message m ON m.id = e.dst WHERE e.src = ?1".into(),
        (D::C, Q::Hop1) => "SELECT m.name FROM _node s JOIN sent e ON e.src = s.nid JOIN _node d ON d.nid = e.dst JOIN message m ON m._id = d.key WHERE s.tbl = 'person' AND s.key = ?1".into(),
        (D::C2, Q::Hop1) => "SELECT m.name FROM _node s JOIN _edge e ON e.src = s.nid AND e.type = 'sent' JOIN _node d ON d.nid = e.dst JOIN message m ON m._id = d.key WHERE s.tbl = 'person' AND s.key = ?1".into(),
        (_, Q::Hop1) => format!("SELECT {} FROM edge e {} JOIN node m ON m.id = e.dst {} WHERE e.src = ?1 AND e.type = 'sent'", n("m"), "JOIN node_label lp ON lp.node_id = e.src AND lp.label = 'person'", lbl("m", "message")),
        (D::A, Q::Hop2) => "SELECT DISTINCT s.name FROM sent e1 JOIN in_session e2 ON e2.src = e1.dst JOIN session s ON s.id = e2.dst WHERE e1.src = ?1".into(),
        (D::C, Q::Hop2) => "SELECT DISTINCT s.name FROM _node p JOIN sent e1 ON e1.src = p.nid JOIN in_session e2 ON e2.src = e1.dst JOIN _node d ON d.nid = e2.dst JOIN session s ON s._id = d.key WHERE p.tbl = 'person' AND p.key = ?1".into(),
        (D::C2, Q::Hop2) => "SELECT DISTINCT s.name FROM _node p JOIN _edge e1 ON e1.src = p.nid AND e1.type = 'sent' JOIN _edge e2 ON e2.src = e1.dst AND e2.type = 'in_session' JOIN _node d ON d.nid = e2.dst JOIN session s ON s._id = d.key WHERE p.tbl = 'person' AND p.key = ?1".into(),
        (_, Q::Hop2) => format!("SELECT DISTINCT {} FROM edge e1 JOIN edge e2 ON e2.src = e1.dst AND e2.type = 'in_session' JOIN node s ON s.id = e2.dst {} WHERE e1.src = ?1 AND e1.type = 'sent'", n("s"), lbl("s", "session")),
        (D::A, Q::AnyHop) => "SELECT 'sent', dst FROM sent WHERE src = ?1 UNION ALL SELECT 'knows', dst FROM knows WHERE src = ?1".into(),
        (D::C, Q::AnyHop) => "SELECT 'sent', e.dst FROM _node s JOIN sent e ON e.src = s.nid WHERE s.tbl = 'person' AND s.key = ?1 UNION ALL SELECT 'knows', e.dst FROM _node s JOIN knows e ON e.src = s.nid WHERE s.tbl = 'person' AND s.key = ?1".into(),
        (D::C2, Q::AnyHop) => "SELECT e.type, e.dst FROM _node s JOIN _edge e ON e.src = s.nid WHERE s.tbl = 'person' AND s.key = ?1".into(),
        (_, Q::AnyHop) => "SELECT e.type, e.dst FROM edge e JOIN node_label ls ON ls.node_id = e.src AND ls.label = 'person' WHERE e.src = ?1".into(),
        (D::A, Q::Path13) => "WITH RECURSIVE r(id, d) AS (SELECT dst, 1 FROM knows WHERE src = ?1 UNION SELECT k.dst, r.d + 1 FROM r JOIN knows k ON k.src = r.id WHERE r.d < 3) SELECT count(DISTINCT id) FROM r".into(),
        (D::C, Q::Path13) => "WITH RECURSIVE r(id, d) AS (SELECT k.dst, 1 FROM _node s JOIN knows k ON k.src = s.nid WHERE s.tbl = 'person' AND s.key = ?1 UNION SELECT k.dst, r.d + 1 FROM r JOIN knows k ON k.src = r.id WHERE r.d < 3) SELECT count(DISTINCT id) FROM r".into(),
        (D::C2, Q::Path13) => "WITH RECURSIVE r(id, d) AS (SELECT k.dst, 1 FROM _node s JOIN _edge k ON k.src = s.nid AND k.type = 'knows' WHERE s.tbl = 'person' AND s.key = ?1 UNION SELECT k.dst, r.d + 1 FROM r JOIN _edge k ON k.src = r.id AND k.type = 'knows' WHERE r.d < 3) SELECT count(DISTINCT id) FROM r".into(),
        (_, Q::Path13) => "WITH RECURSIVE r(id, d) AS (SELECT dst, 1 FROM edge WHERE src = ?1 AND type = 'knows' UNION SELECT k.dst, r.d + 1 FROM r JOIN edge k ON k.src = r.id AND k.type = 'knows' WHERE r.d < 3) SELECT count(DISTINCT id) FROM r".into(),
        (_, Q::Insert | Q::Update) => String::new(),
    }
}

fn cypher(q: Q) -> &'static str {
    match q {
        Q::Point => "MATCH (m:message {id: $id}) RETURN m.name, m.ts, m.kind",
        Q::LabelCount => "MATCH (n:fact) RETURN count(n)",
        Q::FilterIdx => "MATCH (m:message {name: $name}) RETURN m.ts",
        Q::FilterNoIdx => "MATCH (m:message {alias: $name}) RETURN m.ts",
        Q::Hop1 => "MATCH (p:person {id: $id})-[:sent]->(m:message) RETURN m.name",
        Q::Hop2 => {
            "MATCH (p:person {id: $id})-[:sent]->(:message)-[:in_session]->(s:session) RETURN DISTINCT s.name"
        }
        Q::AnyHop => "MATCH (p:person {id: $id})-[r]->(x) RETURN type(r), x.id",
        Q::Path13 => {
            "MATCH (p:person {id: $id})-[:knows*1..3]->(q:person) RETURN count(DISTINCT q)"
        }
        Q::Insert => {
            "MATCH (s:session {id: $sid}) CREATE (m:message {id: $id, name: $name, alias: $alias, kind: $kind, ts: $ts, conf: $conf})-[:in_session {weight: $w, ts: $ts}]->(s)"
        }
        Q::Update => "MATCH (m:message {id: $id}) SET m.ts = $ts",
        Q::FilterJx => "",
    }
}

/// The statements of a write, each with its parameters (`?1..`).
fn write_stmts(
    d: D,
    q: Q,
    l: &Layout,
    i: i64,
    target: i64,
    session: i64,
) -> Vec<(String, Vec<SV>)> {
    let t = |s: &str| SV::Text(s.to_owned());
    let int = SV::Integer;
    let g = l.total() + 1 + i;
    let r = node_row("message", g);
    let (w, ets) = (0.5f64, 1_800_000_000i64 + i);
    let new_ts = 1_900_000_000 + i;
    let ekey = l.key(1, session);
    let mkey = l.cnt[2] + 1 + i;
    let eid = 1_000_000_000 + i;
    let ecols = |tn: &str| format!("INSERT INTO {tn} VALUES (?1,?2,?3,?4,?5)");
    match (q, d) {
        (Q::Insert, D::A) => vec![
            (
                "INSERT INTO message VALUES (?1,?2,?3,?4,?5,?6,NULL)".into(),
                vec![
                    int(g),
                    t(&r.name),
                    t(&r.alias),
                    t(&r.kind),
                    int(r.ts),
                    SV::Real(r.conf),
                ],
            ),
            (
                "INSERT INTO in_session VALUES (?1,?2,?3,?4)".into(),
                vec![int(g), int(session), SV::Real(w), int(ets)],
            ),
        ],
        (Q::Insert, D::C | D::C2) => {
            let mut v = vec![
                (
                    "INSERT INTO _node VALUES (?1,'message',?2)".into(),
                    vec![int(g), int(mkey)],
                ),
                (
                    "INSERT INTO message VALUES (?1,?2,?3,?4,?5,?6,NULL)".into(),
                    vec![
                        int(mkey),
                        t(&r.name),
                        t(&r.alias),
                        t(&r.kind),
                        int(r.ts),
                        SV::Real(r.conf),
                    ],
                ),
            ];
            if d == D::C {
                v.push((
                    ecols("in_session"),
                    vec![int(eid), int(g), int(session), SV::Real(w), int(ets)],
                ));
            } else {
                v.push((
                    "INSERT INTO _edge VALUES (?1,'in_session',?2,?3)".into(),
                    vec![int(eid), int(g), int(session)],
                ));
                v.push((
                    "INSERT INTO in_session_p VALUES (?1,?2,?3)".into(),
                    vec![int(eid), SV::Real(w), int(ets)],
                ));
            }
            let _ = ekey;
            v
        }
        (Q::Insert, _) => {
            let props = format!(
                "{{\"name\":\"{}\",\"alias\":\"{}\",\"kind\":\"{}\",\"ts\":{},\"conf\":{}}}",
                r.name, r.alias, r.kind, r.ts, r.conf
            );
            let node = match d {
                D::BTyped => (
                    "INSERT INTO node VALUES (?1,?2,?3,?4,?5,?6,NULL)".to_owned(),
                    vec![
                        int(g),
                        t(&r.name),
                        t(&r.alias),
                        t(&r.kind),
                        int(r.ts),
                        SV::Real(r.conf),
                    ],
                ),
                D::BJsonb => (
                    "INSERT INTO node (id, props) VALUES (?1, jsonb(?2))".to_owned(),
                    vec![int(g), t(&props)],
                ),
                _ => (
                    "INSERT INTO node (id, props) VALUES (?1, ?2)".to_owned(),
                    vec![int(g), t(&props)],
                ),
            };
            let edge = match d {
                D::BTyped => (
                    "INSERT INTO edge VALUES (?1,'in_session',?2,?3,?4,?5)".to_owned(),
                    vec![int(eid), int(g), int(session), SV::Real(w), int(ets)],
                ),
                D::BJsonb => (
                    "INSERT INTO edge VALUES (?1,'in_session',?2,?3,jsonb(?4))".to_owned(),
                    vec![int(eid), int(g), int(session), t(&jprops(w, ets))],
                ),
                _ => (
                    "INSERT INTO edge VALUES (?1,'in_session',?2,?3,?4)".to_owned(),
                    vec![int(eid), int(g), int(session), t(&jprops(w, ets))],
                ),
            };
            vec![
                node,
                (
                    "INSERT INTO node_label VALUES (?1,'message')".into(),
                    vec![int(g)],
                ),
                edge,
            ]
        }
        (Q::Update, D::A) => vec![(
            "UPDATE message SET ts = ?2 WHERE id = ?1".into(),
            vec![int(target), int(new_ts)],
        )],
        (Q::Update, D::C | D::C2) => vec![(
            "UPDATE message SET ts = ?2 WHERE _id = ?1".into(),
            vec![int(l.key(2, target)), int(new_ts)],
        )],
        (Q::Update, D::BJson | D::BGenStored | D::BGenVirtual) => vec![(
            "UPDATE node SET props = json_set(props, '$.ts', ?2) WHERE id = ?1".into(),
            vec![int(target), int(new_ts)],
        )],
        (Q::Update, D::BJsonb) => vec![(
            "UPDATE node SET props = jsonb_set(props, '$.ts', ?2) WHERE id = ?1".into(),
            vec![int(target), int(new_ts)],
        )],
        (Q::Update, D::BTyped) => vec![(
            "UPDATE node SET ts = ?2 WHERE id = ?1".into(),
            vec![int(target), int(new_ts)],
        )],
        _ => vec![],
    }
}

// ---------------------------------------------------------------------------------------------
// sampling, checksums, measurement

const FNV: u64 = 0xcbf2_9ce4_8422_2325;

fn fnv(h: u64, b: &[u8]) -> u64 {
    b.iter()
        .fold(h, |h, x| (h ^ u64::from(*x)).wrapping_mul(0x0100_0000_01b3))
}

/// One row's hash from its cells; the checksum of an answer is the wrapping sum of its rows' hashes
/// (the order of rows is not part of the answer).
fn sql_row(row: &rusqlite::Row<'_>, w: usize) -> R<u64> {
    let mut h = FNV;
    for i in 0..w {
        h = match row.get_ref(i)? {
            ValueRef::Null => fnv(h, b"N"),
            ValueRef::Integer(v) => fnv(fnv(h, b"I"), &v.to_le_bytes()),
            ValueRef::Real(v) => fnv(fnv(h, b"R"), &v.to_le_bytes()),
            ValueRef::Text(s) | ValueRef::Blob(s) => fnv(fnv(h, b"T"), s),
        };
    }
    Ok(h)
}

fn cell_hash(h: u64, c: CellRef<'_>) -> u64 {
    match c {
        CellRef::Null => fnv(h, b"N"),
        CellRef::Integer(v) => fnv(fnv(h, b"I"), &v.to_le_bytes()),
        CellRef::Real(v) => fnv(fnv(h, b"R"), &v.to_le_bytes()),
        CellRef::Boolean(b) => fnv(fnv(h, b"I"), &i64::from(b).to_le_bytes()),
        CellRef::Text(s) | CellRef::Date(s) | CellRef::DateTime(s) => {
            fnv(fnv(h, b"T"), s.as_bytes())
        }
        _ => fnv(h, b"?"),
    }
}

#[derive(Clone)]
struct Sample {
    /// the number bound to ?1 for a design with global ids, and the key for a design with keys
    g: i64,
    li: usize,
    text: String,
    session: i64,
}

fn samples(l: &Layout, q: Q, k: usize) -> Vec<Sample> {
    let (li, salt) = match q {
        Q::Point | Q::FilterIdx | Q::FilterNoIdx | Q::FilterJx | Q::Update | Q::Insert => {
            (2, 31 + q as u64)
        }
        _ => (0, 31 + q as u64),
    };
    (0..k)
        .map(|i| {
            let j = (mix(i as i64, salt) % l.cnt[li] as u64) as i64;
            let g = l.g(li, j);
            let r = node_row(LABELS[li], g);
            let text = if q == Q::FilterNoIdx { r.alias } else { r.name };
            let session = l.g(1, (mix(i as i64, 77) % l.cnt[1] as u64) as i64);
            Sample {
                g,
                li,
                text,
                session,
            }
        })
        .collect()
}

fn percentile(v: &[u64], p: f64) -> u64 {
    let mut s = v.to_vec();
    s.sort_unstable();
    s[((s.len() as f64 * p).ceil() as usize).clamp(1, s.len()) - 1]
}

fn peak_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmHWM:"))
                .and_then(|v| v.split_whitespace().next().map(str::to_owned))
        })
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn json_str(s: &str) -> String {
    let mut o = String::from("\"");
    for ch in s.chars() {
        match ch {
            '"' => o += "\\\"",
            '\\' => o += "\\\\",
            c if (c as u32) < 0x20 => {
                let _ = write!(o, "\\u{:04x}", c as u32);
            }
            c => o.push(c),
        }
    }
    o + "\""
}

struct Out {
    f: std::fs::File,
    head: String,
}

impl Out {
    fn line(&mut self, body: &str) -> R<()> {
        writeln!(self.f, "{{{},{}}}", self.head, body)?;
        Ok(())
    }
}

fn run_sql_query(
    c: &Connection,
    d: D,
    q: Q,
    l: &Layout,
    i: usize,
    s: &Sample,
    steps: bool,
) -> R<(u64, i64, i64)> {
    let num = |s: &Sample| if d.registry() { l.key(s.li, s.g) } else { s.g };
    if q.write() {
        let stmts = write_stmts(d, q, l, i as i64, s.g, s.session);
        let mut sum = 0u64;
        let (mut vm, mut fs) = (0i64, 0i64);
        c.execute_batch("BEGIN IMMEDIATE")?;
        for (sql, params) in &stmts {
            let mut st = c.prepare_cached(sql)?;
            if steps {
                st.reset_status(StatementStatus::VmStep);
                st.reset_status(StatementStatus::FullscanStep);
            }
            let ch = st.execute(params_from_iter(params.iter()))?;
            sum = sum.wrapping_add(ch as u64);
            if steps {
                vm += i64::from(st.get_status(StatementStatus::VmStep));
                fs += i64::from(st.get_status(StatementStatus::FullscanStep));
            }
        }
        c.execute_batch("COMMIT")?;
        return Ok((sum, vm, fs));
    }
    let sql = read_sql(d, q);
    let mut st = c.prepare_cached(&sql)?;
    if steps {
        st.reset_status(StatementStatus::VmStep);
        st.reset_status(StatementStatus::FullscanStep);
    }
    let w = st.column_count();
    let mut rows = match q {
        Q::FilterIdx | Q::FilterNoIdx | Q::FilterJx => st.query([&s.text])?,
        Q::LabelCount => st.query([])?,
        _ => st.query([num(s)])?,
    };
    let mut sum = 0u64;
    while let Some(r) = rows.next()? {
        sum = sum.wrapping_add(sql_row(r, w)?);
    }
    drop(rows);
    let (vm, fs) = if steps {
        (
            i64::from(st.get_status(StatementStatus::VmStep)),
            i64::from(st.get_status(StatementStatus::FullscanStep)),
        )
    } else {
        (0, 0)
    };
    Ok((sum, vm, fs))
}

fn hdb_query(db: &Database, q: Q, l: &Layout, i: usize, s: &Sample) -> R<Result<u64, String>> {
    let text = |v: &str| Value::Text(v.to_owned());
    let params: Vec<(&str, Value)> = match q {
        Q::Point | Q::Hop1 | Q::Hop2 | Q::AnyHop | Q::Path13 => vec![("id", Value::Integer(s.g))],
        Q::FilterIdx | Q::FilterNoIdx => vec![("name", text(&s.text))],
        Q::LabelCount => vec![],
        Q::Update => vec![
            ("id", Value::Integer(s.g)),
            ("ts", Value::Integer(1_900_000_000 + i as i64)),
        ],
        Q::Insert => {
            let g = l.total() + 1 + i as i64;
            let r = node_row("message", g);
            vec![
                ("sid", Value::Integer(s.session)),
                ("id", Value::Integer(g)),
                ("name", text(&r.name)),
                ("alias", text(&r.alias)),
                ("kind", text(&r.kind)),
                ("ts", Value::Integer(r.ts)),
                ("conf", Value::Real(r.conf)),
                ("w", Value::Real(0.5)),
            ]
        }
        Q::FilterJx => return Ok(Err("not applicable".into())),
    };
    match db.cypher(cypher(q), &params) {
        Ok(rows) => {
            let mut sum = 0u64;
            if q.write() {
                return Ok(Ok(0));
            }
            for r in rows.iter() {
                let mut h = FNV;
                for ci in 0..r.len() {
                    h = cell_hash(h, r.get(ci));
                }
                sum = sum.wrapping_add(h);
            }
            Ok(Ok(sum))
        }
        Err(e) => Ok(Err(e.to_string())),
    }
}

fn run(args: &[String]) -> R<()> {
    let (src, d, n, arm, rep, out) = (
        &args[0],
        D::parse(&args[1])?,
        args[2].parse::<i64>()?,
        args[3].as_str(),
        &args[4],
        &args[5],
    );
    let kscale: f64 = match args.iter().position(|a| a == "--k-scale") {
        Some(p) => args[p + 1].parse()?,
        None => 1.0,
    };
    if arm == "hdb" && d != D::A {
        return Err("the hdb arm is design a".into());
    }
    let l = Layout::new(n);
    let file_bytes = std::fs::metadata(src)?.len();
    let mut o = Out {
        f: std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(out)?,
        head: format!(
            "\"design\":\"{}\",\"nodes\":{n},\"arm\":\"{arm}\",\"rep\":{}",
            args[1],
            json_str(rep)
        ),
    };
    let sqlconn;
    let hdb;
    let t0 = Instant::now();
    if arm == "hdb" {
        hdb = Some(Database::open(src)?);
        sqlconn = None;
    } else {
        let c = Connection::open(src)?;
        c.execute_batch(
            "PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON; PRAGMA cache_size = -131072",
        )?;
        let _: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        c.execute_batch("PRAGMA synchronous = FULL")?;
        sqlconn = Some(c);
        hdb = None;
    }
    // the first query after open: the first point lookup, from the call to open
    let first = samples(&l, Q::Point, 1);
    let sum0 = if let Some(db) = &hdb {
        hdb_query(db, Q::Point, &l, 0, &first[0])?.map_err(|e| e.to_string())?
    } else {
        run_sql_query(
            sqlconn.as_ref().unwrap(),
            d,
            Q::Point,
            &l,
            0,
            &first[0],
            false,
        )?
        .0
    };
    let first_ns = t0.elapsed().as_nanos();
    let rss_first = peak_kib();
    let sync: i64 = match (&sqlconn, &hdb) {
        (Some(c), _) => c.query_row("PRAGMA synchronous", [], |r| r.get(0))?,
        (_, Some(db)) => match db.query("PRAGMA synchronous", &[])?.row(0).get(0) {
            CellRef::Integer(v) => v,
            _ => -1,
        },
        _ => -1,
    };
    let objects: i64 = match &sqlconn {
        Some(c) => c.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?,
        None => {
            let c = Connection::open_with_flags(src, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            c.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?
        }
    };
    o.line(&format!(
        "\"query\":\"_meta\",\"first_query_ns\":{first_ns},\"first_checksum\":{sum0},\"rss_after_first_kib\":{rss_first},\"file_bytes\":{file_bytes},\"schema_objects\":{objects},\"synchronous\":{sync},\"sqlite\":{},\"cypher_cache\":{}",
        json_str(rusqlite::version()),
        hdb.is_some()
    ))?;
    for q in ALL_Q {
        if !q.applies(d) {
            continue;
        }
        let k = ((q.k() as f64 * kscale).round() as usize).max(2);
        let sm = samples(&l, q, k + 1);
        // one untimed call first: the statement is prepared (sql) or its program compiled (hdb)
        let mut times: Vec<u64> = Vec::with_capacity(k);
        let mut sum = 0u64;
        let (mut vm, mut fs) = (-1i64, -1i64);
        let mut err: Option<String> = None;
        if let Some(db) = &hdb {
            if let Err(e) = hdb_query(db, q, &l, 1_000_000, &sm[0])? {
                err = Some(e);
            }
        } else if q.write() {
            // writes have no warm-up call: an extra insert would shift the ids
        } else {
            run_sql_query(sqlconn.as_ref().unwrap(), d, q, &l, 0, &sm[0], false)?;
        }
        if err.is_none() {
            for (i, s) in sm.iter().skip(1).enumerate() {
                let t = Instant::now();
                let r = if let Some(db) = &hdb {
                    match hdb_query(db, q, &l, i, s)? {
                        Ok(v) => (v, -1, -1),
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                } else {
                    run_sql_query(sqlconn.as_ref().unwrap(), d, q, &l, i, s, i == 0)?
                };
                times.push(t.elapsed().as_nanos() as u64);
                sum = sum.wrapping_add(r.0);
                if i == 0 {
                    vm = r.1;
                    fs = r.2;
                }
            }
        }
        match err {
            Some(e) => o.line(&format!(
                "\"query\":\"{}\",\"unsupported\":{}",
                q.name(),
                json_str(&e)
            ))?,
            None => {
                let list = times
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                o.line(&format!(
                    "\"query\":\"{}\",\"k\":{},\"checksum\":{sum},\"vm_steps\":{vm},\"fullscan_steps\":{fs},\"p50_ns\":{},\"p99_ns\":{},\"ns\":[{list}]",
                    q.name(),
                    times.len(),
                    percentile(&times, 0.5),
                    percentile(&times, 0.99)
                ))?;
            }
        }
    }
    let after = std::fs::metadata(src)?.len();
    o.line(&format!(
        "\"query\":\"_end\",\"peak_rss_kib\":{},\"file_bytes_after\":{after}",
        peak_kib()
    ))?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// schema growth: many labels and relationship types (500 labels and 1000 types at the largest)

const PER_LABEL: i64 = 20;

fn make_growth(d: D, types: i64, out: &str) -> R<()> {
    for sfx in ["", "-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(format!("{out}{sfx}"));
    }
    let labels = types / 2;
    let c = Connection::open(out)?;
    c.execute_batch("PRAGMA journal_mode = DELETE; PRAGMA synchronous = OFF")?;
    let mut ddl = String::new();
    let cols = "name TEXT, ts INTEGER";
    match d {
        D::A | D::C | D::C2 => {
            if d != D::A {
                ddl += "CREATE TABLE _node (nid INTEGER PRIMARY KEY, tbl TEXT NOT NULL, key INTEGER NOT NULL, UNIQUE (tbl, key));";
            }
            let pk = if d == D::A { "id" } else { "_id" };
            for i in 0..labels {
                write!(ddl, "CREATE TABLE l{i} ({pk} INTEGER PRIMARY KEY, {cols});")?;
            }
            if d == D::C2 {
                ddl += "CREATE TABLE _edge (eid INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL, dst INTEGER NOT NULL); CREATE INDEX _edge_src ON _edge(src, type, dst);";
                ddl += "CREATE TRIGGER _cut AFTER DELETE ON _node BEGIN DELETE FROM _edge WHERE src = OLD.nid OR dst = OLD.nid; END;";
            }
            for t in 0..types {
                match d {
                    D::A => write!(
                        ddl,
                        "CREATE TABLE t{t} (src INTEGER NOT NULL REFERENCES l{} (id), dst INTEGER NOT NULL REFERENCES l{} (id), w REAL, PRIMARY KEY (src, dst)); CREATE INDEX t{t}_dst ON t{t}(dst, src);",
                        t % labels,
                        (t + 1) % labels
                    )?,
                    D::C => write!(
                        ddl,
                        "CREATE TABLE t{t} (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, w REAL); CREATE INDEX t{t}_src ON t{t}(src, dst); CREATE INDEX t{t}_dst ON t{t}(dst, src); CREATE TRIGGER _cut_t{t} AFTER DELETE ON _node BEGIN DELETE FROM t{t} WHERE src = OLD.nid OR dst = OLD.nid; END;"
                    )?,
                    _ => write!(
                        ddl,
                        "CREATE TABLE t{t}_p (eid INTEGER PRIMARY KEY, w REAL);"
                    )?,
                }
            }
        }
        _ => {
            ddl += "CREATE TABLE node (id INTEGER PRIMARY KEY, props TEXT NOT NULL); CREATE TABLE node_label (node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL, PRIMARY KEY (node_id, label)) WITHOUT ROWID; CREATE TABLE edge (id INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL, dst INTEGER NOT NULL, props TEXT NOT NULL); CREATE INDEX edge_src ON edge(src, type, dst); CREATE INDEX edge_dst ON edge(dst, type, src);";
            ddl += "CREATE TRIGGER _cut AFTER DELETE ON node BEGIN DELETE FROM edge WHERE src = OLD.id OR dst = OLD.id; DELETE FROM node_label WHERE node_id = OLD.id; END;";
        }
    }
    c.execute_batch(&ddl)?;
    c.execute_batch("BEGIN")?;
    for i in 0..labels {
        for j in 0..PER_LABEL {
            let g = i * PER_LABEL + j + 1;
            match d {
                D::A => {
                    c.execute(
                        &format!("INSERT INTO l{i} VALUES (?1, ?2, ?3)"),
                        (g, format!("n{g}"), g),
                    )?;
                }
                D::C | D::C2 => {
                    c.execute(
                        "INSERT INTO _node VALUES (?1, ?2, ?3)",
                        (g, format!("l{i}"), j + 1),
                    )?;
                    c.execute(
                        &format!("INSERT INTO l{i} VALUES (?1, ?2, ?3)"),
                        (j + 1, format!("n{g}"), g),
                    )?;
                }
                _ => {
                    c.execute(
                        "INSERT INTO node VALUES (?1, ?2)",
                        (g, format!("{{\"name\":\"n{g}\",\"ts\":{g}}}")),
                    )?;
                    c.execute(
                        "INSERT INTO node_label VALUES (?1, ?2)",
                        (g, format!("l{i}")),
                    )?;
                }
            }
        }
    }
    let mut eid = 0i64;
    for t in 0..types {
        // type t joins label t % labels to label (t + 1) % labels, one relationship per source node
        for j in 0..PER_LABEL {
            eid += 1;
            let (s, dd) = (
                (t % labels) * PER_LABEL + j + 1,
                ((t + 1) % labels) * PER_LABEL + (j + 3) % PER_LABEL + 1,
            );
            match d {
                D::A | D::C => {
                    c.execute(
                        &format!("INSERT INTO t{t} (src, dst, w) VALUES (?1, ?2, 0.5)"),
                        (s, dd),
                    )
                    .or_else(|_| {
                        c.execute(
                            &format!("INSERT INTO t{t} VALUES (?1, ?2, ?3, 0.5)"),
                            (eid, s, dd),
                        )
                    })?;
                }
                D::C2 => {
                    c.execute(
                        "INSERT INTO _edge VALUES (?1, ?2, ?3, ?4)",
                        (eid, format!("t{t}"), s, dd),
                    )?;
                    c.execute(&format!("INSERT INTO t{t}_p VALUES (?1, 0.5)"), (eid,))?;
                }
                _ => {
                    c.execute(
                        "INSERT INTO edge VALUES (?1, ?2, ?3, ?4, '{\"w\":0.5}')",
                        (eid, format!("t{t}"), s, dd),
                    )?;
                }
            }
        }
    }
    c.execute_batch("COMMIT")?;
    drop(c);
    let c = Connection::open(out)?;
    c.execute_batch("VACUUM")?;
    let _: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    drop(c);
    for sfx in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{out}{sfx}"));
    }
    Ok(())
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .and_then(|v| v.split_whitespace().next().map(str::to_owned))
        })
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Statements that answer "every relationship out of node ?1, whatever its type", in chunks under
/// SQLite's limit of 500 terms in one compound select.
fn growth_anyhop(d: D, types: i64) -> Vec<String> {
    match d {
        D::C2 => vec!["SELECT type, dst FROM _edge WHERE src = ?1".into()],
        D::C | D::A => (0..types)
            .collect::<Vec<_>>()
            .chunks(400)
            .map(|ch| {
                ch.iter()
                    .map(|t| format!("SELECT 't{t}', dst FROM t{t} WHERE src = ?1"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ")
            })
            .collect(),
        _ => vec!["SELECT type, dst FROM edge WHERE src = ?1".into()],
    }
}

fn growth(args: &[String]) -> R<()> {
    let (src, d, types, rep, out) = (
        &args[0],
        D::parse(&args[1])?,
        args[2].parse::<i64>()?,
        &args[3],
        &args[4],
    );
    let labels = types / 2;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)?;
    let rss0 = rss_kib();
    let t0 = Instant::now();
    let c = Connection::open(src)?;
    c.execute_batch("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON")?;
    let _: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    // the first query on a new connection: one node by its key
    let g = labels / 2 * PER_LABEL + 5;
    let first_sql = match d {
        D::A => format!("SELECT name FROM l{} WHERE id = ?1", labels / 2),
        D::C | D::C2 => format!("SELECT name FROM l{} WHERE _id = 5", labels / 2),
        _ => "SELECT props ->> 'name' FROM node WHERE id = ?1".into(),
    };
    {
        let mut st = c.prepare(&first_sql)?;
        let _: String = if d.registry() {
            st.query_row([], |r| r.get(0))?
        } else {
            st.query_row([g], |r| r.get(0))?
        };
    }
    let first_ns = t0.elapsed().as_nanos();
    let rss1 = rss_kib();
    let objects: i64 = c.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
    let (mut vm, mut rows, mut ns) = (0i64, 0u64, 0u128);
    let t1 = Instant::now();
    for sql in growth_anyhop(d, types) {
        let mut st = c.prepare(&sql)?;
        let mut q = st.query([g])?;
        while q.next()?.is_some() {
            rows += 1;
        }
        drop(q);
        vm += i64::from(st.get_status(StatementStatus::VmStep));
    }
    ns += t1.elapsed().as_nanos();
    // delete one node, with what the design needs to keep the rest consistent
    let victim = labels / 3 * PER_LABEL + 2;
    let del: Vec<(String, i64)> = match d {
        D::A => (0..types)
            .filter(|t| t % labels == labels / 3 || (t + 1) % labels == labels / 3)
            .flat_map(|t| {
                [(
                    format!("DELETE FROM t{t} WHERE src = ?1 OR dst = ?1"),
                    victim,
                )]
            })
            .chain([(format!("DELETE FROM l{} WHERE id = ?1", labels / 3), victim)])
            .collect(),
        D::C | D::C2 => vec![("DELETE FROM _node WHERE nid = ?1".into(), victim)],
        _ => vec![("DELETE FROM node WHERE id = ?1".into(), victim)],
    };
    let mut dvm = 0i64;
    let t2 = Instant::now();
    for (sql, p) in &del {
        let mut st = c.prepare(sql)?;
        st.execute([p])?;
        dvm += i64::from(st.get_status(StatementStatus::VmStep));
    }
    let del_ns = t2.elapsed().as_nanos();
    writeln!(
        f,
        "{{\"design\":\"{}\",\"types\":{types},\"rep\":{},\"schema_objects\":{objects},\"first_query_ns\":{first_ns},\"rss_open_to_first_kib\":{},\"anyhop_vm_steps\":{vm},\"anyhop_ns\":{ns},\"anyhop_rows\":{rows},\"delete_vm_steps\":{dvm},\"delete_ns\":{del_ns},\"peak_rss_kib\":{}}}",
        args[1],
        json_str(rep),
        rss1.saturating_sub(rss0),
        peak_kib()
    )?;
    Ok(())
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    match a.first().map(String::as_str) {
        Some("make") if a.len() == 4 => make(D::parse(&a[1])?, a[2].parse()?, &a[3]),
        Some("run") if a.len() >= 7 => run(&a[1..]),
        Some("make-growth") if a.len() == 4 => make_growth(D::parse(&a[1])?, a[2].parse()?, &a[3]),
        Some("growth") if a.len() == 6 => growth(&a[1..]),
        _ => Err("usage: graph-scale make <design> <nodes> <out.db> | run <db> <design> <nodes> <sql|hdb> <rep> <out.jsonl> [--k-scale F]".into()),
    }
}
