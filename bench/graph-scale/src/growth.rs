//! The type-count arm (humemdb#429): the same hop queries on `types` relationship types and `types / 2` labels (at
//! least five), over a fixed number of nodes and three relationships per node whatever the number of types. Reports
//! schema objects, the first query on a new connection, memory growth, one hop, two hops, an untyped hop from a
//! node of a known label and from an unknown label (every type), and the delete of one node.
//! Type `t` joins label `t % L` to label `(t + 1) % L`, so type `t + 1` continues type `t`.

use super::*;

struct G {
    labels: i64,
    cnt: i64,
    types: i64,
    per_type: i64,
}

impl G {
    fn new(types: i64, nodes: i64) -> G {
        let labels = (types / 2).max(5);
        G {
            labels,
            cnt: nodes / labels,
            types,
            per_type: 3 * nodes / types,
        }
    }
    fn g(&self, label: i64, j: i64) -> i64 {
        label * self.cnt + j + 1
    }
    /// Relationship `e` of type `t`: (source index, destination index) within the labels of its ends.
    fn pair(&self, e: i64) -> (i64, i64) {
        let s = e % self.cnt;
        (s, (s + 1 + e / self.cnt) % self.cnt)
    }
}

pub fn make(d: D, types: i64, nodes: i64, out: &str) -> R<()> {
    for sfx in ["", "-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(format!("{out}{sfx}"));
    }
    let g = G::new(types, nodes);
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
            for i in 0..g.labels {
                write!(ddl, "CREATE TABLE l{i} ({pk} INTEGER PRIMARY KEY, {cols});")?;
            }
            if d == D::C2 {
                ddl += "CREATE TABLE _edge (eid INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL, dst INTEGER NOT NULL); CREATE INDEX _edge_src ON _edge(src, type, dst); CREATE INDEX _edge_dst ON _edge(dst, type, src);";
                ddl += "CREATE TRIGGER _cut AFTER DELETE ON _node BEGIN DELETE FROM _edge WHERE src = OLD.nid OR dst = OLD.nid; END;";
            }
            for t in 0..types {
                let (sl, dl) = (t % g.labels, (t + 1) % g.labels);
                match d {
                    D::A => write!(
                        ddl,
                        "CREATE TABLE t{t} (src INTEGER NOT NULL REFERENCES l{sl} (id), dst INTEGER NOT NULL REFERENCES l{dl} (id), w REAL, PRIMARY KEY (src, dst)); CREATE INDEX t{t}_dst ON t{t}(dst, src);"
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
            ddl += "CREATE TABLE node (id INTEGER PRIMARY KEY, props TEXT NOT NULL); CREATE TABLE node_label (node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL, PRIMARY KEY (node_id, label)) WITHOUT ROWID; CREATE TABLE edge (id INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL, dst INTEGER NOT NULL, props TEXT NOT NULL); CREATE INDEX edge_src ON edge(src, type, dst); CREATE INDEX edge_dst ON edge(dst, type, src); CREATE INDEX node_label_label ON node_label(label, node_id);";
            ddl += "CREATE TRIGGER _cut AFTER DELETE ON node BEGIN DELETE FROM edge WHERE src = OLD.id OR dst = OLD.id; DELETE FROM node_label WHERE node_id = OLD.id; END;";
        }
    }
    c.execute_batch(&ddl)?;
    c.execute_batch("BEGIN")?;
    for i in 0..g.labels {
        for j in 0..g.cnt {
            let n = g.g(i, j);
            match d {
                D::A => {
                    c.execute(
                        &format!("INSERT INTO l{i} VALUES (?1, ?2, ?3)"),
                        (n, format!("n{n}"), n),
                    )?;
                }
                D::C | D::C2 => {
                    c.execute(
                        "INSERT INTO _node VALUES (?1, ?2, ?3)",
                        (n, format!("l{i}"), j + 1),
                    )?;
                    c.execute(
                        &format!("INSERT INTO l{i} VALUES (?1, ?2, ?3)"),
                        (j + 1, format!("n{n}"), n),
                    )?;
                }
                _ => {
                    c.execute(
                        "INSERT INTO node VALUES (?1, ?2)",
                        (n, format!("{{\"name\":\"n{n}\",\"ts\":{n}}}")),
                    )?;
                    c.execute(
                        "INSERT INTO node_label VALUES (?1, ?2)",
                        (n, format!("l{i}")),
                    )?;
                }
            }
        }
    }
    let mut eid = 0i64;
    for t in 0..types {
        let (sl, dl) = (t % g.labels, (t + 1) % g.labels);
        for e in 0..g.per_type {
            eid += 1;
            let (sj, dj) = g.pair(e);
            let (s, dd) = (g.g(sl, sj), g.g(dl, dj));
            match d {
                D::A => {
                    c.execute(&format!("INSERT INTO t{t} VALUES (?1, ?2, 0.5)"), (s, dd))?;
                }
                D::C => {
                    c.execute(
                        &format!("INSERT INTO t{t} VALUES (?1, ?2, ?3, 0.5)"),
                        (eid, s, dd),
                    )?;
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

/// The statements of one growth query: (sql, parameter kind) where kind 0 binds the global id and 1 the key.
fn statements(d: D, g: &G, q: &str) -> Vec<(String, bool)> {
    let sl = 3 % g.labels; // the label of the start nodes of type 3
    let dl = |t: i64| (t + 1) % g.labels;
    match (q, d) {
        ("hop1", D::A) => vec![(format!("SELECT n.name FROM t3 e JOIN l{} n ON n.id = e.dst WHERE e.src = ?1", dl(3)), false)],
        ("hop1", D::C) => vec![(format!("SELECT n.name FROM _node s JOIN t3 e ON e.src = s.nid JOIN _node d ON d.nid = e.dst JOIN l{} n ON n._id = d.key WHERE s.tbl = 'l{sl}' AND s.key = ?1", dl(3)), true)],
        ("hop1", D::C2) => vec![(format!("SELECT n.name FROM _node s JOIN _edge e ON e.src = s.nid AND e.type = 't3' JOIN _node d ON d.nid = e.dst JOIN l{} n ON n._id = d.key WHERE s.tbl = 'l{sl}' AND s.key = ?1", dl(3)), true)],
        ("hop1", _) => vec![(format!("SELECT n.props ->> 'name' FROM edge e JOIN node n ON n.id = e.dst JOIN node_label ln ON ln.node_id = n.id AND ln.label = 'l{}' WHERE e.src = ?1 AND e.type = 't3'", dl(3)), false)],
        ("hop2", D::A) => vec![(format!("SELECT DISTINCT n.name FROM t3 e1 JOIN t4 e2 ON e2.src = e1.dst JOIN l{} n ON n.id = e2.dst WHERE e1.src = ?1", dl(4)), false)],
        ("hop2", D::C) => vec![(format!("SELECT DISTINCT n.name FROM _node s JOIN t3 e1 ON e1.src = s.nid JOIN t4 e2 ON e2.src = e1.dst JOIN _node d ON d.nid = e2.dst JOIN l{} n ON n._id = d.key WHERE s.tbl = 'l{sl}' AND s.key = ?1", dl(4)), true)],
        ("hop2", D::C2) => vec![(format!("SELECT DISTINCT n.name FROM _node s JOIN _edge e1 ON e1.src = s.nid AND e1.type = 't3' JOIN _edge e2 ON e2.src = e1.dst AND e2.type = 't4' JOIN _node d ON d.nid = e2.dst JOIN l{} n ON n._id = d.key WHERE s.tbl = 'l{sl}' AND s.key = ?1", dl(4)), true)],
        ("hop2", _) => vec![(format!("SELECT DISTINCT n.props ->> 'name' FROM edge e1 JOIN edge e2 ON e2.src = e1.dst AND e2.type = 't4' JOIN node n ON n.id = e2.dst JOIN node_label ln ON ln.node_id = n.id AND ln.label = 'l{}' WHERE e1.src = ?1 AND e1.type = 't3'", dl(4)), false)],
        // an untyped hop from a node whose label is known: the types that start at that label only
        ("any_label", D::A | D::C) => (0..g.types)
            .filter(|t| t % g.labels == sl)
            .map(|t| if d == D::A { (format!("SELECT 't{t}', dst FROM t{t} WHERE src = ?1"), false) } else { (format!("SELECT 't{t}', e.dst FROM _node s JOIN t{t} e ON e.src = s.nid WHERE s.tbl = 'l{sl}' AND s.key = ?1"), true) })
            .collect(),
        ("any_label", D::C2) => vec![(format!("SELECT e.type, e.dst FROM _node s JOIN _edge e ON e.src = s.nid WHERE s.tbl = 'l{sl}' AND s.key = ?1"), true)],
        ("any_label", _) => vec![("SELECT e.type, e.dst FROM edge e WHERE e.src = ?1".into(), false)],
        // an untyped hop from a node of unknown label: every type, in chunks under SQLite's 500 terms of a compound select
        ("any_all", D::A | D::C) => (0..g.types)
            .collect::<Vec<_>>()
            .chunks(400)
            .map(|ch| (ch.iter().map(|t| format!("SELECT 't{t}', dst FROM t{t} WHERE src = ?1")).collect::<Vec<_>>().join(" UNION ALL "), false))
            .collect(),
        ("any_all", D::C2) => vec![("SELECT type, dst FROM _edge WHERE src = ?1".into(), false)],
        _ => vec![("SELECT e.type, e.dst FROM edge e WHERE e.src = ?1".into(), false)],
    }
}

pub fn run(args: &[String]) -> R<()> {
    let (src, d, types, nodes, rep, out) = (
        &args[0],
        D::parse(&args[1])?,
        args[2].parse::<i64>()?,
        args[3].parse::<i64>()?,
        &args[4],
        &args[5],
    );
    let g = G::new(types, nodes);
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)?;
    let head = format!(
        "\"design\":\"{}\",\"types\":{types},\"nodes\":{nodes},\"rep\":{}",
        args[1],
        json_str(rep)
    );
    let rss0 = rss_kib();
    let t0 = Instant::now();
    let c = Connection::open(src)?;
    c.execute_batch(
        "PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON; PRAGMA cache_size = -131072",
    )?;
    let _: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    // the first query on a new connection: one node by its id
    let first = if d == D::A {
        "SELECT name FROM l0 WHERE id = 7".to_owned()
    } else if d.registry() {
        "SELECT name FROM l0 WHERE _id = 7".to_owned()
    } else {
        "SELECT props ->> 'name' FROM node WHERE id = 7".to_owned()
    };
    let _: String = c.query_row(&first, [], |r| r.get(0))?;
    let first_ns = t0.elapsed().as_nanos();
    let rss1 = rss_kib();
    let objects: i64 = c.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
    writeln!(
        f,
        "{{{head},\"query\":\"_meta\",\"schema_objects\":{objects},\"first_query_ns\":{first_ns},\"rss_open_to_first_kib\":{}}}",
        rss1.saturating_sub(rss0)
    )?;
    let sl = 3 % g.labels;
    let k = 200usize;
    for q in ["hop1", "hop2", "any_label", "any_all"] {
        let stmts = statements(d, &g, q);
        let mut times = Vec::with_capacity(k);
        let (mut sum, mut vm) = (0u64, 0i64);
        for i in 0..=k {
            let j = (mix(i as i64, 900 + q.len() as u64) % g.cnt as u64) as i64;
            let (gid, key) = (g.g(sl, j), j + 1);
            let t = Instant::now();
            let mut vms = 0i64;
            for (sql, by_key) in &stmts {
                let mut st = c.prepare_cached(sql)?;
                st.reset_status(StatementStatus::VmStep);
                let w = st.column_count();
                let mut rows = st.query([if *by_key { key } else { gid }])?;
                while let Some(r) = rows.next()? {
                    sum = sum.wrapping_add(if i == 0 { 0 } else { sql_row(r, w)? });
                }
                drop(rows);
                vms += i64::from(st.get_status(StatementStatus::VmStep));
            }
            if i == 0 {
                vm = vms; // the first call is the warm-up: prepares the statements, not timed
            } else {
                times.push(t.elapsed().as_nanos() as u64);
            }
        }
        let list = times
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        writeln!(
            f,
            "{{{head},\"query\":\"{q}\",\"k\":{k},\"checksum\":{sum},\"vm_steps\":{vm},\"statements\":{},\"p50_ns\":{},\"p99_ns\":{},\"ns\":[{list}]}}",
            stmts.len(),
            percentile(&times, 0.5),
            percentile(&times, 0.99)
        )?;
    }
    // delete one node, with what the design needs to keep the rest consistent
    let victim = g.g(g.labels / 3, 2);
    let vl = g.labels / 3;
    let del: Vec<(String, i64)> = match d {
        D::A => (0..g.types)
            .filter(|t| t % g.labels == vl || (t + 1) % g.labels == vl)
            .map(|t| {
                (
                    format!("DELETE FROM t{t} WHERE src = ?1 OR dst = ?1"),
                    victim,
                )
            })
            .chain([(format!("DELETE FROM l{vl} WHERE id = ?1"), victim)])
            .collect(),
        D::C | D::C2 => vec![("DELETE FROM _node WHERE nid = ?1".into(), victim)],
        _ => vec![("DELETE FROM node WHERE id = ?1".into(), victim)],
    };
    let (mut dvm, t2) = (0i64, Instant::now());
    for (sql, p) in &del {
        let mut st = c.prepare(sql)?;
        st.execute([p])?;
        dvm += i64::from(st.get_status(StatementStatus::VmStep));
    }
    writeln!(
        f,
        "{{{head},\"query\":\"delete\",\"k\":1,\"vm_steps\":{dvm},\"p50_ns\":{},\"p99_ns\":{},\"ns\":[{}],\"checksum\":0,\"peak_rss_kib\":{}}}",
        t2.elapsed().as_nanos(),
        t2.elapsed().as_nanos(),
        t2.elapsed().as_nanos(),
        peak_kib()
    )?;
    Ok(())
}
