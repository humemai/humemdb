//! The designs added after the survey of #438: variants of B (properties as rows, integer-interned names, the
//! relation name as a property, the first label on the node, a second label on every node), C with the table id inside
//! the node id, a persistent adjacency table for B and C2, and B with superseded relationships (`valid_at`,
//! `invalid_at`) and a full or a partial index on the live ones. A design is its schema (`make_new`), its read
//! statements (`read_new`), its write statements (`write_new`), and the numbers it binds (`main.rs`, `num`).

use super::*;

pub const MASK: i64 = (1 << 40) - 1;
// the ids of the names of `b-intern`: keys, labels, relationship types
const KEYS: [&str; 6] = ["name", "alias", "kind", "ts", "conf", "tags"];

fn kid(col: &str) -> usize {
    KEYS.iter().position(|k| *k == col).unwrap() + 1
}
fn lid(label: &str) -> usize {
    101 + LABELS.iter().position(|k| *k == label).unwrap()
}
fn tid(t: &str) -> usize {
    201 + TYPES.iter().position(|k| k.0 == t).unwrap()
}

pub fn parse(s: &str) -> R<D> {
    Ok(match s {
        "b-eav" => D::BEav,
        "b-intern" => D::BIntern,
        "b-relprop" => D::BRelProp,
        "b-first" => D::BFirst,
        "b-ml" => D::BMl,
        "b-adj" => D::BAdj,
        "c-gid" => D::CGid,
        "c2-adj" => D::C2Adj,
        _ => {
            // b-sup-<percent superseded>[-full|-partial]
            let rest = s
                .strip_prefix("b-sup-")
                .ok_or_else(|| format!("unknown design {s}"))?;
            let (p, ix) = match rest.split_once('-') {
                Some((p, "full")) => (p, 1),
                Some((p, "partial")) => (p, 2),
                None => (rest, 0),
                _ => return Err(format!("unknown design {s}").into()),
            };
            D::BSup(p.parse()?, ix)
        }
    })
}

pub fn is_new(d: D) -> bool {
    !matches!(
        d,
        D::A | D::BJson | D::BJsonb | D::BGenStored | D::BGenVirtual | D::BTyped | D::C | D::C2
    )
}

pub fn applies(d: D, q: Q) -> bool {
    match d {
        D::BSup(..) => matches!(q, Q::Hop1 | Q::Hop2 | Q::AnyHop | Q::Hop1All),
        _ => q != Q::FilterJx && q != Q::Hop1All,
    }
}

/// The sort of index a `b-sup` run builds before its timed queries (the fixture has none on `src`).
pub fn prepare(c: &Connection, d: D) -> R<()> {
    if let D::BSup(_, ix) = d {
        match ix {
            1 => c.execute_batch("CREATE INDEX edge_src ON edge(src, type, dst)")?,
            2 => c.execute_batch(
                "CREATE INDEX edge_src ON edge(src, type, dst) WHERE invalid_at IS NULL",
            )?,
            _ => {}
        }
    }
    Ok(())
}

fn node_json_interned(r: &NodeRow) -> String {
    format!(
        "{{\"1\":\"{}\",\"2\":\"{}\",\"3\":\"{}\",\"4\":{},\"5\":{},\"6\":{}}}",
        r.name, r.alias, r.kind, r.ts, r.conf, r.tags
    )
}

pub fn make_new(d: D, n: i64, out: &str) -> R<()> {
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
        D::CGid => {
            for lb in LABELS {
                write!(ddl, "CREATE TABLE {lb} (_id INTEGER PRIMARY KEY, {cols});")?;
                write!(idx, "CREATE INDEX {lb}_name ON {lb}(name);")?;
            }
            for (t, _, _) in TYPES {
                write!(
                    ddl,
                    "CREATE TABLE {t} (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, weight REAL, ts INTEGER);"
                )?;
                write!(
                    idx,
                    "CREATE INDEX {t}_src ON {t}(src, dst); CREATE INDEX {t}_dst ON {t}(dst, src);"
                )?;
            }
        }
        D::C2Adj => {
            ddl += "CREATE TABLE _node (nid INTEGER PRIMARY KEY, tbl TEXT NOT NULL, key INTEGER NOT NULL, UNIQUE (tbl, key));";
            for lb in LABELS {
                write!(ddl, "CREATE TABLE {lb} (_id INTEGER PRIMARY KEY, {cols});")?;
                write!(idx, "CREATE INDEX {lb}_name ON {lb}(name);")?;
            }
            ddl += "CREATE TABLE _edge (eid INTEGER PRIMARY KEY, type TEXT NOT NULL, src INTEGER NOT NULL, dst INTEGER NOT NULL);";
            for (t, _, _) in TYPES {
                write!(
                    ddl,
                    "CREATE TABLE {t}_p (eid INTEGER PRIMARY KEY, weight REAL, ts INTEGER);"
                )?;
            }
            ddl += "CREATE TABLE adj_out (src INTEGER NOT NULL, type TEXT NOT NULL, dst INTEGER NOT NULL, eid INTEGER NOT NULL, PRIMARY KEY (src, type, dst, eid)) WITHOUT ROWID; CREATE TABLE adj_in (dst INTEGER NOT NULL, type TEXT NOT NULL, src INTEGER NOT NULL, eid INTEGER NOT NULL, PRIMARY KEY (dst, type, src, eid)) WITHOUT ROWID;";
        }
        _ => {
            let (node, label, edge) = match d {
                D::BEav => (
                    "id INTEGER PRIMARY KEY".to_owned(),
                    "node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL",
                    "type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), props TEXT NOT NULL",
                ),
                D::BIntern => (
                    "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props))".to_owned(),
                    "node_id INTEGER NOT NULL REFERENCES node (id), label INTEGER NOT NULL",
                    "type INTEGER NOT NULL, src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), props TEXT NOT NULL",
                ),
                D::BRelProp => (
                    "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props))".to_owned(),
                    "node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL",
                    "src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), props TEXT NOT NULL",
                ),
                D::BFirst => (
                    "id INTEGER PRIMARY KEY, label TEXT NOT NULL, props TEXT NOT NULL CHECK (json_valid(props))".to_owned(),
                    "node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL",
                    "type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), props TEXT NOT NULL",
                ),
                D::BSup(..) => (
                    "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props))".to_owned(),
                    "node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL",
                    "type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), props TEXT NOT NULL, valid_at INTEGER NOT NULL, invalid_at INTEGER",
                ),
                _ => (
                    "id INTEGER PRIMARY KEY, props TEXT NOT NULL CHECK (json_valid(props))".to_owned(),
                    "node_id INTEGER NOT NULL REFERENCES node (id), label TEXT NOT NULL",
                    "type TEXT NOT NULL, src INTEGER NOT NULL REFERENCES node (id), dst INTEGER NOT NULL REFERENCES node (id), props TEXT NOT NULL",
                ),
            };
            write!(
                ddl,
                "CREATE TABLE node ({node}); CREATE TABLE node_label ({label}, PRIMARY KEY (node_id, label)) WITHOUT ROWID; CREATE TABLE edge (id INTEGER PRIMARY KEY, {edge});"
            )?;
            idx += "CREATE INDEX node_label_label ON node_label(label, node_id);";
            match d {
                D::BEav => {
                    ddl += "CREATE TABLE prop (node_id INTEGER NOT NULL REFERENCES node (id), key TEXT NOT NULL, value, PRIMARY KEY (node_id, key)) WITHOUT ROWID;";
                    idx +=
                        "CREATE INDEX prop_name ON prop(key, value, node_id) WHERE key = 'name';";
                }
                D::BIntern => {
                    ddl += "CREATE TABLE dict (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);";
                    idx += "CREATE INDEX node_name ON node(props ->> '1');";
                }
                D::BRelProp => idx += "CREATE INDEX node_name ON node(props ->> 'name');",
                D::BFirst => {
                    idx += "CREATE INDEX node_label_first ON node(label, id); CREATE INDEX node_name ON node(props ->> 'name');"
                }
                _ => idx += "CREATE INDEX node_name ON node(props ->> 'name');",
            }
            match d {
                D::BRelProp => {
                    idx += "CREATE INDEX edge_src ON edge(src, props ->> 'name', dst); CREATE INDEX edge_dst ON edge(dst, props ->> 'name', src);"
                }
                D::BAdj => {
                    ddl += "CREATE TABLE adj_out (src INTEGER NOT NULL, type TEXT NOT NULL, dst INTEGER NOT NULL, eid INTEGER NOT NULL, PRIMARY KEY (src, type, dst, eid)) WITHOUT ROWID; CREATE TABLE adj_in (dst INTEGER NOT NULL, type TEXT NOT NULL, src INTEGER NOT NULL, eid INTEGER NOT NULL, PRIMARY KEY (dst, type, src, eid)) WITHOUT ROWID;";
                }
                D::BSup(..) => idx += "CREATE INDEX edge_dst ON edge(dst, type, src);",
                _ => {
                    idx += "CREATE INDEX edge_src ON edge(src, type, dst); CREATE INDEX edge_dst ON edge(dst, type, src);"
                }
            }
        }
    }
    c.execute_batch(&ddl)?;
    if d == D::BIntern {
        for (i, k) in KEYS.iter().enumerate() {
            c.execute("INSERT INTO dict VALUES (?1, ?2)", (i as i64 + 1, k))?;
        }
        for lb in LABELS {
            c.execute("INSERT INTO dict VALUES (?1, ?2)", (lid(lb) as i64, lb))?;
        }
        for (t, _, _) in TYPES {
            c.execute("INSERT INTO dict VALUES (?1, ?2)", (tid(t) as i64, t))?;
        }
    }
    c.execute_batch("BEGIN")?;
    for (li, lb) in LABELS.iter().enumerate() {
        for j in 0..l.cnt[li] {
            let g = l.g(li, j);
            let r = node_row(lb, g);
            match d {
                D::CGid => {
                    c.prepare_cached(&format!("INSERT INTO {lb} VALUES (?1,?2,?3,?4,?5,?6,?7)"))?
                        .execute((
                            l.key(li, g),
                            &r.name,
                            &r.alias,
                            &r.kind,
                            r.ts,
                            r.conf,
                            &r.tags,
                        ))?;
                }
                D::C2Adj => {
                    let key = l.key(li, g);
                    c.prepare_cached("INSERT INTO _node VALUES (?1,?2,?3)")?
                        .execute((g, lb, key))?;
                    c.prepare_cached(&format!("INSERT INTO {lb} VALUES (?1,?2,?3,?4,?5,?6,?7)"))?
                        .execute((key, &r.name, &r.alias, &r.kind, r.ts, r.conf, &r.tags))?;
                }
                _ => {
                    match d {
                        D::BEav => {
                            c.prepare_cached("INSERT INTO node VALUES (?1)")?
                                .execute((g,))?;
                            let mut p = c.prepare_cached("INSERT INTO prop VALUES (?1,?2,?3)")?;
                            p.execute((g, "name", &r.name))?;
                            p.execute((g, "alias", &r.alias))?;
                            p.execute((g, "kind", &r.kind))?;
                            p.execute((g, "ts", r.ts))?;
                            p.execute((g, "conf", r.conf))?;
                            p.execute((g, "tags", &r.tags))?;
                        }
                        D::BIntern => {
                            c.prepare_cached("INSERT INTO node VALUES (?1,?2)")?
                                .execute((g, node_json_interned(&r)))?;
                        }
                        D::BFirst => {
                            c.prepare_cached("INSERT INTO node VALUES (?1,?2,?3)")?
                                .execute((g, lb, node_json(&r)))?;
                        }
                        _ => {
                            c.prepare_cached("INSERT INTO node VALUES (?1,?2)")?
                                .execute((g, node_json(&r)))?;
                        }
                    }
                    match d {
                        D::BIntern => {
                            c.prepare_cached("INSERT INTO node_label VALUES (?1,?2)")?
                                .execute((g, lid(lb) as i64))?;
                        }
                        D::BFirst => {
                            // the first label is on the node; the second is the only row here
                            c.prepare_cached("INSERT INTO node_label VALUES (?1,'entity')")?
                                .execute((g,))?;
                        }
                        D::BMl => {
                            c.prepare_cached("INSERT INTO node_label VALUES (?1,?2)")?
                                .execute((g, lb))?;
                            c.prepare_cached("INSERT INTO node_label VALUES (?1,'entity')")?
                                .execute((g,))?;
                        }
                        _ => {
                            c.prepare_cached("INSERT INTO node_label VALUES (?1,?2)")?
                                .execute((g, lb))?;
                        }
                    }
                }
            }
        }
    }
    let mut eid = 0i64;
    let pct = if let D::BSup(p, _) = d {
        i64::from(p)
    } else {
        0
    };
    for (t, (tn, _, _)) in TYPES.iter().enumerate() {
        edges(&l, t, |s, dd, w, ts| {
            eid += 1;
            match d {
                D::CGid => {
                    let (sl, dl) = (TYPES[t].1 as i64, TYPES[t].2 as i64);
                    let gid = |li: i64, g: i64| (li << 40) | (g - l.base[li as usize]);
                    c.prepare_cached(&format!("INSERT INTO {tn} VALUES (?1,?2,?3,?4,?5)"))?
                        .execute((eid, gid(sl, s), gid(dl, dd), w, ts))?;
                }
                D::C2Adj => {
                    c.prepare_cached("INSERT INTO _edge VALUES (?1,?2,?3,?4)")?
                        .execute((eid, tn, s, dd))?;
                    c.prepare_cached(&format!("INSERT INTO {tn}_p VALUES (?1,?2,?3)"))?
                        .execute((eid, w, ts))?;
                }
                D::BIntern => {
                    c.prepare_cached("INSERT INTO edge VALUES (?1,?2,?3,?4,?5)")?
                        .execute((eid, tid(tn) as i64, s, dd, jprops(w, ts)))?;
                }
                D::BRelProp => {
                    c.prepare_cached("INSERT INTO edge VALUES (?1,?2,?3,?4)")?
                        .execute((
                            eid,
                            s,
                            dd,
                            format!("{{\"name\":\"{tn}\",\"weight\":{w},\"ts\":{ts}}}"),
                        ))?;
                }
                D::BSup(..) => {
                    let inval: Option<i64> =
                        (mix(eid, 200) % 100 < pct as u64).then_some(ts + 1000);
                    c.prepare_cached("INSERT INTO edge VALUES (?1,?2,?3,?4,?5,?6,?7)")?
                        .execute((eid, tn, s, dd, jprops(w, ts), ts, inval))?;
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
    if matches!(d, D::BAdj | D::C2Adj) {
        let e = if d == D::BAdj { "edge" } else { "_edge" };
        let id = if d == D::BAdj { "id" } else { "eid" };
        c.execute_batch(&format!(
            "INSERT INTO adj_out SELECT src, type, dst, {id} FROM {e} ORDER BY src, type, dst, {id}; INSERT INTO adj_in SELECT dst, type, src, {id} FROM {e} ORDER BY dst, type, src, {id};"
        ))?;
    }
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

// --- statements ----------------------------------------------------------------------------------------------

fn lj(d: D, t: &str, label: &str) -> String {
    match d {
        D::BFirst => String::new(),
        D::BIntern => format!(
            "JOIN node_label l{t} ON l{t}.node_id = {t}.id AND l{t}.label = {}",
            lid(label)
        ),
        _ => format!("JOIN node_label l{t} ON l{t}.node_id = {t}.id AND l{t}.label = '{label}'"),
    }
}
fn lw(d: D, t: &str, label: &str) -> String {
    if d == D::BFirst {
        format!("{t}.label = '{label}'")
    } else {
        "1 = 1".into()
    }
}
fn pp(d: D, t: &str, col: &str) -> String {
    match d {
        D::BEav => format!("(SELECT value FROM prop WHERE node_id = {t}.id AND key = '{col}')"),
        D::BIntern => format!("{t}.props ->> '{}'", kid(col)),
        _ => format!("{t}.props ->> '{col}'"),
    }
}
fn etp(d: D, e: &str, tn: &str) -> String {
    match d {
        D::BIntern => format!("{e}.type = {}", tid(tn)),
        D::BRelProp => format!("{e}.props ->> 'name' = '{tn}'"),
        _ => format!("{e}.type = '{tn}'"),
    }
}
fn ef(d: D) -> &'static str {
    if d == D::BAdj { "adj_out" } else { "edge" }
}
fn live(d: D, e: &str) -> String {
    if matches!(d, D::BSup(..)) {
        format!(" AND {e}.invalid_at IS NULL")
    } else {
        String::new()
    }
}
fn slj(d: D, label: &str) -> String {
    match d {
        D::BFirst => format!("JOIN node ls ON ls.id = e.src AND ls.label = '{label}'"),
        D::BIntern => format!(
            "JOIN node_label ls ON ls.node_id = e.src AND ls.label = {}",
            lid(label)
        ),
        _ => format!("JOIN node_label ls ON ls.node_id = e.src AND ls.label = '{label}'"),
    }
}

pub fn read_new(d: D, q: Q, l: &Layout) -> String {
    if d == D::C2Adj {
        return read_sql(D::C2, q, l).replace("_edge ", "adj_out ");
    }
    if d == D::CGid {
        let m = MASK;
        let b = l.base;
        return match q {
            Q::Point => "SELECT name, ts, kind FROM message WHERE _id = ?1".into(),
            Q::LabelCount => "SELECT count(*) FROM fact".into(),
            Q::FilterIdx => "SELECT ts FROM message WHERE name = ?1".into(),
            Q::FilterNoIdx => "SELECT ts FROM message WHERE alias = ?1".into(),
            Q::Hop1 => format!("SELECT m.name FROM sent e JOIN message m ON m._id = (e.dst & {m}) WHERE e.src = ?1"),
            Q::Hop2 => format!("SELECT DISTINCT s.name FROM sent e1 JOIN in_session e2 ON e2.src = e1.dst JOIN session s ON s._id = (e2.dst & {m}) WHERE e1.src = ?1"),
            Q::AnyHop => format!("SELECT 'sent', {} + (dst & {m}) FROM sent WHERE src = ?1 UNION ALL SELECT 'knows', {} + (dst & {m}) FROM knows WHERE src = ?1", b[2], b[0]),
            Q::Path13 => "WITH RECURSIVE r(id, d) AS (SELECT dst, 1 FROM knows WHERE src = ?1 UNION SELECT k.dst, r.d + 1 FROM r JOIN knows k ON k.src = r.id WHERE r.d < 3) SELECT count(DISTINCT id) FROM r".into(),
            _ => String::new(),
        };
    }
    let (n, m, s) = (|t: &str| pp(d, t, "name"), "m", "s");
    match q {
        Q::Point => format!(
            "SELECT {}, {}, {} FROM node n {} WHERE n.id = ?1 AND {}",
            pp(d, "n", "name"),
            pp(d, "n", "ts"),
            pp(d, "n", "kind"),
            lj(d, "n", "message"),
            lw(d, "n", "message")
        ),
        Q::LabelCount => match d {
            D::BFirst => "SELECT count(*) FROM node WHERE label = 'fact'".into(),
            D::BIntern => format!(
                "SELECT count(*) FROM node_label WHERE label = {}",
                lid("fact")
            ),
            _ => "SELECT count(*) FROM node_label WHERE label = 'fact'".into(),
        },
        Q::FilterIdx | Q::FilterNoIdx => {
            let col = if q == Q::FilterIdx { "name" } else { "alias" };
            if d == D::BEav {
                format!(
                    "SELECT {} FROM node n {} JOIN prop pf ON pf.node_id = n.id AND pf.key = '{col}' AND pf.value = ?1",
                    pp(d, "n", "ts"),
                    lj(d, "n", "message")
                )
            } else {
                format!(
                    "SELECT {} FROM node n {} WHERE {} = ?1 AND {}",
                    pp(d, "n", "ts"),
                    lj(d, "n", "message"),
                    pp(d, "n", col),
                    lw(d, "n", "message")
                )
            }
        }
        Q::Hop1 | Q::Hop1All => {
            let lv = if q == Q::Hop1 {
                live(d, "e")
            } else {
                String::new()
            };
            format!(
                "SELECT {} FROM {} e {} JOIN node m ON m.id = e.dst {} WHERE e.src = ?1 AND {} AND {}{lv}",
                n(m),
                ef(d),
                slj(d, "person"),
                lj(d, "m", "message"),
                etp(d, "e", "sent"),
                lw(d, "m", "message")
            )
        }
        Q::Hop2 => format!(
            "SELECT DISTINCT {} FROM {} e1 JOIN {} e2 ON e2.src = e1.dst AND {}{} JOIN node s ON s.id = e2.dst {} WHERE e1.src = ?1 AND {}{} AND {}",
            n(s),
            ef(d),
            ef(d),
            etp(d, "e2", "in_session"),
            live(d, "e2"),
            lj(d, "s", "session"),
            etp(d, "e1", "sent"),
            live(d, "e1"),
            lw(d, "s", "session")
        ),
        Q::AnyHop => match d {
            D::BIntern => format!(
                "SELECT t.name, e.dst FROM edge e JOIN dict t ON t.id = e.type {} WHERE e.src = ?1",
                slj(d, "person")
            ),
            D::BRelProp => format!(
                "SELECT e.props ->> 'name', e.dst FROM edge e {} WHERE e.src = ?1",
                slj(d, "person")
            ),
            _ => format!(
                "SELECT e.type, e.dst FROM {} e {} WHERE e.src = ?1{}",
                ef(d),
                slj(d, "person"),
                live(d, "e")
            ),
        },
        Q::Path13 => format!(
            "WITH RECURSIVE r(id, d) AS (SELECT e.dst, 1 FROM {0} e WHERE e.src = ?1 AND {1} UNION SELECT k.dst, r.d + 1 FROM r JOIN {0} k ON k.src = r.id AND {2} WHERE r.d < 3) SELECT count(DISTINCT id) FROM r",
            ef(d),
            etp(d, "e", "knows"),
            etp(d, "k", "knows")
        ),
        _ => String::new(),
    }
}

pub fn write_new(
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
    let eid = 1_000_000_000 + i;
    let mkey = l.cnt[2] + 1 + i;
    let props = format!(
        "{{\"name\":\"{}\",\"alias\":\"{}\",\"kind\":\"{}\",\"ts\":{},\"conf\":{}}}",
        r.name, r.alias, r.kind, r.ts, r.conf
    );
    let iprops = format!(
        "{{\"1\":\"{}\",\"2\":\"{}\",\"3\":\"{}\",\"4\":{},\"5\":{}}}",
        r.name, r.alias, r.kind, r.ts, r.conf
    );
    match (q, d) {
        (Q::Insert, D::CGid) => {
            let skey = session - l.base[1];
            vec![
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
                (
                    "INSERT INTO in_session VALUES (?1,?2,?3,?4,?5)".into(),
                    vec![
                        int(eid),
                        int((2 << 40) | mkey),
                        int((1 << 40) | skey),
                        SV::Real(w),
                        int(ets),
                    ],
                ),
            ]
        }
        (Q::Insert, D::C2Adj) => vec![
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
            (
                "INSERT INTO _edge VALUES (?1,'in_session',?2,?3)".into(),
                vec![int(eid), int(g), int(session)],
            ),
            (
                "INSERT INTO in_session_p VALUES (?1,?2,?3)".into(),
                vec![int(eid), SV::Real(w), int(ets)],
            ),
            (
                "INSERT INTO adj_out VALUES (?1,'in_session',?2,?3)".into(),
                vec![int(g), int(session), int(eid)],
            ),
            (
                "INSERT INTO adj_in VALUES (?1,'in_session',?2,?3)".into(),
                vec![int(session), int(g), int(eid)],
            ),
        ],
        (Q::Insert, _) => {
            let mut v: Vec<(String, Vec<SV>)> = Vec::new();
            match d {
                D::BEav => {
                    v.push(("INSERT INTO node VALUES (?1)".into(), vec![int(g)]));
                    for (k, val) in [
                        ("name", t(&r.name)),
                        ("alias", t(&r.alias)),
                        ("kind", t(&r.kind)),
                        ("ts", int(r.ts)),
                        ("conf", SV::Real(r.conf)),
                    ] {
                        v.push((
                            "INSERT INTO prop VALUES (?1,?2,?3)".into(),
                            vec![int(g), t(k), val],
                        ));
                    }
                }
                D::BIntern => v.push((
                    "INSERT INTO node VALUES (?1,?2)".into(),
                    vec![int(g), t(&iprops)],
                )),
                D::BFirst => v.push((
                    "INSERT INTO node VALUES (?1,'message',?2)".into(),
                    vec![int(g), t(&props)],
                )),
                _ => v.push((
                    "INSERT INTO node VALUES (?1,?2)".into(),
                    vec![int(g), t(&props)],
                )),
            }
            match d {
                D::BIntern => v.push((
                    "INSERT INTO node_label VALUES (?1,?2)".into(),
                    vec![int(g), int(lid("message") as i64)],
                )),
                D::BFirst => v.push((
                    "INSERT INTO node_label VALUES (?1,'entity')".into(),
                    vec![int(g)],
                )),
                D::BMl => {
                    v.push((
                        "INSERT INTO node_label VALUES (?1,'message')".into(),
                        vec![int(g)],
                    ));
                    v.push((
                        "INSERT INTO node_label VALUES (?1,'entity')".into(),
                        vec![int(g)],
                    ));
                }
                _ => v.push((
                    "INSERT INTO node_label VALUES (?1,'message')".into(),
                    vec![int(g)],
                )),
            }
            match d {
                D::BIntern => v.push((
                    "INSERT INTO edge VALUES (?1,?2,?3,?4,?5)".into(),
                    vec![
                        int(eid),
                        int(tid("in_session") as i64),
                        int(g),
                        int(session),
                        t(&jprops(w, ets)),
                    ],
                )),
                D::BRelProp => v.push((
                    "INSERT INTO edge VALUES (?1,?2,?3,?4)".into(),
                    vec![
                        int(eid),
                        int(g),
                        int(session),
                        t(&format!(
                            "{{\"name\":\"in_session\",\"weight\":{w},\"ts\":{ets}}}"
                        )),
                    ],
                )),
                _ => v.push((
                    "INSERT INTO edge VALUES (?1,'in_session',?2,?3,?4)".into(),
                    vec![int(eid), int(g), int(session), t(&jprops(w, ets))],
                )),
            }
            if d == D::BAdj {
                v.push((
                    "INSERT INTO adj_out VALUES (?1,'in_session',?2,?3)".into(),
                    vec![int(g), int(session), int(eid)],
                ));
                v.push((
                    "INSERT INTO adj_in VALUES (?1,'in_session',?2,?3)".into(),
                    vec![int(session), int(g), int(eid)],
                ));
            }
            v
        }
        (Q::Update, D::CGid | D::C2Adj) => vec![(
            "UPDATE message SET ts = ?2 WHERE _id = ?1".into(),
            vec![int(l.key(2, target)), int(new_ts)],
        )],
        (Q::Update, D::BEav) => vec![(
            "UPDATE prop SET value = ?2 WHERE node_id = ?1 AND key = 'ts'".into(),
            vec![int(target), int(new_ts)],
        )],
        (Q::Update, D::BIntern) => vec![(
            "UPDATE node SET props = json_set(props, '$.\"4\"', ?2) WHERE id = ?1".into(),
            vec![int(target), int(new_ts)],
        )],
        (Q::Update, _) => vec![(
            "UPDATE node SET props = json_set(props, '$.ts', ?2) WHERE id = ?1".into(),
            vec![int(target), int(new_ts)],
        )],
        _ => vec![],
    }
}
