//! Made statements: every pair of operators without brackets, random flat expressions, and mutants of
//! real statements (most are not valid SQL, which is the point).

pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as usize
    }
    fn pick<'a>(&mut self, v: &[&'a str]) -> &'a str {
        v[self.below(v.len())]
    }
}

const PREFIX: [&str; 6] = [
    "NOT",
    "-",
    "+",
    "~",
    "EXISTS (SELECT 1) =",
    "NOT EXISTS (SELECT 1) AND",
];
const BINARY: [&str; 31] = [
    "OR",
    "AND",
    "=",
    "==",
    "!=",
    "<>",
    "IS",
    "IS NOT",
    "IS DISTINCT FROM",
    "IS NOT DISTINCT FROM",
    "LIKE",
    "NOT LIKE",
    "GLOB",
    "NOT GLOB",
    "MATCH",
    "REGEXP",
    "<",
    ">",
    "<=",
    ">=",
    "&",
    "|",
    "<<",
    ">>",
    "+",
    "-",
    "*",
    "/",
    "%",
    "||",
    "->>",
];
const SUFFIX: [&str; 11] = [
    "ISNULL",
    "NOTNULL",
    "NOT NULL",
    "COLLATE nocase",
    "ESCAPE '!'",
    "IS NULL",
    "IN (b, c)",
    "NOT IN (1, 2)",
    "IN u",
    "BETWEEN b AND c",
    "NOT BETWEEN b AND c",
];
const ATOM: [&str; 11] = [
    "a",
    "b",
    "c",
    "d",
    "e",
    "f",
    "1",
    "'a'",
    "NULL",
    "1.5",
    "9223372036854775808",
];

pub fn operator_pairs() -> Vec<String> {
    let mut out = Vec::new();
    let mut add = |e: String| out.push(format!("SELECT {e} FROM t"));
    let mut bin: Vec<&str> = BINARY.to_vec();
    bin.push("->");
    for x in &bin {
        for y in &bin {
            add(format!("a {x} b {y} c"));
        }
        for p in PREFIX {
            add(format!("{p} a {x} b"));
            add(format!("a {x} {p} b"));
        }
        for s in SUFFIX {
            add(format!("a {x} b {s}"));
            add(format!("a {s} {x} d"));
        }
        add(format!("a BETWEEN b {x} c AND d"));
        add(format!("a BETWEEN b AND c {x} d"));
        add(format!("a {x} b BETWEEN c AND d"));
        add(format!("a LIKE b ESCAPE c {x} d"));
        add(format!("a {x} CASE b WHEN c THEN d END {x} e"));
    }
    for p in PREFIX {
        for q in PREFIX {
            add(format!("{p} {q} a"));
        }
        for s in SUFFIX {
            add(format!("{p} a {s}"));
        }
    }
    for s in SUFFIX {
        for t in SUFFIX {
            add(format!("a {s} {t}"));
        }
    }
    out
}

pub fn flat_expressions(seed: u64, n: usize) -> Vec<String> {
    let mut g = Rng(seed);
    (0..n)
        .map(|_| {
            let mut e = String::new();
            for i in 0..2 + g.below(5) {
                if i > 0 {
                    e.push_str(g.pick(&BINARY));
                    e.push(' ');
                }
                while g.below(6) == 0 {
                    e.push_str(g.pick(&PREFIX[..4]));
                    e.push(' ');
                }
                e.push_str(g.pick(&ATOM));
                e.push(' ');
                while g.below(6) == 0 {
                    e.push_str(g.pick(&SUFFIX));
                    e.push(' ');
                }
            }
            format!("SELECT {e}FROM t")
        })
        .collect()
}

fn tokens(sql: &str) -> Vec<String> {
    let c: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        let start = i;
        let x = c[i];
        if x.is_whitespace() {
            i += 1;
            continue;
        }
        if matches!(x, '\'' | '"' | '`') {
            i += 1;
            while i < c.len() && c[i] != x {
                i += 1;
            }
            i = (i + 1).min(c.len());
        } else if x.is_alphanumeric() || x == '_' {
            while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_' || c[i] == '.') {
                i += 1;
            }
        } else {
            let two: String = c[i..(i + 3).min(c.len())].iter().collect();
            let len = [
                "->>", "->", "||", "<=", ">=", "==", "!=", "<>", "<<", ">>", "--", "/*",
            ]
            .iter()
            .find(|o| two.starts_with(**o))
            .map_or(1, |o| o.len());
            i += len;
        }
        out.push(c[start..i].iter().collect());
    }
    out
}

const WORDS: [&str; 62] = [
    "SELECT", "FROM", "WHERE", "NOT", "AND", "OR", "IS", "NULL", "IN", "LIKE", "BETWEEN", "CASE",
    "WHEN", "THEN", "END", "ELSE", "AS", "ON", "JOIN", "LEFT", "OUTER", "NATURAL", "USING",
    "ORDER", "GROUP", "BY", "HAVING", "LIMIT", "OFFSET", "UNION", "ALL", "DISTINCT", "EXISTS",
    "CAST", "COLLATE", "ESCAPE", "ISNULL", "NOTNULL", "OVER", "FILTER", "WINDOW", "WITH", "VALUES",
    "(", ")", "(", ")", ",", ",", ".", "*", "=", "<", "-", "+", "~", "||", "'x'", "1", "x",
    "\"y\"", "?",
];

pub fn mutants(sql: &str, g: &mut Rng, n: usize) -> Vec<String> {
    let base = tokens(sql);
    if base.len() < 2 || base.iter().any(|t| t == "--" || t == "/*") {
        return Vec::new();
    }
    (0..n)
        .map(|_| {
            let mut t = base.clone();
            for _ in 0..1 + g.below(2) {
                let i = g.below(t.len());
                match g.below(5) {
                    0 if t.len() > 2 => {
                        t.remove(i);
                    }
                    1 => {
                        let x = t[i].clone();
                        t.insert(i, x);
                    }
                    2 => {
                        let j = (i + 1) % t.len();
                        t.swap(i, j);
                    }
                    3 => t[i] = g.pick(&WORDS).to_string(),
                    _ => t.insert(i, g.pick(&WORDS).to_string()),
                }
            }
            t.join(" ")
        })
        .collect()
}
