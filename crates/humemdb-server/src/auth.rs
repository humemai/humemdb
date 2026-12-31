//! The checks in front of every route: `Host` and `Origin`, then the token.

use std::path::Path;

use axum::http::{HeaderMap, Uri, header};

/// What a token may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Write,
    Read,
}

pub struct Tokens {
    write: String,
    read: Option<String>,
}

impl Tokens {
    /// From the files or the environment; a new token when neither gives one, which is returned to
    /// be printed.
    pub fn load(
        file: Option<&Path>,
        read_file: Option<&Path>,
    ) -> Result<(Tokens, Option<String>), String> {
        let given = one(file, "HUMEMDB_TOKEN")?;
        let read = one(read_file, "HUMEMDB_READ_TOKEN")?;
        let new = match given {
            Some(_) => None,
            None => Some(random()?),
        };
        let write = given.or_else(|| new.clone()).expect("one of the two");
        if read.as_ref() == Some(&write) {
            return Err(
                "the read token and the token are the same: the read token would write".into(),
            );
        }
        Ok((Tokens { write, read }, new))
    }

    pub fn check(&self, headers: &HeaderMap) -> Option<Access> {
        let value = headers.get(header::AUTHORIZATION)?.as_bytes();
        let (scheme, token) = value.split_at(value.len().min(7));
        if !scheme.eq_ignore_ascii_case(b"bearer ") {
            return None;
        }
        if same(token, self.write.as_bytes()) {
            Some(Access::Write)
        } else if self
            .read
            .as_ref()
            .is_some_and(|r| same(token, r.as_bytes()))
        {
            Some(Access::Read)
        } else {
            None
        }
    }
}

fn one(file: Option<&Path>, variable: &str) -> Result<Option<String>, String> {
    let (text, from) = match file {
        Some(path) => (
            std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?,
            path.display().to_string(),
        ),
        None => match std::env::var(variable) {
            Ok(text) => (text, variable.to_owned()),
            Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(e) => return Err(format!("{variable}: {e}")),
        },
    };
    let token = text.trim();
    // what a header can carry
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!(
            "{from}: a token is printable ASCII without spaces, and not empty"
        ));
    }
    Ok(Some(token.to_owned()))
}

pub(crate) fn random() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("no random token: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Equal, in a time that does not tell how much of the token was right (its length it may tell).
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len()
        && std::hint::black_box(a.iter().zip(b).fold(0, |d, (x, y)| d | (x ^ y))) == 0
}

/// Whether the request names this server in `Host` and, where a browser sent one, comes from a
/// page of it (`Origin`). A page of another site that reaches a server on the local machine, also
/// through a DNS name that points at it, fails one of the two.
pub fn host_and_origin(headers: &HeaderMap, uri: &Uri, allowed: &[String]) -> bool {
    let ours = |authority: &str| {
        let name = name_of(authority);
        ["localhost", "127.0.0.1", "[::1]"]
            .into_iter()
            .chain(allowed.iter().map(String::as_str))
            .any(|a| a.eq_ignore_ascii_case(name))
    };
    let mut hosts = headers.get_all(header::HOST).iter();
    let (Some(host), None) = (hosts.next(), hosts.next()) else {
        return false;
    };
    if !host.to_str().is_ok_and(ours) || uri.authority().is_some_and(|a| !ours(a.as_str())) {
        return false;
    }
    headers.get_all(header::ORIGIN).iter().all(|origin| {
        origin.to_str().is_ok_and(|o| {
            o.strip_prefix("http://")
                .or_else(|| o.strip_prefix("https://"))
                .is_some_and(ours)
        })
    })
}

/// `example.org:80` without the port; `[::1]:80` keeps its brackets.
fn name_of(authority: &str) -> &str {
    match authority.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => authority,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_our_names_pass() {
        let check = |host: &str, origin: Option<&str>| {
            let mut h = HeaderMap::new();
            h.insert(header::HOST, host.parse().unwrap());
            if let Some(o) = origin {
                h.insert(header::ORIGIN, o.parse().unwrap());
            }
            host_and_origin(
                &h,
                &Uri::from_static("/health"),
                &["db.internal".to_owned()],
            )
        };
        for host in [
            "localhost",
            "LOCALHOST:8080",
            "127.0.0.1:1",
            "[::1]",
            "[::1]:8080",
            "db.internal:443",
        ] {
            assert!(check(host, None), "{host}");
        }
        for host in [
            "evil.example",
            "127.0.0.1.evil.example",
            "localhost.evil.example",
            "evil@localhost",
            "",
        ] {
            assert!(!check(host, None), "{host}");
        }
        assert!(check("localhost", Some("http://localhost:3000")));
        assert!(check("localhost", Some("https://db.internal")));
        for origin in [
            "null",
            "http://evil.example",
            "http://localhost.evil.example",
            "file://localhost",
            "localhost",
        ] {
            assert!(!check("localhost", Some(origin)), "{origin}");
        }
        assert!(!host_and_origin(
            &HeaderMap::new(),
            &Uri::from_static("/"),
            &[]
        ));
    }
}
