//! A hand-written `--key value` argument parser for the node binaries.

use std::collections::BTreeMap;
use std::str::FromStr;

/// Parsed `--key value` pairs (repeatable) and bare `--flag`s.
#[derive(Debug, Default)]
pub struct Args {
    vals: BTreeMap<String, Vec<String>>,
}

impl Args {
    /// Parse `argv[1..]`. `flags` names the options that take no value.
    pub fn parse(argv: impl Iterator<Item = String>, flags: &[&str]) -> Result<Args, String> {
        let mut a = Args::default();
        let mut it = argv;
        while let Some(k) = it.next() {
            let Some(name) = k.strip_prefix("--") else {
                return Err(format!("unexpected argument '{k}'"));
            };
            let v = if flags.contains(&name) {
                String::new()
            } else {
                it.next().ok_or_else(|| format!("--{name} needs a value"))?
            };
            a.vals.entry(name.to_owned()).or_default().push(v);
        }
        Ok(a)
    }

    /// Every value given for `--name`.
    #[must_use]
    pub fn all(&self, name: &str) -> &[String] {
        self.vals.get(name).map_or(&[], Vec::as_slice)
    }

    /// Whether `--name` was given.
    #[must_use]
    pub fn flag(&self, name: &str) -> bool {
        self.vals.contains_key(name)
    }

    /// The last value of `--name`, as a string.
    #[must_use]
    pub fn str(&self, name: &str) -> Option<&str> {
        self.vals
            .get(name)
            .and_then(|v| v.last())
            .map(String::as_str)
    }

    /// A required string.
    pub fn req(&self, name: &str) -> Result<&str, String> {
        self.str(name)
            .ok_or_else(|| format!("--{name} is required"))
    }

    /// An optional parsed value.
    pub fn opt<T: FromStr>(&self, name: &str) -> Result<Option<T>, String> {
        match self.str(name) {
            None => Ok(None),
            Some(s) => s
                .parse()
                .map(Some)
                .map_err(|_| format!("--{name}: cannot parse '{s}'")),
        }
    }

    /// A parsed value with a default.
    pub fn get<T: FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        Ok(self.opt(name)?.unwrap_or(default))
    }

    /// Reject any option not in `known`.
    pub fn only(&self, known: &[&str]) -> Result<(), String> {
        for k in self.vals.keys() {
            if !known.contains(&k.as_str()) {
                return Err(format!("unknown option --{k}"));
            }
        }
        Ok(())
    }
}

/// Parse `<point>:<n>` (`n ≥ 1`).
pub fn point(s: &str) -> Result<(String, u64), String> {
    let (p, n) = s
        .split_once(':')
        .ok_or_else(|| format!("'{s}' is not <point>:<n>"))?;
    let n: u64 = n.parse().map_err(|_| format!("'{s}': bad count"))?;
    if n == 0 {
        return Err(format!("'{s}': the count starts at 1"));
    }
    Ok((p.to_owned(), n))
}
