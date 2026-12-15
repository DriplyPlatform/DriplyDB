//! Server configuration: which file, what may be read, and the hard limits.
//!
//! Comes from a JSON config file (`--config`), command-line flags, or both; flags win.
//! Secrets are never part of the config: an encryption key is read from a key file
//! or a passphrase from an environment variable the operator names, and neither can
//! be supplied by an MCP client.

use driply_storage::Encryption;
use driply_types::{Error, Result};
use serde::Deserialize;
use std::path::PathBuf;

/// Ceilings no configuration can raise. They keep one tool call cheap whatever the
/// operator types.
pub const CEILING_ROWS: usize = 1_000;
pub const CEILING_BYTES: usize = 4 * 1024 * 1024;
pub const CEILING_TIMEOUT_MS: u64 = 60_000;
pub const CEILING_QUERY_SCAN_ROWS: usize = 100_000;

pub const USAGE: &str = "\
usage: driply-mcp --db FILE [options]
       driply-mcp --config FILE.json [options]

A read-only Model Context Protocol server over one DriplyDB file (redb backend),
speaking MCP over stdin/stdout. Register it with your MCP client (see README.md);
it is not meant to be typed at.

What may be read (nothing is readable unless you say so):
  --collection NAME     allow this collection (repeatable); `_memory` enables recall_memory
  --all-collections     allow every collection, `_memory` included
  --stream NAME         allow this event stream (repeatable)
  --all-streams         allow every stream
  --workspace N         refuse to start unless the file belongs to workspace N (repeatable)

Encrypted databases (the key never comes from the MCP client):
  --key-file FILE       32 raw bytes or 64 hex characters
  --passphrase-env VAR  read the passphrase from environment variable VAR

Limits (each call; values above the built-in ceilings are refused):
  --max-rows N          rows per answer (default 100, ceiling 1000)
  --max-bytes N         JSON bytes per answer (default 65536, ceiling 4194304)
  --timeout-ms N        time per call (default 5000, ceiling 60000)
  --max-query-scan N    records one DriplyQL query may read (default 10000, ceiling 100000)

Other:
  --verify / --no-verify  check the whole file on open (default: files under 256 MiB)
  --config FILE.json      the same settings as JSON, for example
                          {\"database\": \"/data/agents.drip\", \"collections\": [\"notes\", \"_memory\"],
                           \"streams\": [\"events\"], \"limits\": {\"max_rows\": 50}}
  --help";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub timeout_ms: u64,
    pub max_query_scan_rows: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits { max_rows: 100, max_bytes: 64 * 1024, timeout_ms: 5_000, max_query_scan_rows: 10_000 }
    }
}

impl Limits {
    fn check(&self) -> Result<()> {
        let bad = |what: &str, v: String, ceil: String| {
            Err(Error::invalid(format!("{what} {v} is outside 1..={ceil} (the built-in ceiling)")))
        };
        if self.max_rows == 0 || self.max_rows > CEILING_ROWS {
            return bad("max_rows", self.max_rows.to_string(), CEILING_ROWS.to_string());
        }
        if self.max_bytes < 1024 || self.max_bytes > CEILING_BYTES {
            return Err(Error::invalid(format!("max_bytes {} is outside 1024..={CEILING_BYTES}", self.max_bytes)));
        }
        if self.timeout_ms == 0 || self.timeout_ms > CEILING_TIMEOUT_MS {
            return bad("timeout_ms", self.timeout_ms.to_string(), CEILING_TIMEOUT_MS.to_string());
        }
        if self.max_query_scan_rows == 0 || self.max_query_scan_rows > CEILING_QUERY_SCAN_ROWS {
            return bad("max_query_scan", self.max_query_scan_rows.to_string(), CEILING_QUERY_SCAN_ROWS.to_string());
        }
        Ok(())
    }
}

/// Names a caller may read. `None` means "all".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Allow {
    pub collections: Option<Vec<String>>,
    pub streams: Option<Vec<String>>,
}

impl Allow {
    pub fn collection(&self, name: &str) -> bool {
        self.collections.as_ref().is_none_or(|l| l.iter().any(|c| c == name))
    }
    pub fn stream(&self, name: &str) -> bool {
        self.streams.as_ref().is_none_or(|l| l.iter().any(|s| s == name))
    }
}

pub struct Config {
    pub database: PathBuf,
    pub workspaces: Option<Vec<u64>>,
    pub allow: Allow,
    pub limits: Limits,
    pub encryption: Option<Encryption>,
    pub verify: Option<bool>,
}

/// The JSON config file. Unknown fields are errors, so a typo is not silently ignored.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    database: Option<PathBuf>,
    workspaces: Option<Vec<u64>>,
    collections: Option<Vec<String>>,
    #[serde(default)]
    all_collections: bool,
    streams: Option<Vec<String>>,
    #[serde(default)]
    all_streams: bool,
    key_file: Option<PathBuf>,
    passphrase_env: Option<String>,
    verify: Option<bool>,
    limits: Option<FileLimits>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct FileLimits {
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
    timeout_ms: Option<u64>,
    max_query_scan: Option<usize>,
}

/// What parsing the command line produced.
pub enum Parsed {
    Run(Box<Config>),
    Help,
}

enum List {
    Unset,
    All,
    Named(Vec<String>),
}

impl List {
    fn add(&mut self, name: String) {
        match self {
            List::Named(v) => v.push(name),
            List::All => {}
            List::Unset => *self = List::Named(vec![name]),
        }
    }
    fn into_allow(self) -> Option<Vec<String>> {
        match self {
            List::All => None,
            List::Named(v) => Some(v),
            List::Unset => Some(Vec::new()),
        }
    }
}

fn number<T: std::str::FromStr>(flag: &str, v: &str) -> Result<T> {
    v.parse().map_err(|_| Error::invalid(format!("{flag} needs a non-negative integer, got {v:?}")))
}

/// Parse command-line arguments (without the program name).
pub fn parse_args(args: &[String]) -> Result<Parsed> {
    let mut file = FileConfig::default();
    let mut it = args.iter();
    // First pass: load --config so that flags given after it override it.
    let mut rest: Vec<(String, Option<String>)> = Vec::new();
    while let Some(arg) = it.next() {
        let takes_value = matches!(
            arg.as_str(),
            "--db"
                | "--config"
                | "--collection"
                | "--stream"
                | "--workspace"
                | "--key-file"
                | "--passphrase-env"
                | "--max-rows"
                | "--max-bytes"
                | "--timeout-ms"
                | "--max-query-scan"
        );
        let value = if takes_value {
            Some(it.next().ok_or_else(|| Error::invalid(format!("{arg} needs a value")))?.clone())
        } else {
            None
        };
        match arg.as_str() {
            "--help" | "-h" => return Ok(Parsed::Help),
            "--config" => {
                let path = value.unwrap_or_default();
                let text = std::fs::read_to_string(&path)
                    .map_err(|e| Error::Io(format!("cannot read config file {path}: {e}")))?;
                file = serde_json::from_str(&text)
                    .map_err(|e| Error::invalid(format!("config file {path} is not valid: {e}")))?;
            }
            _ => rest.push((arg.clone(), value)),
        }
    }

    let mut database = file.database;
    let mut workspaces = file.workspaces;
    let mut collections =
        if file.all_collections { List::All } else { file.collections.map_or(List::Unset, List::Named) };
    let mut streams = if file.all_streams { List::All } else { file.streams.map_or(List::Unset, List::Named) };
    let mut key_file = file.key_file;
    let mut passphrase_env = file.passphrase_env;
    let mut verify = file.verify;
    let fl = file.limits.unwrap_or_default();
    let d = Limits::default();
    let mut limits = Limits {
        max_rows: fl.max_rows.unwrap_or(d.max_rows),
        max_bytes: fl.max_bytes.unwrap_or(d.max_bytes),
        timeout_ms: fl.timeout_ms.unwrap_or(d.timeout_ms),
        max_query_scan_rows: fl.max_query_scan.unwrap_or(d.max_query_scan_rows),
    };

    for (flag, value) in rest {
        let v = value.unwrap_or_default();
        match flag.as_str() {
            "--db" => database = Some(PathBuf::from(v)),
            "--collection" => collections.add(v),
            "--all-collections" => collections = List::All,
            "--stream" => streams.add(v),
            "--all-streams" => streams = List::All,
            "--workspace" => workspaces.get_or_insert_with(Vec::new).push(number(&flag, &v)?),
            "--key-file" => key_file = Some(PathBuf::from(v)),
            "--passphrase-env" => passphrase_env = Some(v),
            "--max-rows" => limits.max_rows = number(&flag, &v)?,
            "--max-bytes" => limits.max_bytes = number(&flag, &v)?,
            "--timeout-ms" => limits.timeout_ms = number(&flag, &v)?,
            "--max-query-scan" => limits.max_query_scan_rows = number(&flag, &v)?,
            "--verify" => verify = Some(true),
            "--no-verify" => verify = Some(false),
            other => return Err(Error::invalid(format!("unknown option {other:?} (see --help)"))),
        }
    }

    let database = database.ok_or_else(|| Error::invalid("no database given: use --db FILE or a config file"))?;
    limits.check()?;
    let allow = Allow { collections: collections.into_allow(), streams: streams.into_allow() };
    if allow.collections.as_ref().is_some_and(|c| c.is_empty()) && allow.streams.as_ref().is_some_and(|s| s.is_empty())
    {
        return Err(Error::invalid(
            "nothing is allowed: give --collection NAME / --all-collections and/or --stream NAME / --all-streams",
        ));
    }
    let encryption = match (key_file, passphrase_env) {
        (Some(_), Some(_)) => return Err(Error::invalid("give only one of key_file and passphrase_env")),
        (Some(path), None) => Some(key_from_file(&path)?),
        (None, Some(var)) => Some(passphrase_from_env(&var)?),
        (None, None) => None,
    };
    Ok(Parsed::Run(Box::new(Config { database, workspaces, allow, limits, encryption, verify })))
}

/// Same format as the driply CLI: 32 raw bytes or 64 hex characters.
fn key_from_file(path: &std::path::Path) -> Result<Encryption> {
    let shown = path.display();
    let bytes = std::fs::read(path).map_err(|e| Error::Io(format!("cannot read key file {shown}: {e}")))?;
    let text = String::from_utf8_lossy(&bytes);
    let hex = text.trim();
    let key: [u8; 32] = if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut k = [0u8; 32];
        for (i, byte) in k.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap_or(0);
        }
        k
    } else if bytes.len() == 32 {
        bytes.as_slice().try_into().unwrap_or([0; 32])
    } else {
        return Err(Error::invalid(format!("key file {shown} must hold 32 raw bytes or 64 hexadecimal characters")));
    };
    Ok(Encryption::raw_key(key))
}

fn passphrase_from_env(var: &str) -> Result<Encryption> {
    match std::env::var(var) {
        Ok(p) if !p.is_empty() => Ok(Encryption::passphrase(p)),
        Ok(_) => Err(Error::invalid(format!("environment variable {var} is empty"))),
        Err(_) => Err(Error::invalid(format!("environment variable {var} is not set"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }
    fn run(a: &[&str]) -> Result<Config> {
        match parse_args(&args(a))? {
            Parsed::Run(c) => Ok(*c),
            Parsed::Help => panic!("help"),
        }
    }

    #[test]
    fn nothing_is_readable_unless_allowed() {
        assert!(run(&["--db", "x.drip"]).is_err());
        let c = run(&["--db", "x.drip", "--collection", "notes"]).unwrap();
        assert!(c.allow.collection("notes"));
        assert!(!c.allow.collection("secrets"));
        assert!(!c.allow.stream("events"), "streams stay closed when only collections are named");
        let c = run(&["--db", "x.drip", "--all-collections"]).unwrap();
        assert!(c.allow.collection("anything"));
    }

    #[test]
    fn limits_above_the_ceilings_are_refused() {
        assert!(run(&["--db", "x", "--all-collections", "--max-rows", "1001"]).is_err());
        assert!(run(&["--db", "x", "--all-collections", "--max-rows", "0"]).is_err());
        assert!(run(&["--db", "x", "--all-collections", "--timeout-ms", "600000"]).is_err());
        assert!(run(&["--db", "x", "--all-collections", "--max-bytes", "99999999"]).is_err());
        assert_eq!(run(&["--db", "x", "--all-collections", "--max-rows", "1000"]).unwrap().limits.max_rows, 1000);
    }

    #[test]
    fn unknown_flags_and_missing_values_are_errors() {
        assert!(run(&["--db", "x", "--all-collections", "--write"]).is_err());
        assert!(run(&["--db"]).is_err());
        assert!(run(&["--db", "x", "--all-collections", "--key-file", "k", "--passphrase-env", "P"]).is_err());
    }

    #[test]
    fn config_file_is_read_and_flags_override_it() {
        let path = std::env::temp_dir().join(format!("driply-mcp-config-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"database": "a.drip", "collections": ["notes"], "workspaces": [7], "limits": {"max_rows": 10}}"#,
        )
        .unwrap();
        let p = path.to_str().unwrap();
        let c = run(&["--config", p, "--max-rows", "20"]).unwrap();
        assert_eq!(c.database, PathBuf::from("a.drip"));
        assert_eq!(c.workspaces, Some(vec![7]));
        assert_eq!(c.limits.max_rows, 20);
        assert!(c.allow.collection("notes"));
        std::fs::write(&path, r#"{"database": "a.drip", "colections": ["typo"]}"#).unwrap();
        assert!(run(&["--config", p]).is_err(), "unknown config fields are refused");
        let _ = std::fs::remove_file(&path);
    }
}
